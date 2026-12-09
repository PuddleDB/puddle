import {
  createTableRelationsHelpers,
  DefaultLogger,
  entityKind,
  extractTablesRelationalConfig,
  fillPlaceholders,
  type DrizzleConfig,
  type ExtractTablesWithRelations,
  type Logger,
  type Query,
  type RelationalSchemaConfig,
} from "drizzle-orm";
import type { MigrationConfig, MigrationMeta } from "drizzle-orm/migrator";
import {
  BaseSQLiteDatabase,
  SQLiteAsyncDialect,
  SQLitePreparedQuery,
  SQLiteSession,
  SQLiteTransaction,
  type SelectedFieldsOrdered,
  type SQLiteExecuteMethod,
} from "drizzle-orm/sqlite-core";
import * as drizzleUtils from "drizzle-orm/utils";
import type { PuddleClient } from "./core.js";
import { migrationTargets } from "./drizzle-internal.js";
import type { LocalSqliteConnection, RunResult } from "./engine.js";
import { isReadOnlySql } from "./sql-classify.js";

// Drizzle's SQLite drivers use this runtime export, which its declarations omit.
const { mapResultRow } = drizzleUtils as typeof drizzleUtils & {
  mapResultRow(
    fields: SelectedFieldsOrdered,
    row: unknown[],
    joinsNotNullableMap?: Record<string, boolean>,
  ): unknown;
};

type ResultMapper = (rows: unknown[][]) => unknown;

/** Drizzle async SQLite database backed by a {@link PuddleClient}. */
export type PuddleDatabase<TSchema extends Record<string, unknown> = Record<string, never>> =
  BaseSQLiteDatabase<"async", RunResult, TSchema>;

class S3PreparedQuery<
  TFullSchema extends Record<string, unknown>,
  TSchema extends Record<string, any>,
> extends SQLitePreparedQuery<{
  type: "async";
  run: RunResult;
  all: unknown;
  get: unknown;
  values: unknown[][];
  execute: unknown;
}> {
  static readonly [entityKind] = "PuddlePreparedQuery";
  declare joinsNotNullableMap?: Record<string, boolean>;

  constructor(
    private readonly session: S3Session<TFullSchema, TSchema>,
    query: Query,
    executeMethod: SQLiteExecuteMethod,
    private readonly fields: SelectedFieldsOrdered | undefined,
    private readonly arrayMode: boolean,
    private readonly customResultMapper?: ResultMapper,
  ) {
    super("async", executeMethod, query);
  }

  private perform<T>(
    placeholders: Record<string, unknown> | undefined,
    execute: (conn: LocalSqliteConnection, sql: string, params: unknown[]) => T,
  ): Promise<T> {
    const params = fillPlaceholders(this.query.params, placeholders ?? {});
    return this.session.perform(this.query.sql, params, (conn) =>
      execute(conn, this.query.sql, params),
    );
  }

  run(placeholders?: Record<string, unknown>) {
    return this.perform(placeholders, (conn, sql, params) => conn.run(sql, params));
  }

  async all(placeholders?: Record<string, unknown>) {
    const { fields, customResultMapper } = this;
    if (!fields && !customResultMapper) {
      return this.perform(placeholders, (conn, sql, params) => conn.all(sql, params));
    }
    const rows = await this.values(placeholders);
    if (customResultMapper) return customResultMapper(rows);
    return rows.map((row) => mapResultRow(fields!, row, this.joinsNotNullableMap));
  }

  async get(placeholders?: Record<string, unknown>) {
    const { fields, customResultMapper } = this;
    const row = await this.perform(placeholders, (conn, sql, params) =>
      conn.get(sql, params, Boolean(fields || customResultMapper)),
    );
    if (row == null || (!fields && !customResultMapper)) return row;
    if (customResultMapper) return customResultMapper([row as unknown[]]);
    return mapResultRow(fields!, row as unknown[], this.joinsNotNullableMap);
  }

  values(placeholders?: Record<string, unknown>) {
    return this.perform(
      placeholders,
      (conn, sql, params) => conn.all(sql, params, true) as unknown[][],
    );
  }

  isResponseInArrayMode() {
    return this.arrayMode;
  }
}

class S3Session<
  TFullSchema extends Record<string, unknown>,
  TSchema extends Record<string, any>,
> extends SQLiteSession<"async", RunResult, TFullSchema, TSchema> {
  static readonly [entityKind] = "PuddleSession";

  constructor(
    private readonly client: PuddleClient,
    private readonly s3Dialect: SQLiteAsyncDialect,
    private readonly schema: RelationalSchemaConfig<TSchema> | undefined,
    private readonly logger: Logger | undefined,
    private readonly conn?: LocalSqliteConnection,
  ) {
    super(s3Dialect);
  }

  async perform<T>(
    sql: string,
    params: unknown[],
    execute: (conn: LocalSqliteConnection) => T,
  ): Promise<T> {
    this.logger?.logQuery(sql, params);
    if (this.conn) return execute(this.conn);
    return isReadOnlySql(sql) ? this.client.read(execute) : this.client.transact(execute);
  }

  prepareQuery(
    query: Query,
    fields: SelectedFieldsOrdered | undefined,
    executeMethod: SQLiteExecuteMethod,
    isResponseInArrayMode: boolean,
    customResultMapper?: ResultMapper,
  ) {
    return new S3PreparedQuery(
      this,
      query,
      executeMethod,
      fields,
      isResponseInArrayMode,
      customResultMapper,
    );
  }

  withConnection<T>(
    fn: (session: S3Session<TFullSchema, TSchema>, conn: LocalSqliteConnection) => Promise<T>,
  ): Promise<T> {
    if (this.conn) return fn(this, this.conn);
    return this.client.transact((conn) =>
      fn(new S3Session(this.client, this.s3Dialect, this.schema, this.logger, conn), conn),
    );
  }

  transaction<T>(
    fn: (tx: SQLiteTransaction<"async", RunResult, TFullSchema, TSchema>) => Promise<T>,
  ): Promise<T> {
    return this.withConnection((session, conn) =>
      fn(new S3Transaction(this.s3Dialect, session, this.schema, conn)),
    );
  }
}

class S3Transaction<
  TFullSchema extends Record<string, unknown>,
  TSchema extends Record<string, any>,
> extends SQLiteTransaction<"async", RunResult, TFullSchema, TSchema> {
  static readonly [entityKind] = "PuddleTransaction";

  constructor(
    private readonly s3Dialect: SQLiteAsyncDialect,
    private readonly s3Session: S3Session<TFullSchema, TSchema>,
    private readonly txSchema: RelationalSchemaConfig<TSchema> | undefined,
    private readonly conn: LocalSqliteConnection,
    nestedIndex = 0,
  ) {
    super("async", s3Dialect, s3Session, txSchema, nestedIndex);
  }

  async transaction<T>(
    fn: (tx: SQLiteTransaction<"async", RunResult, TFullSchema, TSchema>) => Promise<T>,
  ): Promise<T> {
    const savepoint = `puddle_${this.nestedIndex}`;
    this.conn.exec(`SAVEPOINT ${savepoint}`);
    try {
      const result = await fn(
        new S3Transaction(
          this.s3Dialect,
          this.s3Session,
          this.txSchema,
          this.conn,
          this.nestedIndex + 1,
        ),
      );
      this.conn.exec(`RELEASE SAVEPOINT ${savepoint}`);
      return result;
    } catch (error) {
      if (this.conn.isInTransaction()) {
        this.conn.exec(`ROLLBACK TO SAVEPOINT ${savepoint}`);
        this.conn.exec(`RELEASE SAVEPOINT ${savepoint}`);
      }
      throw error;
    }
  }
}

class S3Dialect extends SQLiteAsyncDialect {
  override migrate(
    migrations: MigrationMeta[],
    session: Parameters<SQLiteAsyncDialect["migrate"]>[1],
    config?: string | MigrationConfig,
  ): Promise<void> {
    if (!(session instanceof S3Session)) return super.migrate(migrations, session, config);

    // Include the migration history read in the work replayed after a conflict.
    return session.withConnection((active) => super.migrate(migrations, active, config));
  }
}

/**
 * Wrap an existing {@link PuddleClient} in an async Drizzle SQLite database.
 *
 * Supports Drizzle relational queries (`config.schema`), query logging (`config.logger`),
 * column casing (`config.casing`), nested savepoint transactions, and conflict-safe
 * Drizzle migrations.
 */
export function drizzle<TSchema extends Record<string, unknown> = Record<string, never>>(
  client: PuddleClient,
  config: DrizzleConfig<TSchema> = {},
): PuddleDatabase<TSchema> {
  const dialect = new S3Dialect({ casing: config.casing });
  let logger: Logger | undefined;
  if (config.logger === true) {
    logger = new DefaultLogger();
  } else if (config.logger !== false) {
    logger = config.logger;
  }
  let schema: RelationalSchemaConfig<ExtractTablesWithRelations<TSchema>> | undefined;
  if (config.schema) {
    const tablesConfig = extractTablesRelationalConfig(config.schema, createTableRelationsHelpers);
    schema = {
      fullSchema: config.schema,
      schema: tablesConfig.tables as ExtractTablesWithRelations<TSchema>,
      tableNamesMap: tablesConfig.tableNamesMap,
    };
  }
  const session = new S3Session<TSchema, ExtractTablesWithRelations<TSchema>>(
    client,
    dialect,
    schema,
    logger,
  );
  const db = new BaseSQLiteDatabase<
    "async",
    RunResult,
    TSchema,
    ExtractTablesWithRelations<TSchema>
  >("async", dialect, session, schema);
  migrationTargets.set(db, {
    client,
    apply: (migrations, migrationConfig) => dialect.migrate(migrations, session, migrationConfig),
  });
  return db;
}
