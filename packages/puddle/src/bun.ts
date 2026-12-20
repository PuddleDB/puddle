import type { DrizzleConfig } from "drizzle-orm";
import { Database, type SQLQueryBindings } from "bun:sqlite";
import { openPuddle, type PuddleClient, type RuntimePuddleOptions } from "./core.js";
import type { PuddleDatabase } from "./drizzle.js";
import type { LocalSqliteConnection, LocalSqliteEngine } from "./engine.js";
import {
  createPuddleBucket,
  type PuddleBucket,
  type RuntimePuddleBucketOptions,
} from "./bucket.js";

/** {@link LocalSqliteEngine} backed by Bun's built-in `bun:sqlite` module. */
export const bunSqliteEngine: LocalSqliteEngine = {
  open(bytes) {
    const db = bytes ? Database.deserialize(bytes) : new Database(":memory:");
    return wrapConnection(db);
  },
  openFile(path) {
    return wrapConnection(new Database(path));
  },
};

function wrapConnection(db: Database): LocalSqliteConnection {
  return {
    exec: (sql) => {
      db.exec(sql);
    },
    run: (sql, params = []) => {
      const result = db
        .prepare<unknown, SQLQueryBindings[]>(sql)
        .run(...(params as SQLQueryBindings[]));
      return { changes: Number(result.changes), lastInsertRowid: result.lastInsertRowid };
    },
    all: (sql, params = [], arrayMode) => {
      const stmt = db.prepare<unknown, SQLQueryBindings[]>(sql);
      const bindings = params as SQLQueryBindings[];
      return arrayMode ? (stmt.values(...bindings) ?? []) : stmt.all(...bindings);
    },
    get: (sql, params = [], arrayMode) => {
      const stmt = db.prepare<unknown, SQLQueryBindings[]>(sql);
      const bindings = params as SQLQueryBindings[];
      return arrayMode ? stmt.values(...bindings)?.[0] : (stmt.get(...bindings) ?? undefined);
    },
    serialize: () => db.serialize(),
    isInTransaction: () => db.inTransaction,
    close: () => db.close(),
  };
}

/** Open a {@link PuddleClient} using Bun's built-in `bun:sqlite` module. */
export function open(options: RuntimePuddleOptions): Promise<PuddleClient> {
  return openPuddle({ ...options, engine: bunSqliteEngine });
}

/** Create a bucket using the Bun SQLite engine. */
export function createBucket(options: RuntimePuddleBucketOptions): PuddleBucket {
  return createPuddleBucket({ ...options, engine: bunSqliteEngine });
}

/**
 * Open a {@link PuddleClient} using `bun:sqlite` and wrap it in an async Drizzle database.
 * Requires the optional `drizzle-orm` peer dependency.
 */
export async function drizzle<TSchema extends Record<string, unknown> = Record<string, never>>(
  options: RuntimePuddleOptions,
  config?: DrizzleConfig<TSchema>,
): Promise<{ db: PuddleDatabase<TSchema>; client: PuddleClient; close: () => Promise<void> }> {
  const { drizzle: wrap } = await import("./drizzle.js");
  const client = await open(options);
  return { db: wrap(client, config), client, close: client.close };
}

export { ConfigurationError, LeaseHeldError, LeaseLostError } from "./errors.js";

export * from "./workload.js";
