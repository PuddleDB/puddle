import Database from "better-sqlite3";
import type { DrizzleConfig } from "drizzle-orm";
import { Buffer } from "node:buffer";
import { openPuddle, type PuddleClient, type RuntimePuddleOptions } from "./core.js";
import type { PuddleDatabase } from "./drizzle.js";
import type { LocalSqliteConnection, LocalSqliteEngine } from "./engine.js";
import {
  createPuddleBucket,
  type PuddleBucket,
  type RuntimePuddleBucketOptions,
} from "./bucket.js";

/** Create an engine with the supplied `better-sqlite3` constructor. */
export function createBetterSqlite3Engine(DatabaseConstructor: typeof Database): LocalSqliteEngine {
  return {
    open(bytes) {
      if (!bytes) return wrapConnection(new DatabaseConstructor(":memory:"));
      const buffer = Buffer.isBuffer(bytes)
        ? bytes
        : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      return wrapConnection(new DatabaseConstructor(buffer));
    },
    openFile(path) {
      return wrapConnection(new DatabaseConstructor(path));
    },
  };
}

export const betterSqlite3Engine = createBetterSqlite3Engine(Database);

function wrapConnection(db: Database.Database): LocalSqliteConnection {
  return {
    exec: (sql) => {
      db.exec(sql);
    },
    run: (sql, params = []) => {
      const result = db.prepare(sql).run(...params);
      return { changes: Number(result.changes), lastInsertRowid: result.lastInsertRowid };
    },
    all: (sql, params = [], arrayMode) =>
      db
        .prepare(sql)
        .raw(Boolean(arrayMode))
        .all(...params),
    get: (sql, params = [], arrayMode) =>
      db
        .prepare(sql)
        .raw(Boolean(arrayMode))
        .get(...params),
    serialize: () => db.serialize(),
    isInTransaction: () => db.inTransaction,
    close: () => db.close(),
  };
}

/** Open a {@link PuddleClient} using `better-sqlite3`. */
export function open(options: RuntimePuddleOptions): Promise<PuddleClient> {
  return openPuddle({ ...options, engine: betterSqlite3Engine });
}

/** Create a bucket using the `better-sqlite3` engine. */
export function createBucket(options: RuntimePuddleBucketOptions): PuddleBucket {
  return createPuddleBucket({ ...options, engine: betterSqlite3Engine });
}

/**
 * Open a {@link PuddleClient} using `better-sqlite3` and wrap it in an async Drizzle database.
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
