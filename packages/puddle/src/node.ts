import type { DrizzleConfig } from "drizzle-orm";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { openPuddle, type PuddleClient, type RuntimePuddleOptions } from "./core.js";
import type { PuddleDatabase } from "./drizzle.js";
import type { LocalSqliteConnection, LocalSqliteEngine } from "./engine.js";
import { ConfigurationError } from "./errors.js";
import {
  createPuddleBucket,
  type PuddleBucket,
  type RuntimePuddleBucketOptions,
} from "./bucket.js";

// Older @types/node 24.x releases omit serialize/deserialize added in Node 24.16.
type SerializableDatabaseSync = DatabaseSync & {
  serialize?: () => Uint8Array;
  deserialize?: (buffer: Uint8Array) => void;
};

/**
 * {@link LocalSqliteEngine} backed by Node's built-in `node:sqlite` (`DatabaseSync`).
 * Requires Node.js 24.16 or later for `serialize()` and `deserialize()`.
 */
export const nodeSqliteEngine: LocalSqliteEngine = {
  open(bytes) {
    const db = openDatabase(":memory:");
    try {
      if (bytes) db.deserialize!(bytes);
    } catch (error) {
      db.close();
      throw error;
    }
    return wrapConnection(db);
  },
  openFile(path) {
    return wrapConnection(openDatabase(path));
  },
};

function openDatabase(path: string): SerializableDatabaseSync {
  const db = new DatabaseSync(path) as SerializableDatabaseSync;
  if (typeof db.serialize !== "function" || typeof db.deserialize !== "function") {
    db.close();
    throw new ConfigurationError(
      "node:sqlite serialize() and deserialize() require Node.js 24.16 or later",
    );
  }
  return db;
}

function wrapConnection(db: SerializableDatabaseSync): LocalSqliteConnection {
  const serialize = db.serialize!.bind(db);
  function statement(sql: string, arrayMode = false) {
    const stmt = db.prepare(sql);
    stmt.setReturnArrays(arrayMode);
    return stmt;
  }
  return {
    exec: (sql) => db.exec(sql),
    run: (sql, params = []) => {
      const result = db.prepare(sql).run(...(params as SQLInputValue[]));
      return { changes: Number(result.changes), lastInsertRowid: result.lastInsertRowid };
    },
    all: (sql, params = [], arrayMode) =>
      statement(sql, arrayMode).all(...(params as SQLInputValue[])),
    get: (sql, params = [], arrayMode) =>
      statement(sql, arrayMode).get(...(params as SQLInputValue[])),
    serialize: () => serialize(),
    isInTransaction: () => db.isTransaction,
    close: () => db.close(),
  };
}

/** Open a {@link PuddleClient} using Node's built-in `node:sqlite` engine. */
export function open(options: RuntimePuddleOptions): Promise<PuddleClient> {
  return openPuddle({ ...options, engine: nodeSqliteEngine });
}

/** Create a bucket using the Node SQLite engine. */
export function createBucket(options: RuntimePuddleBucketOptions): PuddleBucket {
  return createPuddleBucket({ ...options, engine: nodeSqliteEngine });
}

/**
 * Open a {@link PuddleClient} using `node:sqlite` and wrap it in an async Drizzle database.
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
