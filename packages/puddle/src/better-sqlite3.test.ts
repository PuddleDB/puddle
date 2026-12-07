import Database from "better-sqlite3";
import { sql } from "drizzle-orm";
import { integer, sqliteTable } from "drizzle-orm/sqlite-core";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { afterEach, expect, it, vi } from "vitest";
import {
  betterSqlite3Engine,
  createBetterSqlite3Engine,
  createBucket,
  drizzle,
  open,
} from "./better-sqlite3.js";
import { MemoryStore } from "./test-fixtures.js";

vi.mock("better-sqlite3", () => ({
  default: class {
    private readonly db: DatabaseSync;

    constructor(source: string | Buffer) {
      if (typeof source !== "string" && !Buffer.isBuffer(source)) {
        throw new TypeError("Expected a filename or Buffer");
      }
      this.db = new DatabaseSync(typeof source === "string" ? source : ":memory:");
      if (Buffer.isBuffer(source)) {
        (this.db as DatabaseSync & { deserialize(bytes: Buffer): void }).deserialize(source);
      }
    }

    get inTransaction() {
      return this.db.isTransaction;
    }

    prepare(sql: string) {
      const stmt = this.db.prepare(sql);
      const wrapper = {
        run: (...params: SQLInputValue[]) => {
          const result = stmt.run(...params);
          return {
            changes: BigInt(result.changes),
            lastInsertRowid: BigInt(result.lastInsertRowid),
          };
        },
        all: (...params: SQLInputValue[]) => stmt.all(...params),
        get: (...params: SQLInputValue[]) => stmt.get(...params),
        raw: (enabled: boolean) => {
          stmt.setReturnArrays(enabled);
          return wrapper;
        },
      };
      return wrapper;
    }

    exec(sql: string) {
      this.db.exec(sql);
    }

    serialize() {
      return Buffer.from((this.db as DatabaseSync & { serialize(): Uint8Array }).serialize());
    }

    close() {
      this.db.close();
    }
  },
}));

const closeAfter: (() => void | Promise<void>)[] = [];

afterEach(async () => {
  for (const close of closeAfter.splice(0).reverse()) await close();
});

it("hydrates the exact snapshot view and preserves row shapes and transaction state", () => {
  const conn = createBetterSqlite3Engine(Database).open(null);
  closeAfter.push(conn.close);
  conn.exec("CREATE TABLE entries (value TEXT); BEGIN");
  expect(conn.isInTransaction()).toBe(true);
  expect(conn.run("INSERT INTO entries VALUES (?)", ["stored"])).toEqual({
    changes: 1,
    lastInsertRowid: 1n,
  });
  conn.exec("COMMIT");
  expect(conn.isInTransaction()).toBe(false);

  const bytes = conn.serialize();
  const padded = new Uint8Array(bytes.length + 2);
  padded.set(bytes, 1);
  const restored = betterSqlite3Engine.open(padded.subarray(1, -1));
  closeAfter.push(restored.close);
  expect(restored.all("SELECT value FROM entries", [], true)).toEqual([["stored"]]);
  expect(restored.get("SELECT value FROM entries WHERE value = ?", ["stored"], true)).toEqual([
    "stored",
  ]);
  expect(restored.get("SELECT value FROM entries")).toEqual({ value: "stored" });
  expect(
    restored.get("SELECT value FROM entries WHERE value = ?", ["missing"], true),
  ).toBeUndefined();
});

it("persists a disk-backed bucket transaction and hydrates it through open", async () => {
  const store = new MemoryStore();
  const bucket = createBucket({ store, disk: true });
  closeAfter.push(bucket.close);
  await bucket.transact("db", (conn) =>
    conn.exec("CREATE TABLE entries (value TEXT); INSERT INTO entries VALUES ('saved')"),
  );
  expect(await bucket.evict("db")).toBe(true);

  const client = await open({ store, key: "db" });
  closeAfter.push(client.close);
  expect(await client.read((conn) => conn.get("SELECT value FROM entries", [], true))).toEqual([
    "saved",
  ]);
});

it("replays a Drizzle transaction against the winning snapshot", async () => {
  const entries = sqliteTable("entries", { id: integer().primaryKey() });
  const options = {
    store: new MemoryStore(),
    key: "db",
    maxStalenessMs: Infinity,
    sleep: async () => {},
  };
  const winner = await drizzle(options);
  closeAfter.push(winner.close);
  await winner.db.run(sql`CREATE TABLE entries (id INTEGER PRIMARY KEY)`);
  const writer = await drizzle(options, { schema: { entries } });
  closeAfter.push(writer.close);
  await winner.db.insert(entries).values({ id: 1 });

  const counts: number[] = [];
  await writer.db.transaction(async (tx) => {
    counts.push((await tx.select().from(entries)).length);
    await tx.insert(entries).values({ id: 2 });
  });
  expect(counts).toEqual([0, 1]);
  expect(await writer.db.query.entries.findMany({ orderBy: entries.id })).toEqual([
    { id: 1 },
    { id: 2 },
  ]);
});
