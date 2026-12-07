import { afterEach, expect, it } from "vitest";
import { eq, relations, sql } from "drizzle-orm";
import type { MigrationMeta } from "drizzle-orm/migrator";
import {
  integer,
  sqliteTable,
  text,
  type SQLiteAsyncDialect,
  type SQLiteSession,
} from "drizzle-orm/sqlite-core";
import { drizzle } from "./drizzle.js";
import { drizzle as drizzleNode } from "./node.js";
import { isReadOnlySql } from "./sql-classify.js";
import { MemoryStore, open, type Client } from "./test-fixtures.js";

const authors = sqliteTable("authors", { id: integer().primaryKey(), name: text().notNull() });
const books = sqliteTable("books", {
  id: integer().primaryKey(),
  authorId: integer(),
  title: text().notNull(),
});
const clients: Client[] = [];

afterEach(async () => {
  await Promise.all(clients.splice(0).map((client) => client.close()));
});

async function setup(store = new MemoryStore()) {
  const client = await open(store);
  clients.push(client);
  return { client, db: drizzle(client) };
}

it.each([
  [" \n -- update x\r\n/* select */ SELECT 1", true],
  ["EXPLAIN QUERY PLAN SELECT 1", true],
  ["VALUES (1)", true],
  ["WITH RECURSIVE q(v) AS (VALUES (1)) SELECT v FROM q", true],
  ["WITH q AS (SELECT ') INSERT') UPDATE books SET title = 'new' RETURNING title", false],
  ["WITH q AS (SELECT 1), r AS (SELECT 2) DELETE FROM books", false],
  ["PRAGMA main.foreign_keys", true],
  ["PRAGMA foreign_keys = ON", false],
  ["PRAGMA user_version(42)", false],
  ['PRAGMA main."optimize"', false],
  ["INSERT INTO books VALUES (1, 1, 'a') RETURNING id", false],
  ["UPDATE books SET title = 'new' RETURNING title", false],
  ["REPLACE INTO books VALUES (1, 1, 'a')", false],
  ["SELECT 1; DELETE FROM books", false],
] as const)("classifies %s as read-only=%s", (statement, readOnly) => {
  expect(isReadOnlySql(statement)).toBe(readOnly);
});

it("persists CRUD and maps projections, nullable joins and RETURNING", async () => {
  const store = new MemoryStore();
  const { db, client } = await drizzleNode({ store, key: "db" });
  clients.push(client);
  await db.run(sql`CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`);
  await db.run(
    sql`CREATE TABLE books (id INTEGER PRIMARY KEY, authorId INTEGER, title TEXT NOT NULL)`,
  );
  expect(
    await db.insert(authors).values({ id: 1, name: "Ada" }).returning({ key: authors.id }).get(),
  ).toEqual({ key: 1 });
  await db.insert(books).values([
    { id: 1, authorId: 1, title: "Notes" },
    { id: 2, title: "Anonymous" },
  ]);
  expect(
    await db
      .select({ book: books, author: authors })
      .from(books)
      .leftJoin(authors, eq(books.authorId, authors.id))
      .orderBy(books.id),
  ).toEqual([
    { book: { id: 1, authorId: 1, title: "Notes" }, author: { id: 1, name: "Ada" } },
    { book: { id: 2, authorId: null, title: "Anonymous" }, author: null },
  ]);
  expect(
    await db.update(books).set({ title: "Revised" }).where(eq(books.id, 1)).returning(),
  ).toEqual([{ id: 1, authorId: 1, title: "Revised" }]);
  expect(await db.delete(books).where(eq(books.id, 2)).returning({ id: books.id })).toEqual([
    { id: 2 },
  ]);
  await db.run(
    sql`WITH next(title) AS (VALUES ('CTE')) UPDATE books SET title=(SELECT title FROM next)`,
  );
  const fresh = await setup(store);
  expect(await fresh.db.select({ title: books.title }).from(books)).toEqual([{ title: "CTE" }]);
  expect(await db.get(sql`SELECT 42 AS answer`)).toEqual({ answer: 42 });
  expect(await db.values(sql`SELECT 42 AS answer`)).toEqual([[42]]);
});

it("runs nested savepoints and replays a transaction against the conflict winner", async () => {
  const store = new MemoryStore();
  const a = await setup(store);
  await a.db.run(sql`CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`);
  const b = await setup(store);
  await a.db.insert(authors).values({ id: 1, name: "remote" });
  const observations: number[] = [];
  await b.db.transaction(async (tx) => {
    observations.push((await tx.select().from(authors)).length);
    await tx.insert(authors).values({ id: 2, name: "outer" });
    await expect(
      tx.transaction(async (nested) => {
        await nested.insert(authors).values({ id: 3, name: "rolled back" });
        nested.rollback();
      }),
    ).rejects.toThrow();
    await tx.transaction(async (nested) => {
      await nested.insert(authors).values({ id: 4, name: "nested" });
    });
  });
  expect(observations).toEqual([0, 1]);
  expect(b.client.stats().conflicts).toBe(1);
  expect(await b.db.select({ id: authors.id }).from(authors).orderBy(authors.id)).toEqual([
    { id: 1 },
    { id: 2 },
    { id: 4 },
  ]);
});

it("rechecks migration history on conflict during concurrent cold start", async () => {
  const store = new MemoryStore();
  const [a, b] = await Promise.all([setup(store), setup(store)]);
  const migration: MigrationMeta = {
    folderMillis: 1,
    hash: "init",
    bps: false,
    sql: [
      "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
      "INSERT INTO authors VALUES (1, 'seed')",
    ],
  };
  function migrate(db: typeof a.db) {
    const { dialect, session } = db as unknown as {
      dialect: SQLiteAsyncDialect;
      session: SQLiteSession<"async", unknown, Record<string, unknown>, Record<string, never>>;
    };
    return dialect.migrate([migration], session);
  }
  await Promise.all([migrate(a.db), migrate(b.db)]);
  expect(a.client.stats().conflicts + b.client.stats().conflicts).toBe(1);
  const fresh = await setup(store);
  expect(await fresh.db.select().from(authors)).toEqual([{ id: 1, name: "seed" }]);
  expect(await fresh.db.values(sql`SELECT hash FROM __drizzle_migrations`)).toEqual([["init"]]);
});

it("passes array rows to Drizzle custom result mappers", async () => {
  const { db } = await setup();
  const { session } = db as unknown as {
    session: SQLiteSession<"async", unknown, Record<string, unknown>, Record<string, never>>;
  };
  const query = session.prepareQuery(
    { sql: "SELECT 7 AS seed UNION ALL SELECT 11", params: [] },
    undefined,
    "all",
    true,
    (result) => result.map(([value]) => Number(value) * 2),
  );
  expect(await query.all()).toEqual([14, 22]);
  expect(await query.get()).toEqual([14]);
});

it("supports Drizzle relational schema queries, custom logger, and snake_case casing", async () => {
  const writers = sqliteTable("writers", {
    id: integer().primaryKey(),
    displayName: text().notNull(),
  });
  const posts = sqliteTable("posts", {
    id: integer().primaryKey(),
    writerId: integer().notNull(),
    title: text().notNull(),
  });
  const writersRelations = relations(writers, ({ many }) => ({
    posts: many(posts),
  }));
  const postsRelations = relations(posts, ({ one }) => ({
    writer: one(writers, { fields: [posts.writerId], references: [writers.id] }),
  }));
  const schema = { writers, posts, writersRelations, postsRelations };

  const logged: string[] = [];
  const store = new MemoryStore();
  const { db, client } = await drizzleNode(
    { store, key: "db" },
    {
      schema,
      casing: "snake_case",
      logger: {
        logQuery(query) {
          logged.push(query);
        },
      },
    },
  );
  clients.push(client);

  await db.transaction(async (tx) => {
    await tx.run(sql`CREATE TABLE writers (id INTEGER PRIMARY KEY, display_name TEXT NOT NULL)`);
    await tx.run(
      sql`CREATE TABLE posts (id INTEGER PRIMARY KEY, writer_id INTEGER NOT NULL, title TEXT NOT NULL)`,
    );
    await tx.insert(writers).values({ id: 1, displayName: "Ada Lovelace" }).run();
    await tx.insert(posts).values({ id: 10, writerId: 1, title: "Engine Notes" }).run();
  });

  const rows = await db.query.writers.findMany({ with: { posts: true } });
  expect(rows).toEqual([
    {
      id: 1,
      displayName: "Ada Lovelace",
      posts: [{ id: 10, writerId: 1, title: "Engine Notes" }],
    },
  ]);
  expect(logged.some((q) => q.includes("display_name"))).toBe(true);
});
