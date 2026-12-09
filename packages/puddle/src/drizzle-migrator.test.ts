import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { sql } from "drizzle-orm";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { afterEach, expect, it } from "vitest";
import { drizzle, type PuddleDatabase } from "./drizzle.js";
import { migrate, type BundledMigrationsConfig } from "./drizzle-migrator.js";
import { ConfigurationError } from "./errors.js";
import { createBucket, drizzle as drizzleNode } from "./node.js";
import { gate, MemoryStore, open } from "./test-fixtures.js";

const cleanup: (() => Promise<void>)[] = [];

afterEach(async () => {
  await Promise.all(cleanup.splice(0).map((close) => close()));
});

const bundled = {
  journal: { entries: [{ idx: 2, when: 100, tag: "0002_seed", breakpoints: true }] },
  migrations: {
    m0002:
      "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)\n--> statement-breakpoint\nINSERT INTO authors VALUES (1, 'Ada')",
  },
} satisfies BundledMigrationsConfig;

async function setup(store = new MemoryStore()) {
  const client = await open(store);
  cleanup.push(client.close);
  return { client, db: drizzle(client), store };
}

it("reads Drizzle's folder journal, persists the SQL hash, and applies only newer entries", async () => {
  const migrationsFolder = await mkdtemp(join(tmpdir(), "puddle-migrations-"));
  cleanup.push(() => rm(migrationsFolder, { recursive: true, force: true }));
  await mkdir(join(migrationsFolder, "meta"));
  const journal = join(migrationsFolder, "meta", "_journal.json");
  await writeFile(journal, JSON.stringify(bundled.journal));
  await writeFile(join(migrationsFolder, "0002_seed.sql"), bundled.migrations.m0002);

  const authors = sqliteTable("authors", { id: integer().primaryKey(), name: text() });
  const { db, close } = await drizzleNode(
    { store: new MemoryStore(), key: "db" },
    { schema: { authors } },
  );
  cleanup.push(close);
  await migrate(db, { migrationsFolder });
  await writeFile(
    journal,
    JSON.stringify({
      entries: [
        ...bundled.journal.entries,
        { idx: 3, when: 200, tag: "0003_more", breakpoints: false },
      ],
    }),
  );
  await writeFile(
    join(migrationsFolder, "0003_more.sql"),
    "INSERT INTO authors VALUES (2, 'Grace')",
  );
  await migrate(db, { migrationsFolder });
  expect(await db.select({ name: authors.name }).from(authors).orderBy(authors.id)).toEqual([
    { name: "Ada" },
    { name: "Grace" },
  ]);
  expect(
    await db.values(
      sql`SELECT length(hash), created_at FROM __drizzle_migrations ORDER BY created_at`,
    ),
  ).toEqual([
    [64, 100],
    [64, 200],
  ]);
});

it("uses the bundled format and custom history table, and skips writes when current", async () => {
  const { db, client, store } = await setup();
  const config = { ...bundled, migrationsTable: 'History "local"' };
  await migrate(db, config);
  expect(await db.values(sql`SELECT hash, created_at FROM "History ""local"""`)).toEqual([
    ["", 100],
  ]);
  expect(await db.values(sql`SELECT name FROM authors`)).toEqual([["Ada"]]);

  const { writes } = client.stats();
  const puts = store.puts.length;
  await migrate(db, { ...config, migrationsTable: 'history "local"' });
  expect(client.stats().writes).toBe(writes);
  expect(store.puts).toHaveLength(puts);
});

it("converges when concurrent cold starts race to publish the first migration", async () => {
  const store = new MemoryStore();
  const [a, b] = await Promise.all([setup(store), setup(store)]);
  const firstPut = gate();
  let attempts = 0;
  store.beforePut = async () => {
    if (++attempts === 1) await firstPut.pause();
  };
  const first = migrate(a.db, bundled);
  try {
    await Promise.race([firstPut.entered, first]);
    await migrate(b.db, bundled);
  } finally {
    firstPut.release();
    await first;
  }
  expect(a.client.stats().conflicts).toBe(1);
  const { db } = await setup(store);
  expect(await db.values(sql`SELECT name FROM authors`)).toEqual([["Ada"]]);
  expect(await db.values(sql`SELECT created_at FROM __drizzle_migrations`)).toEqual([[100]]);
});

it("migrates a lazy bucket client and reads the same history under a bucket lease", async () => {
  const store = new MemoryStore();
  const bucket = createBucket({ store });
  cleanup.push(bucket.close);
  const db = drizzle(bucket.client("authors"));
  expect(bucket.stats().size).toBe(0);
  await migrate(db, { journal: { entries: [] }, migrations: {} });
  expect(bucket.stats().size).toBe(0);
  expect(store.puts).toHaveLength(0);

  await migrate(db, bundled);
  const puts = store.puts.length;
  await bucket.lease("authors", async (client) => {
    const leased = drizzle(client);
    await migrate(leased, bundled);
    expect(await leased.values(sql`SELECT name FROM authors`)).toEqual([["Ada"]]);
    await migrate(leased, {
      ...bundled,
      migrationsTable: "leased_history",
      migrations: {
        m0002: "INSERT INTO authors VALUES (2, 'Grace')",
      },
    });
  });
  expect(store.puts).toHaveLength(puts + 1);
  expect(await db.values(sql`SELECT name FROM authors ORDER BY id`)).toEqual([["Ada"], ["Grace"]]);
});

it("rejects a database that was not created by Puddle", async () => {
  await expect(migrate({} as PuddleDatabase, bundled)).rejects.toThrow(ConfigurationError);
});

it("reports the missing bundled migration tag and key before writing", async () => {
  const { db, store } = await setup();
  await expect(migrate(db, { ...bundled, migrations: {} })).rejects.toThrow(/0002_seed.*m0002/);
  expect(store.puts).toHaveLength(0);
});

it("rolls back the schema and migration history when a statement fails", async () => {
  const { db, store } = await setup();
  await expect(
    migrate(db, {
      ...bundled,
      migrations: {
        m0002:
          "CREATE TABLE authors (id INTEGER)\n--> statement-breakpoint\nINSERT INTO missing VALUES (1)",
      },
    }),
  ).rejects.toThrow(/no such table: missing/);
  expect(store.puts).toHaveLength(0);
  await migrate(db, bundled);
  expect(await db.values(sql`SELECT name FROM authors`)).toEqual([["Ada"]]);
});
