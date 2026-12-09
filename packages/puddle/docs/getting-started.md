# Getting started

Install `@puddledb/puddle` and pick the entry point for your JavaScript runtime.

## Install

```sh
npm install @puddledb/puddle
```

Install optional peer dependencies only if you use them:

```sh
# Optional: Drizzle ORM adapter
npm install drizzle-orm

# Optional: Node.js 20 to 23 (or whenever you prefer better-sqlite3 over node:sqlite)
npm install better-sqlite3
```

## Runtime entry points

Choose one runtime entry point. Each runtime entry point exports `open`, `createBucket`, `drizzle`, and the matching SQLite engine.

| Runtime                          | Requirement                         | Entry point                       |
| :------------------------------- | :---------------------------------- | :-------------------------------- |
| Node.js (built-in `node:sqlite`) | Node.js 24.16+                      | `@puddledb/puddle/node`           |
| Node.js (`better-sqlite3`)       | Node.js 20+ and `better-sqlite3` 9+ | `@puddledb/puddle/better-sqlite3` |
| Bun (`bun:sqlite`)               | Bun 1.4.5+                          | `@puddledb/puddle/bun`            |

Install a `better-sqlite3` release compatible with your Node.js version.

To wrap an existing `PuddleClient` or bucket client handle with Drizzle, import `drizzle` from `@puddledb/puddle/drizzle`. To pass a custom SQLite engine or construct object stores manually, import from `@puddledb/puddle`.

## Open a single database

Pass an `s3` or `gcs` bucket configuration and the object name (`key`) for your SQLite file. Use `initConnection` for per-connection SQLite pragmas because Puddle opens fresh local connections on boot, refresh, and conflict reload. Call `client.close()` during shutdown to drain in-flight reads and writes.

```ts
import { open } from "@puddledb/puddle/node"; // or "@puddledb/puddle/bun" or "@puddledb/puddle/better-sqlite3"

const client = await open({
  s3: { bucket: "my-app-db", region: "us-east-1" },
  key: "app.db",
  initConnection(conn) {
    conn.exec("PRAGMA foreign_keys = ON;");
  },
});

try {
  await client.transact((conn) => {
    conn.exec("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
    conn.run("INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)", ["env", "prod"]);
  });

  const row = await client.get<{ value: string }>("SELECT value FROM kv WHERE key = ?", ["env"]);
  console.log(row?.value);
} finally {
  await client.close();
}
```

If the object does not exist yet, Puddle starts with an empty SQLite database and creates it in your bucket on the first write.

## Choose your read consistency

Puddle checks the bucket for updates before reading by default (`maxStalenessMs: 0`) so writes from other clients are immediately visible. If your workload can skip those checks, configure `maxStalenessMs` (and optionally `readMode`) explicitly:

| Workload topology                           | Configuration                                         | Behavior                                                                                                                              |
| :------------------------------------------ | :---------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------ |
| **Multiple clients, fresh reads (default)** | `maxStalenessMs: 0`                                   | Checks the bucket before reading and downloads only if the file changed. Safe across multiple clients out of the box.                 |
| **Multiple clients, cached reads**          | `maxStalenessMs: 15_000` (optional `readMode: "swr"`) | Serves the local snapshot with zero network calls inside the freshness window, trading cross-client immediacy for lower read latency. |
| **Single exclusive owner**                  | `maxStalenessMs: Infinity`                            | Disables automatic remote checks for zero-network reads when only one client writes to the database at a time.                        |

Even when you opt into cached reads, writes and reads inside `transact()` (or `db.transaction()`) always serialize against the latest remote snapshot via conditional `PUT`. With `maxStalenessMs: 0`, group multi-query reads inside `client.read(fn)` so they share a single freshness check rather than checking once per statement.

## Use with Drizzle ORM

Import `drizzle` from your runtime entry point. Standard Drizzle options (`schema`, `logger`, `casing`), relational queries (`db.query.*`), transactions, and migrations work out of the box.

```ts
import { sql } from "drizzle-orm";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { drizzle } from "@puddledb/puddle/node"; // or "@puddledb/puddle/bun"

const settings = sqliteTable("settings", {
  key: text().primaryKey(),
  value: text().notNull(),
  updatedAt: integer().notNull(),
});

const { db, close } = await drizzle(
  {
    s3: { bucket: "my-app-db", region: "us-east-1" },
    key: "app.db",
    initConnection(conn) {
      conn.exec("PRAGMA foreign_keys = ON;");
    },
  },
  { schema: { settings } },
);

try {
  await db.transaction(async (tx) => {
    await tx.run(
      sql`CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updatedAt INTEGER NOT NULL)`,
    );
    await tx
      .insert(settings)
      .values({ key: "theme", value: "dark", updatedAt: Date.now() })
      .onConflictDoUpdate({
        target: settings.key,
        set: { value: "dark", updatedAt: Date.now() },
      })
      .run();
  });

  const all = await db.query.settings.findMany();
  console.log(all);
} finally {
  await close();
}
```

### Running Drizzle migrations

Import `migrate` from `@puddledb/puddle/drizzle/migrator` to apply `drizzle-kit` migrations against any `PuddleDatabase`. It accepts either a `migrationsFolder` config or bundled `drizzle-kit` migrations (`{ journal, migrations }`):

```ts
import { migrate } from "@puddledb/puddle/drizzle/migrator";

// From a drizzle-kit output folder on disk
await migrate(db, { migrationsFolder: "./drizzle" });

// Or from bundled drizzle-kit migrations (zero runtime filesystem reads)
import migrations from "./drizzle/migrations";
await migrate(db, migrations);
```

`migrate` checks `__drizzle_migrations` via a read first and returns without uploading a snapshot if the database is already up to date. When migrations are pending, it runs inside a conflict-safe transaction so concurrent cold starts converge cleanly. For sharded buckets, see [Migrating sharded databases with Drizzle](./sharding-and-buckets.md#migrating-sharded-databases-with-drizzle).

## Queries and transactions

Puddle exposes direct SQL helpers and callback-based read and write methods:

- **`all(sql, params?)` and `get(sql, params?)`:** Return all rows, or the first row (or `undefined`). Both read from the local snapshot for read-only SQL and persist mutations (such as `INSERT ... RETURNING`) before returning rows.
- **`read(fn)`:** Run multiple read-only queries against one consistent local snapshot.
- **`run(sql, params?)` and `exec(sql)`:** Run a single statement or SQL script in a transaction and commit one snapshot upload.
- **`transact(fn)`:** Batch multiple statements into one atomic SQLite transaction and one conditional upload. Concurrent writes queued behind an in-flight upload can also share one upload through group commit.

If another writer updates the database object before your conditional upload lands, Puddle downloads the latest snapshot and replays the SQL statement or transaction callback. Keep `transact()` and `db.transaction()` callbacks deterministic and free of external side effects such as sending emails or charging cards.

## Next steps

- Manage many isolated databases in one bucket with [Sharding and buckets](./sharding-and-buckets.md).
- Configure S3, Cloudflare R2, MinIO, or Google Cloud Storage in [Storage providers](./storage-providers.md).
- Read how conditional writes, read freshness, and workload limits work in [Architecture and tradeoffs](./architecture.md).
- Look up every method, option, event, and error code in the [API reference](./api-reference.md).
