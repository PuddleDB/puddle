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

Choose one runtime entry point. Each runtime entry point exports `open`, `createBucket`, `drizzle`, the workload presets (`singleWriter`, `cachedReads`, `readOnly`), and the matching SQLite engine.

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
import { open, cachedReads, singleWriter, readOnly } from "@puddledb/puddle/node"; // or "@puddledb/puddle/bun" or "@puddledb/puddle/better-sqlite3"

const client = await open({
  s3: { bucket: "my-app-db", region: "us-east-1" },
  key: "app.db",
  initConnection(conn) {
    conn.exec("PRAGMA foreign_keys = ON;");
  },

  // Puddle uses safe consistency defaults (immediate writes + fresh check on each read)
  // to ensure correctness in all workloads, but it can have poor performance.
  //
  // Select from or customise a preset that matches your workload
  // to opt-in to better performance with trade-offs
  // ...cachedReads(),  // multi-instance reads and writes with 15s stale read cache
  // ...singleWriter(), // single owner per database, less durability on hard process crash
  // ...readOnly(),     // rejects all writes; optionally cache reads to reduce bucket operations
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

## Choose a workload preset

Omitting a preset keeps you on the safe default (immediate conditional `PUT`s and fresh read checks). Before shipping, confirm that matches your topology, choose a built-in preset for `open()`, `drizzle()`, or `createBucket()`, or skip presets and pass client options directly from the [API reference](./api-reference.md#client-options):

| Workload topology                             | Configuration         | Behavior                                                                                                                                                                                                              |
| :-------------------------------------------- | :-------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Multi-instance or serverless, fresh reads** | _No preset (default)_ | Checks the bucket before reading (`maxStalenessMs: 0`) and uploads on every write. Safe across multiple writers out of the box.                                                                                       |
| **Multi-instance, cached reads**              | `...cachedReads()`    | Caches the local snapshot for `15_000` ms with `readMode: "revalidate"` while keeping immediate conditional `PUT` writes.                                                                                             |
| **Single-owner app or AI agent**              | `...singleWriter()`   | Commits writes locally in `<1 ms`, flushes snapshots every `1_000` ms, reads locally while active (`maxStalenessMs: Infinity`), and coordinates ownership with a metadata lease (`puddle-lease`) on the `.db` object. |
| **Read-only worker or dashboard**             | `...readOnly()`       | Rejects all mutating SQL synchronously without acquiring a lease or writing to storage. Accepts optional `maxStalenessMs` and `readMode`.                                                                             |

```ts
import { open, cachedReads, singleWriter, readOnly } from "@puddledb/puddle/node";

// 1. Multi-instance API: reuse local snapshot for 15s (pass readMode: "swr" on long-lived containers)
const apiDb = await open({
  s3: { bucket: "my-app-db", region: "us-east-1" },
  key: "catalog.db",
  ...cachedReads({ maxStalenessMs: 15_000 }),
});

// 2. Single-owner service or agent: fast local writes + background flushes + metadata lease
const agentDb = await open({
  s3: { bucket: "my-app-db", region: "us-east-1" },
  key: "agents/run-84.db",
  ...singleWriter({
    onConflict(error) {
      console.error("Unexpected competing writer:", error.message);
      process.exit(1);
    },
  }),
});

await agentDb.run("INSERT INTO events (kind) VALUES (?)", ["started"]);
await agentDb.flush(); // optional explicit durability barrier
await agentDb.close(); // flushes buffered writes and releases the lease

// 3. Read-only consumer: never acquires a lease or mutates the bucket
const viewerDb = await open({
  s3: { bucket: "my-app-db", region: "us-east-1" },
  key: "agents/run-84.db",
  ...readOnly({ maxStalenessMs: 15_000, readMode: "swr" }),
});
```

Key override tips:

- **Containers vs. serverless for `cachedReads()`:** `cachedReads()` defaults to `readMode: "revalidate"` so stale reads finish their check before returning, which is safe on request-frozen serverless platforms such as AWS Lambda. On long-lived HTTP containers, pass `cachedReads({ readMode: "swr" })` to serve stale snapshots immediately while refreshing in the background.
- **Flushing and durability in `singleWriter()`:** On request-frozen serverless runtimes, disable background timers with `flushIntervalMs: null` and call `await client.flush()` before returning a response. With the default `1_000` ms interval, an ungraceful crash such as `SIGKILL` or OOM can lose writes committed since the last completed flush.
- **Nested lease overrides and conflict handling:** Partial overrides on `singleWriter({ lease: { acquireTimeoutMs: 20_000 } })` preserve the remaining lease defaults (`ttlMs: 30_000`, `safetyFactor: 0.8`). A competing writer fails with `LeaseHeldError` after `acquireTimeoutMs` rather than silently overwriting buffered writes (unless `lease: false` is passed for infra-guaranteed single-writer ownership). Provide `onConflict` to handle fencing loss cleanly; omitting it turns a `LeaseLostError` during background flushes into an unhandled promise rejection.
- **Combining options:** `readOnly: true` cannot be combined with `deferredWrites` / `singleWriter()` or `verifyConditionalWrites`, and `deferredWrites` cannot be combined with immediate-mode options (`maxRetries`, `retryBaseDelayMs`, `groupCommit`, `writeRetry`, `verifyConditionalWrites`). Even with `cachedReads()`, writes and reads inside `transact()` or `db.transaction()` serialize against the latest remote snapshot. With `maxStalenessMs: 0`, group multi-query reads inside `client.read(fn)` so they share one freshness check.

## Graceful shutdown and rolling deploys

When running `singleWriter()` on a service with rolling deploys (start new container, pass readiness check, shift traffic, drain old container):

1. **Boot without acquiring a lease:** `open()` loads the snapshot without taking the write lease, so readiness probes on a newly booted surge container succeed while the old container is still draining.
2. **Keep `/readyz` local and `/livez` lease-aware:** Check `client.stats().leaseState` synchronously in your probes with zero bucket requests.
3. **Flush and release on `SIGTERM`:** Stop accepting new writes and call `await client.close()`. Even when no writes are buffered, `close()` clears the live lease metadata so the replacement instance acquires immediately without waiting for `ttlMs` to expire.

```ts
let draining = false;

app.get("/readyz", (_req, res) => {
  const { leaseState } = agentDb.stats();
  const ready = !draining && leaseState !== "poisoned" && leaseState !== "closed";
  res.status(ready ? 200 : 503).json({ ready, leaseState });
});

app.get("/livez", (_req, res) => {
  const { leaseState } = agentDb.stats();
  res.status(leaseState === "poisoned" ? 500 : 200).json({ leaseState });
});

process.on("SIGTERM", async () => {
  draining = true;
  await server.close();
  await agentDb.close();
  process.exit(0);
});
```

See [Architecture and tradeoffs](./architecture.md#deferred-writes-and-single-object-leases) for how provisional reads during surge handoffs and lease fencing work under the hood.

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
- **`transact(fn)`:** Batch multiple statements into one atomic SQLite transaction. In immediate mode, concurrent writes queued behind an in-flight upload can share one conditional `PUT` through group commit; in `singleWriter()` mode, writes commit locally after lease acquisition and flush on the configured interval or on `flush()`.
- **`flush()`:** Persist any buffered writes in `singleWriter()` mode and wait for accepted commits to finish. In immediate mode, `flush()` drains in-flight writes as a safe no-op so application code stays portable across presets.

In immediate mode, if another writer updates the database object before your conditional upload lands, Puddle downloads the latest snapshot and replays the SQL statement or transaction callback. Keep `transact()` and `db.transaction()` callbacks deterministic and free of external side effects such as sending emails or charging cards. In `readOnly()` mode, mutating calls throw `ConfigurationError` synchronously without touching remote storage.

## Next steps

- Manage many isolated databases in one bucket with [Sharding and buckets](./sharding-and-buckets.md).
- Configure S3, Cloudflare R2, or Google Cloud Storage in [Storage providers](./storage-providers.md).
- Read how conditional writes, read freshness, and workload limits work in [Architecture and tradeoffs](./architecture.md).
- Look up every method, option, event, and error code in the [API reference](./api-reference.md).
