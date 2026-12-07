<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# @puddledb/puddle

Little SQLite databases in your bucket.

Puddle is a database persistence layer that puts SQLite directly onto standard cloud storage buckets like S3 or Google Cloud Storage.

It pairs naturally with serverless runtimes like Cloud Run and AWS Lambda, letting you run stateful services that scale to zero without provisioning persistent disks or always-on databases. There are no connection pools to manage. Because each database is a single file in a bucket, you can run one database for a small service or shard into thousands of isolated databases per agent, workspace, or tenant, like a lightweight, bucket-backed alternative to Durable Objects.

Choose Puddle for simple SQLite workloads that fit in database files stored in a bucket.

> Built by the team behind [protos.rip](https://protos.rip) for diskless deployments of [Protorip Registry Server](https://github.com/Protorip/registry-server).

## Patterns

Puddle fits two main shapes:

- **One database per entity (sharded):** Give each AI agent, session, workspace, or tenant its own key (such as `agents/<id>.db` or `workspaces/<id>.db`). Sharding keeps each database small (kilobytes to a few megabytes) and removes write contention between entities. Idle databases cost only object storage, and each entity stays isolated in a standard `.sqlite` file that you can export, inspect with `sqlite3`, or delete with a single object delete.
- **One database per service:** Back a stateless service, internal tool, or self-hosted server on Cloud Run, AWS Lambda, ECS Fargate, or Kubernetes without attached disks or an always-on database server.

Because every committed state is a plain SQLite file in object storage, standard bucket operations work directly on your databases:

- **Forking and branching:** Copy an object key (`CopyObject` on S3 or object copy on GCS) to clone an agent checkpoint, workspace, or preview database.
- **Point-in-time recovery:** Enable Object Versioning with a noncurrent-version lifecycle rule (for example 14 to 30 days) to roll back any database to an earlier committed transaction.

## Quickstart

Choose an entry point for your runtime.

- Node.js 20+ with `better-sqlite3` 9+: `@puddledb/puddle/better-sqlite3`. On Node.js 20, install a compatible driver release such as `better-sqlite3@12`.
- Node.js 24.16+ with built-in `node:sqlite`: `@puddledb/puddle/node`.
- Bun 1.4.5+: `@puddledb/puddle/bun`.

```sh
npm install @puddledb/puddle
# Optional: install drizzle-orm to use the Drizzle adapter
npm install drizzle-orm
```

### With Drizzle

Import `drizzle` from the entry point for your runtime. Standard Drizzle options (`schema`, `logger`, `casing`) work out of the box, including relational queries (`db.query.*`).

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

### Per-agent or per-workspace databases

Use `createBucket` to create a `PuddleBucket` that manages multiple databases. Pass the object key to `bucket.read(key, fn)` or `bucket.transact(key, fn)`. The bucket opens each database on first use. Import `createBucket` from the entry point for your runtime.

```ts
import { createBucket } from "@puddledb/puddle/node";

const bucket = createBucket({
  s3: { bucket: "my-agent-state", region: "us-east-1" },
});

async function recordAgentStep(agentId: string, summary: string) {
  await bucket.transact(`agents/${agentId}.db`, (conn) => {
    conn.exec("CREATE TABLE IF NOT EXISTS steps (summary TEXT NOT NULL)");
    conn.run("INSERT INTO steps (summary) VALUES (?)", [summary]);
  });

  return bucket
    .client(`agents/${agentId}.db`)
    .all("SELECT summary FROM steps ORDER BY rowid DESC LIMIT 10");
}
```

To query the same database with Drizzle, pass a keyed client from the bucket.

```ts
import { drizzle } from "@puddledb/puddle/drizzle";
import { sql } from "drizzle-orm";

const agentId = "agent-42";
await recordAgentStep(agentId, "Started");
const db = drizzle(bucket.client(`agents/${agentId}.db`));
const steps = await db.all(sql`SELECT summary FROM steps`);
```

Call `await bucket.close()` during application shutdown.

### On Cloud Run with Google Cloud Storage

Pass `gcs` instead of `s3` to use native GCS conditional writes. On Cloud Run, GKE, or GCE, credentials resolve automatically from the metadata server.

```ts
import { open } from "@puddledb/puddle/node"; // or "@puddledb/puddle/bun"

const client = await open({
  gcs: { bucket: "my-app-db" },
  key: "app.db",
  initConnection(conn) {
    conn.exec("PRAGMA foreign_keys = ON;");
  },
});

try {
  await client.exec("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT)");
  await client.run("INSERT OR REPLACE INTO kv VALUES (?, ?)", ["env", "prod"]);

  const row = await client.get<{ value: string }>("SELECT value FROM kv WHERE key = ?", ["env"]);
  console.log(row?.value);
} finally {
  await client.close();
}
```

### Query and transaction methods

Use `all(sql, params)` for all matching rows and `get(sql, params)` for the first row or `undefined`. Both methods read from the local snapshot for read-only SQL and persist mutations such as `INSERT … RETURNING` before returning rows. Use `read(fn)` to run multiple reads against the same snapshot.

Each sequential `run(sql, params)` or `exec(sql)` commits one snapshot upload. Use `transact(fn)` to batch multiple statements into one atomic transaction and one successful upload, as in the agent example. Concurrent writes can share an upload through group commit. If a conditional upload conflicts, Puddle reloads the latest snapshot and replays the SQL or transaction callback, so keep callbacks free of external side effects.

## How does it work?

Puddle is a thin wrapper over SQLite in Node and Bun that coordinates reading from and saving back to a SQLite file in your bucket. Using the native compare-and-swap primitives of S3 and GCS, it prevents concurrent writes from overwriting each other and replays the transaction against the latest file if two writers collide.

```text
Boot   ──► GET key ──► open local SQLite DB

Read   ──► within maxStalenessMs?
             ├─ yes ──► query local snapshot (0 network calls)
             └─ no  ──► HEAD ──► unchanged: query local snapshot
                             └── changed:   GET + swap snapshot

Write  ──► run on staging DB ──► serialize ──► conditional PUT
             ├─ 200 OK  ──► swap snapshot + resolve
             └─ 412/409 ──► GET latest + replay transaction
```

## Tradeoffs

Puddle scales horizontally across keys (thousands of small, isolated databases) rather than vertically inside one key. Because each commit uploads the full file, each individual database file works best when it stays small and has low write concurrency.

Writes are always serialized by the bucket, whether you run one instance or many. Read freshness is tunable depending on your workload:

- **Single client:** Reads stay local with zero network calls and full consistency.
- **Multiple clients with bounded staleness or SWR:** Reads stay fast and local across replicas or during rolling deployments, while refreshes keep each instance within your freshness window.
- **Multiple clients with fresh reads:** Set `maxStalenessMs: 0` to check the bucket before every read, trading an extra `HEAD` request for cross-replica read-after-write consistency.

If you need high write throughput on a single SQLite database or multi-gigabyte files, consider [Litestream](https://litestream.io/). For large analytical datasets over object storage, consider [DuckDB](https://duckdb.org/). For general operational workloads or high-throughput actors, use a managed relational database, [Cloudflare D1](https://developers.cloudflare.com/d1/), or [Durable Objects](https://developers.cloudflare.com/durable-objects/).

## Database size limits

`maxDatabaseBytes` caps snapshot downloads and uploads at 64 MiB by default. Set it to a positive safe integer in bytes to change the limit, or to `Infinity` to disable the limit and size warnings.

With a finite limit, Puddle warns once per client when a snapshot first reaches `sizeWarningPercent` during open, refresh, or commit. The threshold defaults to `80` and accepts numbers greater than 0 and less than 100. Set `sizeWarningPercent: false` to disable warnings.

The `sizeWarning` event reaches `onEvent` with `byteLength`, `maxDatabaseBytes`, and `percent`, the actual snapshot size as a percentage of the limit. Puddle also logs a warning by default. Set `logSizeWarnings: false` to suppress the console warning while keeping the event.

## Storage providers

- **S3-compatible (`s3`):** Works with AWS S3, Cloudflare R2, MinIO, and other stores that enforce conditional `PutObject` preconditions (`If-Match` and `If-None-Match`). If you pass your own `@aws-sdk/client-s3` instance, configure `maxAttempts: 1`.
- **Google Cloud Storage (`gcs`):** Uses the native GCS JSON API with `ifGenerationMatch`. On Cloud Run, GKE, or GCE, credentials resolve automatically from `GOOGLE_APPLICATION_CREDENTIALS` or the metadata server; you can also pass `serviceAccount`, `credentialsFile`, `getAccessToken`, or `accessToken`.
- **Bucket setup:** Enable Object Versioning with a noncurrent-version lifecycle rule (for example 14 to 30 days) for point-in-time recovery and bounded storage cost.

## API

### Entry points

| Import path                       | Exports                                                                                                                                                     |
| :-------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@puddledb/puddle`                | `openPuddle`, `createPuddleBucket`, `createS3ObjectStore`, `createGcsObjectStore`, `verifyStoreConditionalWrites`, error classes, and TypeScript interfaces |
| `@puddledb/puddle/node`           | `open`, `createBucket`, `drizzle`, `nodeSqliteEngine`                                                                                                       |
| `@puddledb/puddle/better-sqlite3` | `open`, `createBucket`, `drizzle`, `betterSqlite3Engine`, `createBetterSqlite3Engine`                                                                       |
| `@puddledb/puddle/bun`            | `open`, `createBucket`, `drizzle`, `bunSqliteEngine`                                                                                                        |
| `@puddledb/puddle/drizzle`        | `drizzle(client, config?)`                                                                                                                                  |

### Client methods

| Method                     | Description                                                                   |
| :------------------------- | :---------------------------------------------------------------------------- |
| `client.all(sql, params?)` | Return all rows and persist changes for mutating SQL                          |
| `client.get(sql, params?)` | Return the first row or `undefined` and persist changes for mutating SQL      |
| `client.run(sql, params?)` | Execute one statement and return its mutation metadata                        |
| `client.exec(sql)`         | Execute SQL in a transaction without returning rows                           |
| `client.read(fn)`          | Run a read callback against the local snapshot, refreshing when stale         |
| `client.transact(fn)`      | Run a write transaction on a staging DB and persist via conditional `PUT`     |
| `client.refresh()`         | Check remote metadata immediately and swap the local snapshot if it changed   |
| `client.stats()`           | Return current `etag`, `byteLength`, `lastVerifiedAt`, and operation counters |
| `client.close()`           | Drain active reads and writes, then close SQLite and owned store resources    |

### Options

| Option                    | Default        | Description                                                                                           |
| :------------------------ | :------------- | :---------------------------------------------------------------------------------------------------- |
| `s3` / `gcs` / `store`    | _(required)_   | S3 config, native GCS config, or custom `ObjectStore` (supply one)                                    |
| `key`                     | _(required)_   | Object key for the SQLite file                                                                        |
| `disk`                    | `false`        | Use temporary local files for SQLite snapshots                                                        |
| `maxStalenessMs`          | `15_000`       | Freshness window in ms (`0` checks on every read; `Infinity` disables automatic checks)               |
| `readMode`                | `"revalidate"` | `"revalidate"` waits for refresh before reading; `"swr"` refreshes in the background                  |
| `maxRetries`              | `5`            | Maximum conflict-replay retries on `412`/`409`                                                        |
| `retryBaseDelayMs`        | `25`           | Base delay in ms for jittered exponential backoff                                                     |
| `groupCommit`             | `true`         | Batch writes queued behind an in-flight upload into a single conditional `PUT`                        |
| `maxDatabaseBytes`        | `67_108_864`   | Maximum snapshot size in bytes for downloads and uploads. `Infinity` disables the limit and warnings. |
| `sizeWarningPercent`      | `80`           | Percentage of a finite limit that triggers a warning. `false` disables warnings.                      |
| `logSizeWarnings`         | `true`         | Log size warnings to the console independently of `onEvent`.                                          |
| `verifyConditionalWrites` | `false`        | Probe conditional-write support on startup using a temporary sibling key                              |
| `initConnection`          | `undefined`    | Runs whenever a local SQLite connection is opened (for pragmas like `foreign_keys`)                   |
| `onEvent`                 | `undefined`    | Observer for `commit`, `refresh`, `conflict`, `sizeWarning`, and `error` events                       |

Set `disk: true` to keep active and staging snapshots in a per-client directory under the OS temp directory. Use `disk: { dir: "/path/to/temp" }` to choose an existing, writable parent directory. `client.close()` removes the per-client directory. The bucket remains the durable store, and each upload and download still buffers the full snapshot.

### Bucket methods

| Method                     | Description                                                                                                                                                                                                                                                                                                                                                        |
| :------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bucket.read(key, fn)`     | Lease the database for a read and refresh its snapshot according to the configured read policy.                                                                                                                                                                                                                                                                    |
| `bucket.transact(key, fn)` | Lease the database for a write transaction and persist the updated snapshot to object storage.                                                                                                                                                                                                                                                                     |
| `bucket.refresh(key)`      | Lease the database and check for a newer snapshot immediately.                                                                                                                                                                                                                                                                                                     |
| `bucket.lease(key, fn)`    | Hold one client across multiple operations until the callback settles. Use the client only inside the callback and let the bucket close it.                                                                                                                                                                                                                        |
| `bucket.client(key)`       | Get a lazy client handle for Drizzle or direct SQL with `all`, `get`, `run`, and `exec`. Each operation acquires its own lease and reopens the database if it was evicted. Handle stats reflect the resident client and return zero counters and a null ETag when the client is absent or the handle is closed. Closing the handle disables it and evicts the key. |
| `bucket.evict(key)`        | Wait for active leases on the key, then close the cached client. Returns whether it evicted a client. Await eviction outside leased callbacks.                                                                                                                                                                                                                     |
| `bucket.stats()`           | Report client count (including pending opens), snapshot bytes, hits, misses, evictions, and active leases. Coalesced accesses to a pending open count as hits.                                                                                                                                                                                                     |
| `bucket.close()`           | Drain accepted work, close cached clients, and close the store if the bucket created it. New database operations fail with `DatabaseClosedError` once shutdown begins. Await shutdown outside leased callbacks.                                                                                                                                                    |

### Bucket options

| Option                 | Default                 | Description                                                                                                                          |
| :--------------------- | :---------------------- | :----------------------------------------------------------------------------------------------------------------------------------- |
| `store` / `s3` / `gcs` | Required                | Supply one storage source for all keys. The caller retains ownership of a supplied `store`.                                          |
| `maxClients`           | `64`                    | Client count at which idle eviction starts. Accepts a positive safe integer or `Infinity` to disable the count limit.                |
| `maxTotalBytes`        | `268_435_456` (256 MiB) | Total current snapshot bytes at which idle eviction starts. Accepts a positive safe integer or `Infinity` to disable the byte limit. |
| `onBucketEvent`        | `undefined`             | Observe `open`, `hit`, `evict`, and `close` events.                                                                                  |

When either limit is exceeded, the bucket evicts the least recently used idle clients first. Active leases can temporarily exceed either limit. With a finite byte limit, a snapshot larger than that limit is evicted once idle. The per-database `maxDatabaseBytes` still applies to downloads and writes.

The bucket forwards client options such as `disk` and `maxStalenessMs` to each database. With `@puddledb/puddle`, use `createPuddleBucket({ ...options, engine })` to supply the SQLite engine explicitly.

### Errors

All errors extend `PuddleError` and carry a `.code` string:

| Error                              | `.code`                         | Meaning                                                                   |
| :--------------------------------- | :------------------------------ | :------------------------------------------------------------------------ |
| `ConfigurationError`               | `CONFIGURATION`                 | Invalid options, credentials, or Node version for `@puddledb/puddle/node` |
| `ConditionalWriteUnsupportedError` | `CONDITIONAL_WRITE_UNSUPPORTED` | Store does not enforce conditional writes or omitted version metadata     |
| `ConflictError`                    | `CONFLICT`                      | Conditional upload retries exhausted (`attempts`, `lastEtag`)             |
| `AmbiguousWriteError`              | `AMBIGUOUS_WRITE`               | Upload failed and the remote commit outcome could not be confirmed        |
| `DatabaseTooLargeError`            | `DATABASE_TOO_LARGE`            | Downloaded or serialized database exceeds `maxDatabaseBytes`              |
| `InvalidDatabaseError`             | `INVALID_DATABASE`              | Remote bytes are not a valid SQLite 3 database                            |
| `DatabaseClosedError`              | `DATABASE_CLOSED`               | Operation attempted after `close()` started                               |

## FAQ

### What happens when two writers collide?

Every write runs inside a SQLite transaction on a staging copy and uploads with a conditional `PUT`. If another writer committed first, the bucket rejects the upload with `412` or `409`; Puddle downloads the latest file and replays the write callback up to `maxRetries` times. Keep `client.transact()` and `db.transaction()` callbacks free of external side effects, and configure per-connection pragmas in `initConnection`.

### How big can a database be?

The default cap is 64 MiB (`maxDatabaseBytes`) for both downloads and uploads. Because each commit uploads the full file, individual database files work best in the kilobytes to low tens of megabytes. If your total dataset is larger, shard across keys (such as one database per agent, workspace, or tenant) so each file stays small while total bucket storage remains unbounded.

### How do backups and recovery work?

Enable Object Versioning on your bucket with a lifecycle rule to expire older versions after 14 to 30 days. Every committed transaction is a complete, standard SQLite file that you can download, inspect with `sqlite3`, or roll back directly in your bucket.

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE). Copyright 2026 Strange Computer (Marc Porciuncula).
