<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# Puddle

Little SQLite databases in your bucket.

Puddle is a database persistence layer that puts SQLite directly onto standard cloud storage buckets like S3 or Google Cloud Storage.

It pairs naturally with serverless runtimes like Cloud Run and AWS Lambda, letting you run stateful services that scale to zero without provisioning persistent disks or always-on databases. Because each database is a single file in a bucket, you can run one database for a small service or shard into thousands of isolated databases per agent, workspace, or tenant, like a lightweight, bucket-backed alternative to Durable Objects.

If you do not need a data lake, WAL streaming, or connection pools, choose Puddle for simple SQLite workloads.

> Built by the team behind [protos.rip](https://protos.rip) for diskless deployments of [Protorip Registry Server](https://github.com/Protorip/registry-server).

## Packages

| Package                                 | Description                                                                                                       |
| :-------------------------------------- | :---------------------------------------------------------------------------------------------------------------- |
| [`@puddledb/puddle`](./packages/puddle) | Core SQLite persistence driver for S3-compatible and Google Cloud Storage buckets (Node.js, Bun, and Drizzle ORM) |

## Patterns

Puddle fits two main shapes:

- **One database per entity (sharded):** Give each AI agent, session, workspace, or tenant its own key (such as `agents/<id>.db` or `workspaces/<id>.db`). Sharding keeps each database small (kilobytes to a few megabytes) and removes write contention between entities. Idle databases cost only object storage, and each entity stays isolated in a standard `.sqlite` file that you can export, inspect with `sqlite3`, or delete with a single object delete.
- **One database per service:** Back a stateless service, internal tool, or self-hosted server on Cloud Run, AWS Lambda, ECS Fargate, or Kubernetes without attached disks or an always-on database server.

Because every committed state is a plain SQLite file in object storage, standard bucket operations work directly on your databases:

- **Forking and branching:** Copy an object key (`CopyObject` on S3 or object copy on GCS) to clone an agent checkpoint, workspace, or preview database.
- **Point-in-time recovery:** Enable Object Versioning with a noncurrent-version lifecycle rule (for example 14 to 30 days) to roll back any database to an earlier committed transaction.

## Quickstart

Requires Node.js 24.16+ or Bun 1.4.5+.

```sh
npm install @puddledb/puddle
# Optional: install drizzle-orm to use the Drizzle adapter
npm install drizzle-orm
```

### With Drizzle

Import `drizzle` from `@puddledb/puddle/node` on Node.js or `@puddledb/puddle/bun` on Bun. Standard Drizzle options (`schema`, `logger`, `casing`) work out of the box, including relational queries (`db.query.*`).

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

Create one `ObjectStore` once at startup and pass it to `open` or `drizzle` with a per-entity `key`. Calling `client.close()` releases the local SQLite database while keeping the shared store open.

```ts
import { createS3ObjectStore } from "@puddledb/puddle";
import { open } from "@puddledb/puddle/node"; // or "@puddledb/puddle/bun"

const store = createS3ObjectStore({
  bucket: "my-agent-state",
  region: "us-east-1",
});

async function recordAgentStep(agentId: string, summary: string) {
  const client = await open({
    store,
    key: `agents/${agentId}.db`,
    initConnection(conn) {
      conn.exec("PRAGMA foreign_keys = ON;");
    },
  });

  try {
    await client.transact((conn) => {
      conn.exec(
        "CREATE TABLE IF NOT EXISTS steps (id INTEGER PRIMARY KEY, summary TEXT NOT NULL, created_at INTEGER NOT NULL)",
      );
      conn.run("INSERT INTO steps (summary, created_at) VALUES (?, ?)", [summary, Date.now()]);
    });

    return await client.all("SELECT id, summary, created_at FROM steps ORDER BY id DESC LIMIT 10");
  } finally {
    await client.close();
  }
}
```

For short-lived serverless invocations or agent turns, opening and closing a client per turn keeps memory bounded. If a long-lived server caches open clients across requests, bound the cache size and call `client.close()` on eviction.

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
Boot   ──► GET key ──► open in-memory SQLite DB

Read   ──► within maxStalenessMs?
             ├─ yes ──► query local snapshot (0 network calls)
             └─ no  ──► HEAD ──► unchanged: query local snapshot
                             └── changed:   GET + swap snapshot

Write  ──► run on staging DB ──► serialize ──► conditional PUT
             ├─ 200 OK  ──► swap snapshot + resolve
             └─ 412/409 ──► GET latest + replay transaction
```

## Tradeoffs

Puddle scales horizontally across keys (thousands of small, isolated databases) rather than vertically inside one key. Because each client holds its database in memory and uploads the full file on commit, each individual database file works best when it stays small and has low write concurrency.

Writes are always serialized by the bucket, whether you run one instance or many. Read freshness is tunable depending on your workload:

- **Single client:** Reads stay local in memory with zero network calls and full consistency.
- **Multiple clients with bounded staleness or SWR:** Reads stay fast and local across replicas or during rolling deployments, while refreshes keep each instance within your freshness window.
- **Multiple clients with fresh reads:** Set `maxStalenessMs: 0` to check the bucket before every read, trading an extra `HEAD` request for cross-replica read-after-write consistency.

If you need high write throughput on a single SQLite database or multi-gigabyte files, consider [Litestream](https://litestream.io/). For large analytical datasets over object storage, consider [DuckDB](https://duckdb.org/). For general operational workloads or high-throughput actors, use a managed relational database, [Cloudflare D1](https://developers.cloudflare.com/d1/), or [Durable Objects](https://developers.cloudflare.com/durable-objects/).

## Storage providers

- **S3-compatible (`s3`):** Works with AWS S3, Cloudflare R2, MinIO, and other stores that enforce conditional `PutObject` preconditions (`If-Match` and `If-None-Match`). If you pass your own `@aws-sdk/client-s3` instance, configure `maxAttempts: 1`.
- **Google Cloud Storage (`gcs`):** Uses the native GCS JSON API with `ifGenerationMatch`. On Cloud Run, GKE, or GCE, credentials resolve automatically from `GOOGLE_APPLICATION_CREDENTIALS` or the metadata server; you can also pass `serviceAccount`, `credentialsFile`, `getAccessToken`, or `accessToken`.
- **Bucket setup:** Enable Object Versioning with a noncurrent-version lifecycle rule (for example 14 to 30 days) for point-in-time recovery and bounded storage cost.

See [`packages/puddle/README.md`](./packages/puddle/README.md) for the full API reference, options, error codes, and FAQ.

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE). Copyright 2026 Strange Computer (Marc Porciuncula).
