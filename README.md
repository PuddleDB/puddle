<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# Puddle

**Little databases for your bucket.**

Skip persistent disks, sidecar daemons, connection pools, and always-on infrastructure with real SQLite persisted directly to S3, GCS, or R2.

[puddledb.dev](https://puddledb.dev) · [Getting started](./packages/puddle/docs/getting-started.md) · [Sharding & buckets](./packages/puddle/docs/sharding-and-buckets.md) · [Architecture](./packages/puddle/docs/architecture.md) · [API reference](./packages/puddle/docs/api-reference.md)

## Why Puddle

- **Free-flowing SQLite:** Run real SQLite on your own bucket at raw object storage prices, with no vendor lock-in, no proprietary query or row limits, and no per-row billing. Standard SQLite in, standard SQLite out, so you can move anywhere later.
- **Thousands of tenants, no leaks:** Bring the sharded SQLite pattern popularised by Cloudflare D1, Durable Objects, and Turso to whatever compute and bucket you choose.
- **Instant databases on tap:** New databases are created on first write with no provisioning step. Point Puddle at a bucket and open isolated databases on demand, while idle ones clear out of memory automatically.
- **Safe concurrent writes:** Colliding writers never overwrite each other. Puddle commits through native S3 and GCS conditional writes and replays conflicts automatically, giving you safe transactions straight against object storage with no coordinator to run.
- **Fast local reads:** Puddle keeps a local copy of the SQLite file so queries run in-process. By default, reads check for remote updates so multiple clients stay consistent; opt into bounded staleness, stale-while-revalidate (SWR), or exclusive-owner mode for 100% local, zero-network reads.
- **Built-in forks and backups:** Copy an object to fork or back up a database, or download any snapshot and open it in `sqlite3`. Because every database is a plain `.db` file, your bucket handles it out of the box.

## Use Puddle to build

| Use case                   | Example object     | Fit                                                                                                                                                                                                            |
| :------------------------- | :----------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Durable AI agent state** | `agents/run-84.db` | Keep each agent, run, or session in its own SQLite file. When one node drives an agent at a time, reads stay hot locally, idle agents pay only raw storage, and copying the file branches checkpoints cleanly. |
| **Per-tenant workspaces**  | `tenants/acme.db`  | Give every customer, project, or sandbox its own isolated SQLite file in your own bucket. IAM and data residency stay under your control, and export or deletion is one object operation.                      |
| **Low-traffic services**   | `registry.db`      | Back registries, webhooks, admin tools, or scheduled jobs with a single file. Durable SQL that scales to zero on Cloud Run or AWS Lambda without operating an always-on database server.                       |

## Quickstart

```sh
npm install @puddledb/puddle
```

Works with Node.js, Bun, and Drizzle ORM across AWS S3, Google Cloud Storage, Cloudflare R2, and MinIO. See [Getting started](./packages/puddle/docs/getting-started.md) for runtime entry points and provider setup.

### Single database

Open a single SQLite file directly against your bucket for a standalone service or tool.

```ts
import { open } from "@puddledb/puddle/node";

const db = await open({
  s3: { bucket: "my-app", region: "us-east-1" },
  key: "app.db",
});

await db.run("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT)");
await db.run("INSERT OR REPLACE INTO kv VALUES (?, ?)", ["env", "prod"]);

const row = await db.get<{ value: string }>("SELECT value FROM kv WHERE key = ?", ["env"]);
await db.close();
```

### With Drizzle

Port to Puddle with the Drizzle adapter. Your existing Drizzle schemas, queries, transactions, and migrations work out of the box.

```ts
import { drizzle } from "@puddledb/puddle/node";
import { notes, schema } from "./schema";

const { db, close } = await drizzle(
  {
    s3: { bucket: "my-bucket", region: "us-east-1" },
    key: "app.db",
  },
  { schema },
);

const rows = await db.select().from(notes).limit(10);
await close();
```

### Databases on tap

Point Puddle at a bucket to open isolated databases on demand from the same code. New databases are created on first write with no provisioning step, and idle ones clear out of memory automatically.

```ts
import { createBucket } from "@puddledb/puddle/node";

const bucket = createBucket({
  s3: { bucket: "my-chats", region: "us-east-1" },
});

const file = `chats/${chatId}.db`;
await bucket.transact(file, (conn) => {
  conn.exec(
    "CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, author TEXT NOT NULL, body TEXT NOT NULL, created_at INTEGER NOT NULL)",
  );
  conn.run("INSERT INTO messages (author, body, created_at) VALUES (?, ?, ?)", [
    author,
    body,
    Date.now(),
  ]);
});

const messages = await bucket.read(file, (conn) =>
  conn.all("SELECT author, body FROM messages ORDER BY created_at"),
);
```

## How it works

Puddle keeps a local SQLite snapshot in sync with a single file in your bucket. Reads check for remote updates by default so multiple clients stay consistent (or serve straight from the local snapshot when you opt into cached reads), and writes run inside a SQLite transaction on a staging copy before committing through a conditional write:

```text
puddle.db  ──►  conditional PUT  ──►  200 OK (swap local snapshot)
                  └─ 412/409 conflict  ──►  fetch latest + replay transaction
```

Keep write transactions deterministic and free of external side effects, because conflicts replay them against the latest snapshot.

## Limitations

Puddle waits for the bucket to acknowledge a full-file upload on every committed write and downloads the full file on cold open or remote change. Writes carry object-storage round-trip latency that grows with file size and network distance, while keeping the library small and letting standard buckets handle durability and backups across many small databases.

Idle databases pay only raw object storage and warm local reads carry zero per-row fees, while every committed write is a bucket Class A `PUT`. Keep individual databases small with low write contention. Because every database is a plain SQLite file (and works with Drizzle), outgrowing Puddle does not lock you in:

- **Large or write-heavy single SQLite database (self-hosted):** If your workload can run a sidecar process on a persistent disk, export the `.db` file and swap to [Litestream](https://litestream.io/) instead.
- **High write volume or frequent concurrent writes (hosted):** If you want to stay serverless where per-commit `PUT` costs or write contention become the bottleneck, swap to [Turso](https://turso.tech/), [Cloudflare D1](https://developers.cloudflare.com/d1/), [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/), or a managed relational database instead.

See [Architecture and tradeoffs](./packages/puddle/docs/architecture.md) for read freshness modes, cost tradeoffs, local disk snapshots, and size limits.

## Documentation

| Guide                                                                  | Topics                                                                                        |
| :--------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------- |
| [Getting started](./packages/puddle/docs/getting-started.md)           | Installation, runtime setup (Node.js, Bun, Drizzle ORM), queries, and transactions            |
| [Sharding and buckets](./packages/puddle/docs/sharding-and-buckets.md) | Opening isolated databases on demand, Drizzle integration, lazy migrations, and memory limits |
| [Storage providers](./packages/puddle/docs/storage-providers.md)       | AWS S3, Cloudflare R2, MinIO, Google Cloud Storage, custom stores, forking, and backups       |
| [Architecture and tradeoffs](./packages/puddle/docs/architecture.md)   | Snapshot lifecycle, conflict replay, read freshness, cost, size limits, and workload fit      |
| [API reference](./packages/puddle/docs/api-reference.md)               | Complete reference for entry points, clients, buckets, options, events, and errors            |

## Packages

| Package                                 | Description                                                                                                       |
| :-------------------------------------- | :---------------------------------------------------------------------------------------------------------------- |
| [`@puddledb/puddle`](./packages/puddle) | Core SQLite persistence driver for S3-compatible and Google Cloud Storage buckets (Node.js, Bun, and Drizzle ORM) |

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).

Built by [strange.computer](https://strange.computer).
