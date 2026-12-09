<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# @puddledb/puddle

**Little databases for your bucket.**

Skip persistent disks, sidecar daemons, connection pools, and always-on infrastructure with real SQLite persisted directly to S3, GCS, or R2.

[puddledb.dev](https://puddledb.dev) · [GitHub](https://github.com/PuddleDB/puddle) · [Getting started](./docs/getting-started.md) · [API reference](./docs/api-reference.md)

## Why Puddle

- **Free-flowing SQLite:** Run real SQLite on your own bucket at raw object storage prices, with no vendor lock-in, no proprietary query or row limits, and no per-row billing. Standard SQLite in, standard SQLite out, so you can move anywhere later.
- **Thousands of tenants, no leaks:** Bring the sharded SQLite pattern popularised by Cloudflare D1, Durable Objects, and Turso to whatever compute and bucket you choose.
- **Instant databases on tap:** New databases are created on first write with no provisioning step. Point Puddle at a bucket and open isolated databases on demand, while idle ones clear out of memory automatically.
- **Safe concurrent writes:** Colliding writers never overwrite each other. Puddle commits through native S3 and GCS conditional writes and replays conflicts automatically, giving you safe transactions straight against object storage with no coordinator to run.
- **Fast local reads:** Puddle keeps a local copy of the SQLite file so queries run in-process. By default, reads check for remote updates so multiple clients stay consistent; opt into bounded staleness, stale-while-revalidate (SWR), or exclusive-owner mode for 100% local, zero-network reads.
- **Built-in forks and backups:** Copy an object to fork or back up a database, or download any snapshot and open it in `sqlite3`. Because every database is a plain `.db` file, your bucket handles it out of the box.

## Install

```sh
npm install @puddledb/puddle
```

Works with Node.js, Bun, and Drizzle ORM across AWS S3, Google Cloud Storage, Cloudflare R2, and MinIO. See [Getting started](./docs/getting-started.md) for runtime entry points and provider setup.

## Quickstart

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

## Limitations

Puddle waits for the bucket to acknowledge a full-file upload on every committed write (so writes carry object-storage round-trip latency that grows with file size and network distance) and downloads the full file on cold open or remote change. It scales horizontally across many small, isolated databases.

Idle databases pay only raw object storage and warm local reads carry zero per-row fees, while every committed write is a bucket Class A `PUT`. Keep individual databases small with low write contention. Because every database is a plain SQLite file, switching later is easy: if a single database grows large or write-heavy and you can run a sidecar on a persistent disk, swap to [Litestream](https://litestream.io/) instead; if you want to stay serverless at high write volume or frequent concurrent writes, swap to [Turso](https://turso.tech/), [Cloudflare D1](https://developers.cloudflare.com/d1/), [Durable Objects](https://developers.cloudflare.com/durable-objects/), or a managed relational database instead.

## Documentation

| Guide                                                  | Topics                                                                                        |
| :----------------------------------------------------- | :-------------------------------------------------------------------------------------------- |
| [Getting started](./docs/getting-started.md)           | Installation, runtime setup (Node.js, Bun, Drizzle ORM), queries, and transactions            |
| [Sharding and buckets](./docs/sharding-and-buckets.md) | Opening isolated databases on demand, Drizzle integration, lazy migrations, and memory limits |
| [Storage providers](./docs/storage-providers.md)       | AWS S3, Cloudflare R2, MinIO, Google Cloud Storage, custom stores, forking, and backups       |
| [Architecture and tradeoffs](./docs/architecture.md)   | Snapshot lifecycle, conflict replay, read freshness, cost, size limits, and workload fit      |
| [API reference](./docs/api-reference.md)               | Complete reference for entry points, clients, buckets, options, events, and errors            |

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).

Built by [strange.computer](https://strange.computer).
