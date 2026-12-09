<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# @puddledb/puddle

**Little databases for your bucket.**

Skip persistent disks, connection pools, and always-on infrastructure with real SQLite persisted directly to S3, GCS, or R2.

[puddledb.dev](https://puddledb.dev) · [GitHub](https://github.com/PuddleDB/puddle) · [Getting started](./docs/getting-started.md) · [API reference](./docs/api-reference.md)

## Why Puddle

- **Free-flowing SQLite:** Run real SQLite on standard object storage with no hosted service lock-in, no row-size limits, no query complexity caps, and no per-row pricing.
- **Thousands of tenants, no leaks:** Bring the sharded SQLite pattern popularised by Cloudflare D1, Durable Objects, and Turso to whatever compute and bucket you choose.
- **Instant databases on tap:** New databases are created on first write with no provisioning step. Point Puddle at a bucket and open isolated databases by key on demand, while idle ones clear out of memory automatically.
- **Safe concurrent writes:** Colliding writers never overwrite each other. Puddle commits through native S3 and GCS conditional writes and replays conflicts automatically, giving you safe transactions straight against object storage with no coordinator to run.
- **Fast local reads:** Puddle downloads the SQLite file locally so reads execute in-process. By default, reads check for remote updates so multiple clients stay consistent; opt into bounded staleness, stale-while-revalidate (SWR), or exclusive-owner mode for zero-network reads.
- **Free forks and rollback:** Copy an object to fork a database, turn on Object Versioning for instant rollback, or download any snapshot and open it in `sqlite3`. Because every database is just a plain `.db` file in your bucket, standard storage tools do the work for free.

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

Point Puddle at a bucket to address isolated databases by key from the same code. New databases are created on first write with no provisioning step, and idle ones clear out of memory automatically.

```ts
import { createBucket } from "@puddledb/puddle/node";

const bucket = createBucket({
  s3: { bucket: "my-chats", region: "us-east-1" },
});

const key = `chats/${chatId}.db`;
await bucket.transact(key, (conn) => {
  conn.exec(
    "CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, author TEXT NOT NULL, body TEXT NOT NULL, created_at INTEGER NOT NULL)",
  );
  conn.run("INSERT INTO messages (author, body, created_at) VALUES (?, ?, ?)", [
    author,
    body,
    Date.now(),
  ]);
});

const messages = await bucket.read(key, (conn) =>
  conn.all("SELECT author, body FROM messages ORDER BY created_at"),
);
```

## Limitations

Puddle uploads the full SQLite file on every committed write and downloads the full file on cold open or remote change. It scales horizontally across keys (many small isolated databases), not vertically inside one busy database.

Keep individual files small with low write contention per key. If you need large single-file SQLite databases, consider [Litestream](https://litestream.io/) or a managed relational database; for frequent concurrent writes on one database, consider PostgreSQL, MySQL, [Cloudflare D1](https://developers.cloudflare.com/d1/), or [Durable Objects](https://developers.cloudflare.com/durable-objects/); for large analytical queries over object storage, consider [DuckDB](https://duckdb.org/).

## Documentation

| Guide                                                  | Topics                                                                                     |
| :----------------------------------------------------- | :----------------------------------------------------------------------------------------- |
| [Getting started](./docs/getting-started.md)           | Installation, runtime setup (Node.js, Bun, Drizzle ORM), queries, and transactions         |
| [Sharding and buckets](./docs/sharding-and-buckets.md) | Opening databases by key, Drizzle integration, lazy migrations, and memory limits          |
| [Storage providers](./docs/storage-providers.md)       | AWS S3, Cloudflare R2, MinIO, Google Cloud Storage, custom stores, forking, and versioning |
| [Architecture and tradeoffs](./docs/architecture.md)   | Snapshot lifecycle, conflict replay, read freshness, size limits, and workload fit         |
| [API reference](./docs/api-reference.md)               | Complete reference for entry points, clients, buckets, options, events, and errors         |

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).

Built by [strange.computer](https://strange.computer).
