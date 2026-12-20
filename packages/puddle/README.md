<p>
  <img src="https://puddledb.dev/assets/readme-logo.png" alt="Puddle" width="120" height="120" />
</p>

# @puddledb/puddle

**Little databases for your bucket.**

Skip persistent disks, sidecar daemons, connection pools, and always-on infrastructure with real SQLite persisted directly to S3, GCS, or R2.

[puddledb.dev](https://puddledb.dev) · [GitHub](https://github.com/PuddleDB/puddle) · [Getting started](./docs/getting-started.md) · [API reference](./docs/api-reference.md)

## Why Puddle

- **Free-flowing SQLite:** Run real SQLite on your own bucket at raw object storage prices, with no vendor lock-in, no proprietary query or row limits, and no per-row billing. Migrate later by taking your `.db` file with you.
- **Thousands of tenants, no leaks:** Bring the sharded SQLite pattern popularised by Cloudflare D1, Durable Objects, and Turso to whatever compute and bucket you choose.
- **Instant databases on tap:** New databases are created on first write with no provisioning step. Point Puddle at a bucket and open isolated databases on demand, while idle ones clear out of memory automatically.
- **Safe writes without a coordinator:** Run durable transactions straight against object storage, where colliding writers never overwrite each other. Choose strict per-write durability or fast local writes when a single owner drives a database.
- **Fast local reads:** Keep a local copy of each SQLite file so queries run in-process, with consistency that stretches from fresh checks across clients to zero-network local reads.
- **Built-in forks and backups:** Copy an object to fork or back up a database, or download to inspect locally with `sqlite3`. Because every database is a plain `.db` file, your bucket handles it out of the box.

## Install

```sh
npm install @puddledb/puddle
```

Works with Node.js, Bun, and Drizzle ORM across AWS S3, Google Cloud Storage, and Cloudflare R2. See [Getting started](./docs/getting-started.md) for runtime entry points and provider setup.

## Quickstart

### Single database

Open a single SQLite file directly against your bucket for a standalone service or tool.

```ts
import { open, cachedReads, singleWriter, readOnly } from "@puddledb/puddle/node";

const db = await open({
  s3: { bucket: "my-app", region: "us-east-1" },
  key: "app.db",
  // Puddle uses safe consistency defaults (immediate writes + fresh check on each read)
  // to ensure correctness in all workloads, but it can have poor performance.
  //
  // Select from or customise a preset that matches your workload
  // to opt-in to better performance with trade-offs
  // ...cachedReads(),  // multi-instance reads and writes with 15s stale read cache
  // ...singleWriter(), // single owner per database, less durability on hard process crash
  // ...readOnly(),     // rejects all writes; optionally cache reads to reduce bucket operations
});

await db.run("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT)");
await db.run("INSERT OR REPLACE INTO kv VALUES (?, ?)", ["env", "prod"]);

const row = await db.get<{ value: string }>("SELECT value FROM kv WHERE key = ?", ["env"]);
await db.close();
```

See [Workload presets](#workload-presets) to compare presets and tradeoffs.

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

## Workload presets

Without a preset, `open()`, `drizzle()`, and `createBucket()` use the safe default: every read checks the bucket (`maxStalenessMs: 0`) and every write waits for a conditional `PUT`. Before shipping, confirm it fits your traffic or choose a preset matching your workload:

| Preset                | Reads                                       | Writes                                          | When to use                                                                                                                                   |
| :-------------------- | :------------------------------------------ | :---------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------- |
| _No preset (default)_ | Check bucket every read                     | Immediate conditional `PUT`                     | Serverless or multi-instance services needing immediate durability and cross-client read-after-write consistency                              |
| `cachedReads()`       | Local for `15_000` ms, then revalidate      | Immediate conditional `PUT`                     | Read-heavy multi-instance APIs and dashboards that can tolerate brief read staleness                                                          |
| `singleWriter()`      | Local while active (`Infinity`)             | Local `<1 ms` commits, flushed every `1_000` ms | Single-instance apps, AI agents, or single-owner workspaces; coordinates ownership with a metadata lease (`puddle-lease`) on the `.db` object |
| `readOnly()`          | Configurable (checks every read by default) | Rejected synchronously                          | Read-only workers, replicas, and inspection views that must never mutate or acquire write leases                                              |

```ts
import { open, cachedReads, singleWriter, readOnly } from "@puddledb/puddle/node";

// Multi-instance read-heavy API: cache snapshots for 15s (override readMode: "swr" for background refresh)
const apiDb = await open({
  s3: { bucket: "my-app", region: "us-east-1" },
  key: "catalog.db",
  ...cachedReads(),
});

// Single-owner AI agent or workspace: fast local writes + background flushes
const agentDb = await open({
  s3: { bucket: "my-app", region: "us-east-1" },
  key: "agents/run-84.db",
  ...singleWriter({
    onConflict(error) {
      console.error("Unexpected competing writer:", error.message);
      process.exit(1);
    },
  }),
});
await agentDb.run("INSERT INTO steps (summary) VALUES (?)", ["indexed files"]);
await agentDb.flush(); // optional explicit durability barrier
await agentDb.close(); // flushes pending writes and releases the lease

// Read-only dashboard: never acquires a lease or writes to storage
const viewerDb = await open({
  s3: { bucket: "my-app", region: "us-east-1" },
  key: "agents/run-84.db",
  ...readOnly({ maxStalenessMs: 15_000 }),
});
```

For preset overrides, durability tradeoffs, serverless flushing, and rolling deploys, see [Getting started](./docs/getting-started.md#choose-a-workload-preset). To skip presets and pass client options directly, see the [API reference](./docs/api-reference.md#client-options).

## Limitations

In the default mode, Puddle waits for the bucket to acknowledge a full-file upload on every committed write (so writes carry object-storage round-trip latency that grows with file size and network distance) and downloads the full file on cold open or remote change. With `singleWriter()`, sequential mutations commit locally and batch into periodic or explicit flushes, trading immediate per-write durability (an ungraceful `SIGKILL` or OOM can lose writes buffered since the last `flush()`) for low write latency and fewer bucket `PUT` requests. It scales horizontally across many small, isolated databases.

Idle databases pay only raw object storage and warm local reads carry zero per-row fees, while each upload is a bucket Class A `PUT`. Keep individual databases small with low multi-writer contention. Because every database is a plain SQLite file, switching later is easy: if a single database grows large or write-heavy and you can run a sidecar on a persistent disk, swap to [Litestream](https://litestream.io/) instead; if you want to stay serverless at high write volume or frequent concurrent writes, swap to [Turso](https://turso.tech/), [Cloudflare D1](https://developers.cloudflare.com/d1/), [Durable Objects](https://developers.cloudflare.com/durable-objects/), or a managed relational database instead.

## Documentation

| Guide                                                  | Topics                                                                                       |
| :----------------------------------------------------- | :------------------------------------------------------------------------------------------- |
| [Getting started](./docs/getting-started.md)           | Installation, runtime setup, workload presets, Drizzle ORM, and rolling deploys              |
| [Sharding and buckets](./docs/sharding-and-buckets.md) | Opening isolated databases on demand, preset topologies, lazy migrations, and memory limits  |
| [Storage providers](./docs/storage-providers.md)       | AWS S3, Cloudflare R2, Google Cloud Storage, custom stores, leases, forking, and backups     |
| [Architecture and tradeoffs](./docs/architecture.md)   | Snapshot lifecycle, conflict replay, deferred leases, read freshness, cost, and workload fit |
| [API reference](./docs/api-reference.md)               | Entry points, presets, clients, buckets, options, events, and errors                         |

## License

Apache-2.0. See [LICENSE](./LICENSE) and [NOTICE](./NOTICE).

Built by [strange.computer](https://strange.computer).
