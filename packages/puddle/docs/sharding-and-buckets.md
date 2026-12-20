# Sharding and buckets

Puddle scales horizontally across isolated databases in a bucket. Splitting state into one SQLite file per database keeps each file small, isolates write contention and failures, and avoids partition columns in your tables.

Use `createBucket` to address multiple databases from the same code through a shared `PuddleBucket` LRU cache. A bucket can store thousands of idle `.db` files cheaply at rest, while each running process works best with a bounded active working set (or exclusive ownership of one database per worker) so snapshots stay warm in memory instead of thrashing eviction.

## Create a bucket

Import `createBucket` from your runtime entry point (`@puddledb/puddle/node`, `@puddledb/puddle/bun`, or `@puddledb/puddle/better-sqlite3`). New databases are created on first write with no provisioning step, and idle databases stay in object storage while their local handles are evicted from memory automatically.

```ts
import { createBucket, cachedReads, singleWriter, readOnly } from "@puddledb/puddle/node";

const bucket = createBucket({
  s3: { bucket: "my-chats", region: "us-east-1" },
  // Puddle uses safe consistency defaults (immediate writes + fresh check on each read)
  // to ensure correctness in all workloads, but it can have poor performance.
  //
  // Select from or customise a preset that matches your routing
  // to opt-in to better performance with trade-offs
  // ...cachedReads(),  // multi-instance reads and writes with 15s stale read cache
  // ...singleWriter(), // single owner per database, less durability on hard process crash
  // ...readOnly(),     // rejects all writes; optionally cache reads to reduce bucket operations
});
```

If you import from `@puddledb/puddle` directly instead of a runtime entry point, call `createPuddleBucket({ ...options, engine })` and supply the SQLite engine explicitly.

See [Workload presets for sharded buckets](#workload-presets-for-sharded-buckets) for routing tradeoffs.

## Choose how to access a database

A `PuddleBucket` offers three ways to work with a database. Pick the one that matches how long you need the database pinned in memory:

| Pattern                                                 | When to use                                                                                                                                            | Lease and lifecycle                                                                                                    |
| :------------------------------------------------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------- |
| **`bucket.read(key, fn)` / `bucket.transact(key, fn)`** | Quick, single-step SQL reads or writes across many databases.                                                                                          | Acquires a lease for that one operation and releases it as soon as `fn` settles.                                       |
| **`bucket.lease(key, fn)`**                             | Multi-step work on one database (for example, refreshing before reading, or wrapping a pinned `client` in Drizzle to migrate and run several queries). | Pins the underlying `PuddleClient` in the cache until `fn` settles, then releases the lease automatically.             |
| **`bucket.client(key)`**                                | Passing a long-lived `PuddleClient` handle to Drizzle (`drizzle(bucket.client(key))`) or repository helpers without holding a lease between requests.  | Lazy: acquires and releases a lease on each call, and reopens the database transparently if it was evicted while idle. |

If your service only uses a single database (or a fixed handful) and you prefer to open and close clients manually instead of using an LRU cache, call `open()` directly as shown in [Getting started](./getting-started.md).

### Workload presets for sharded buckets

Because `createBucket` forwards client options to every opened database, match a preset to how requests route to your workers (or skip presets and pass client options directly from the [API reference](./api-reference.md#client-options)):

- **Multiple workers sharing databases (default or `...cachedReads()`):** Keep the default (`maxStalenessMs: 0`) so writes from any worker appear immediately, or spread `...cachedReads()` when a 15-second staleness window is acceptable. Call `client.refresh()` inside `bucket.lease` when a specific workflow requires the latest snapshot.
- **Single active owner per database (`...singleWriter()`):** Spread `...singleWriter()` into `createBucket` when routing assigns one worker per database at a time. It enables `<1 ms` local commits, zero-network local reads, and per-object metadata leases (`puddle-lease`), flushing consolidated snapshots every second (`flushIntervalMs: 1_000`). A competing worker fails with `LeaseHeldError` after `acquireTimeoutMs` instead of overwriting buffered writes. Call `bucket.evict(key)` or `bucket.close()` to drain pending writes and release leases cleanly; an ungraceful crash (`SIGKILL` or OOM) can lose writes buffered since the last completed flush.
- **Read-only workers (`...readOnly()`):** Spread `...readOnly()` (with optional `maxStalenessMs` and `readMode`) for reader fleets or admin views that must reject mutations synchronously.

```ts
import { createBucket, singleWriter } from "@puddledb/puddle/node";

const agentBucket = createBucket({
  s3: { bucket: "my-agents", region: "us-east-1" },
  ...singleWriter(),
});
```

## Quick reads and writes (`bucket.read` and `bucket.transact`)

Use `bucket.read`, `bucket.transact`, and `bucket.refresh` directly when each request does one self-contained read or write against one database:

```ts
async function appendMessage(chatId: string, author: string, body: string) {
  await bucket.transact(`chats/${chatId}.db`, (conn) => {
    conn.exec(
      "CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, author TEXT NOT NULL, body TEXT NOT NULL, created_at INTEGER NOT NULL)",
    );
    conn.run("INSERT INTO messages (author, body, created_at) VALUES (?, ?, ?)", [
      author,
      body,
      Date.now(),
    ]);
  });
}

async function listMessages(chatId: string) {
  return bucket.read(`chats/${chatId}.db`, (conn) =>
    conn.all<{ author: string; body: string; created_at: number }>(
      "SELECT author, body, created_at FROM messages ORDER BY created_at",
    ),
  );
}
```

## Pin a client for multi-step work (`bucket.lease`)

Use `bucket.lease(key, fn)` when you need a `PuddleClient` across multiple operations on the same database and do not want the bucket cache to evict it mid-workflow:

```ts
import { asc } from "drizzle-orm";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { drizzle } from "@puddledb/puddle/drizzle";

const messages = sqliteTable("messages", {
  id: integer().primaryKey({ autoIncrement: true }),
  author: text().notNull(),
  body: text().notNull(),
  createdAt: integer("created_at").notNull(),
});

async function refreshAndListMessages(chatId: string) {
  return bucket.lease(`chats/${chatId}.db`, async (client) => {
    await client.refresh();
    const db = drizzle(client);
    return db.select().from(messages).orderBy(asc(messages.createdAt));
  });
}
```

Use the leased `client` only inside the callback and do not call `client.close()` on it; the bucket releases the lease automatically when the callback settles. Do not call `bucket.evict(key)` or `bucket.close()` from inside a leased callback, because both wait for active leases to finish.

## Lazy database handles (`bucket.client`)

Call `bucket.client(key)` when you want a reusable `PuddleClient` handle (for example, to pass into `drizzle(...)` or a service object) without keeping a lease pinned between calls:

```ts
import { asc } from "drizzle-orm";
import { drizzle } from "@puddledb/puddle/drizzle";

const db = drizzle(bucket.client(`chats/${chatId}.db`));
const history = await db.select().from(messages).orderBy(asc(messages.createdAt));
```

Each query on `db` acquires a lease, runs against the cached client (reopening the database if it was evicted), and releases the lease immediately. Calling `close()` on a bucket client handle disables that handle and evicts the database from the bucket.

## Migrating sharded databases with Drizzle

When your bucket holds hundreds or thousands of SQLite files, you have two ways to roll out schema changes:

- **Lazy migrations in the application layer (recommended starting point):** Run Drizzle migrations on demand when your application opens or leases a database. Only active databases are touched, idle databases upgrade the next time they are used, and you do not have to operate a fleet-wide migration job.
- **Batch migrations across the bucket:** List all database objects under your prefix and run migrations over every file in a background job. This makes sense when you want every file on the latest schema eagerly (for example, before retiring an old schema version or running offline bucket exports), but it requires managing object pagination, concurrency limits, retries, and partially migrated runs.

### Lazy migrations with `bucket.lease` and `@puddledb/puddle/drizzle/migrator`

Wrap `bucket.lease` and `migrate` in a shared accessor so every caller receives an up-to-date Drizzle database:

```ts
import { drizzle } from "@puddledb/puddle/drizzle";
import { migrate } from "@puddledb/puddle/drizzle/migrator";
import migrations from "./drizzle/migrations";
import * as schema from "./schema";

const migrated = new Set<string>();

export async function withChatDb<T>(
  chatId: string,
  fn: (db: ReturnType<typeof drizzle<typeof schema>>) => Promise<T>,
): Promise<T> {
  const file = `chats/${chatId}.db`;

  return bucket.lease(file, async (client) => {
    const db = drizzle(client, { schema });

    if (!migrated.has(file)) {
      await migrate(db, migrations);
      migrated.add(file);
    }

    return fn(db);
  });
}
```

Key properties of this pattern:

- **Zero runtime disk reads:** Bundled `drizzle-kit` migrations avoid reading SQL files from disk for every database. You can also pass `{ migrationsFolder: "./drizzle" }` when local filesystem access is available.
- **Zero unnecessary writes:** After a cold start or cache eviction, `migrate()` checks `__drizzle_migrations` through a local read first and returns without uploading a `PUT` if the database is already up to date. Caching migrated databases per process skips even that local read on subsequent requests.
- **Conflict-safe cold starts:** If two clients touch the same unmigrated database simultaneously, Puddle serializes the migration via conditional `PUT` and rechecks `__drizzle_migrations` on conflict replay so each migration runs once.

## Memory limits and eviction

`PuddleBucket` bounds process memory with two LRU eviction thresholds. If your active working set per process exceeds these limits, repeated eviction and full-file reloads will add latency and object-storage reads, so size your routing or limits around how many databases one instance needs hot at once:

- **`maxClients`** (default `64`): Maximum number of cached clients before idle eviction starts. Pass a positive safe integer or `Infinity` to disable the count limit.
- **`maxTotalBytes`** (default `268_435_456`, 256 MiB): Maximum total snapshot bytes across cached clients before idle eviction starts. Pass a positive safe integer or `Infinity` to disable the byte limit.

When either limit is exceeded, the bucket evicts the least recently used idle clients first. Active leases can temporarily exceed either limit. With a finite `maxTotalBytes`, a single snapshot larger than `maxTotalBytes` is allowed while leased and evicted once idle. The per-database `maxDatabaseBytes` limit still applies to individual downloads and uploads.

Client options such as `disk`, `readOnly`, `deferredWrites`, `maxStalenessMs`, `readMode`, `writeRetry`, `readRetry`, `initConnection`, `maxDatabaseBytes`, and `onEvent` are forwarded to every database opened by the bucket.

## Observe, evict, and shut down

- **`bucket.stats()`:** Returns resident client count (including pending opens), total snapshot bytes, cache `hits`, `misses`, `evictions`, and `activeLeases`. Coalesced accesses to a pending open count as hits.
- **`onBucketEvent`:** Receives `{ type: "open" | "hit" | "evict", key }` and `{ type: "close" }` events.
- **`bucket.evict(key)`:** Waits for active leases on `key`, closes the cached client, and returns whether a client was evicted.
- **`bucket.close()`:** Drains accepted work, closes cached clients, and closes the backing store if the bucket created it. New operations throw `DatabaseClosedError` once shutdown begins.

Call `await bucket.close()` during application shutdown.
