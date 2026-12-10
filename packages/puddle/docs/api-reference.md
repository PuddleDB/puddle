# API reference

## Entry points

| Import path                         | Exports                                                                                                                                                     |
| :---------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@puddledb/puddle`                  | `openPuddle`, `createPuddleBucket`, `createS3ObjectStore`, `createGcsObjectStore`, `verifyStoreConditionalWrites`, error classes, and TypeScript interfaces |
| `@puddledb/puddle/node`             | `open`, `createBucket`, `drizzle`, `nodeSqliteEngine`                                                                                                       |
| `@puddledb/puddle/better-sqlite3`   | `open`, `createBucket`, `drizzle`, `betterSqlite3Engine`, `createBetterSqlite3Engine`                                                                       |
| `@puddledb/puddle/bun`              | `open`, `createBucket`, `drizzle`, `bunSqliteEngine`                                                                                                        |
| `@puddledb/puddle/drizzle`          | `drizzle(client, config?)`, `PuddleDatabase`                                                                                                                |
| `@puddledb/puddle/drizzle/migrator` | `migrate(db, config)`, `PuddleMigrationConfig`, `BundledMigrationsConfig`                                                                                   |

## `PuddleClient`

Returned by `open(options)` from a runtime entry point, `openPuddle(options)` from `@puddledb/puddle`, or `bucket.client(key)` from a `PuddleBucket`.

### Client methods

| Method                        | Description                                                                                                                                                                                                      |
| :---------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `client.all<T>(sql, params?)` | Return all rows from one statement. Persists changes before returning for mutating SQL (such as `INSERT ... RETURNING`).                                                                                         |
| `client.get<T>(sql, params?)` | Return the first row or `undefined`. Persists changes before returning for mutating SQL.                                                                                                                         |
| `client.run(sql, params?)`    | Execute one statement in a transaction and return mutation metadata (`changes`, `lastInsertRowid`) after persistence.                                                                                            |
| `client.exec(sql)`            | Execute SQL in a transaction and resolve after persistence.                                                                                                                                                      |
| `client.read(fn)`             | Run a read callback against the local snapshot, refreshing first when stale according to `readMode`.                                                                                                             |
| `client.transact(fn)`         | Run a write callback inside an immediate SQLite transaction on a staging copy and persist via conditional `PUT`. May replay on `412`/`409`.                                                                      |
| `client.refresh()`            | Check remote metadata immediately, swap the local snapshot if it changed, and return `{ changed, etag }`.                                                                                                        |
| `client.stats()`              | Return `{ etag, byteLength, lastVerifiedAt, reads, writes, puts, heads, gets, conflicts, rateLimits, batches, rollbacks }` (`puts`, `heads`, and `gets` include retries; `rateLimits` counts throttled uploads). |
| `client.close()`              | Drain active reads and writes, close SQLite resources, remove any temp disk directory, and close an owned store.                                                                                                 |

### Client options

| Option                    | Default                                                                     | Description                                                                                                                                                                                                                                                                                                                                                                                               |
| :------------------------ | :-------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `s3` / `gcs` / `store`    | Required                                                                    | Supply exactly one storage source. Puddle closes stores it creates from `s3` or `gcs`, but does not close a caller-supplied `store`.                                                                                                                                                                                                                                                                      |
| `key`                     | Required                                                                    | Object name (path) for the SQLite file in the bucket (for example `"app.db"` or `"agents/run-84.db"`).                                                                                                                                                                                                                                                                                                    |
| `engine`                  | Runtime default                                                             | SQLite engine. Supplied automatically by `/node`, `/better-sqlite3`, and `/bun`; required for `openPuddle`.                                                                                                                                                                                                                                                                                               |
| `disk`                    | `false`                                                                     | Store active and staging snapshots in a per-client temp directory (`true` for OS temp dir, or `{ dir }` for a custom writable directory).                                                                                                                                                                                                                                                                 |
| `maxStalenessMs`          | `0`                                                                         | Freshness window in milliseconds before reads check remote metadata. Defaults to `0` (check every read). Use a positive number for bounded staleness, or `Infinity` to disable automatic checks.                                                                                                                                                                                                          |
| `readMode`                | `"revalidate"`                                                              | `"revalidate"` waits for a coalesced freshness check before reading; `"swr"` serves the local snapshot and refreshes in the background.                                                                                                                                                                                                                                                                   |
| `maxRetries`              | `5`                                                                         | Maximum conflict-replay attempts after `412`/`409` precondition failures.                                                                                                                                                                                                                                                                                                                                 |
| `retryBaseDelayMs`        | `25`                                                                        | Base delay in milliseconds for jittered exponential conflict backoff.                                                                                                                                                                                                                                                                                                                                     |
| `writeRetry`              | `{ maxRetries: 4, baseDelayMs: 500, maxDelayMs: 4_000, maxWaitMs: 10_000 }` | Equal-jitter backoff for uploads: retries throttling (`429` or S3 `SlowDown` / `TooManyRequests`) directly, and retries transient `500`/`502`/`503`/`504` or recognized network errors only after `HEAD` confirms the remote ETag is unchanged (unconfirmed outcomes throw `AmbiguousWriteError`). Honors `Retry-After` as a delay floor up to `maxWaitMs`. Set to `false` or `maxRetries: 0` to disable. |
| `readRetry`               | `{ maxRetries: 4, baseDelayMs: 500, maxDelayMs: 4_000, maxWaitMs: 10_000 }` | Equal-jitter backoff per `HEAD` or `GET` on throttling, `500`/`502`/`503`/`504`, and recognized socket, DNS, or timeout errors. Honors `Retry-After` as a delay floor up to `maxWaitMs`. Set to `false` or `maxRetries: 0` to disable.                                                                                                                                                                    |
| `groupCommit`             | `true`                                                                      | Batch concurrent writes queued behind an in-flight upload into one conditional `PUT`.                                                                                                                                                                                                                                                                                                                     |
| `maxDatabaseBytes`        | `67_108_864`                                                                | Maximum snapshot size in bytes (64 MiB) for downloads and uploads. Set to `Infinity` to disable the limit and size warnings.                                                                                                                                                                                                                                                                              |
| `sizeWarningPercent`      | `80`                                                                        | Percentage of a finite `maxDatabaseBytes` limit that triggers a one-time warning per client (number between `0` and `100` exclusive, or `false` to disable).                                                                                                                                                                                                                                              |
| `logSizeWarnings`         | `true`                                                                      | Log size warnings to the console independently of `onEvent`.                                                                                                                                                                                                                                                                                                                                              |
| `verifyConditionalWrites` | `false`                                                                     | Probe conditional-write support on startup using a temporary sibling object (requires delete permission on that object).                                                                                                                                                                                                                                                                                  |
| `initConnection`          | `undefined`                                                                 | Callback invoked whenever a local SQLite connection is opened (boot, refresh swap, conflict reload, rollback). Use for per-connection pragmas such as `PRAGMA foreign_keys = ON`.                                                                                                                                                                                                                         |
| `onEvent`                 | `undefined`                                                                 | Observer for `commit`, `refresh`, `sizeWarning`, `conflict`, `rateLimit`, and `error` events. Observer errors are ignored.                                                                                                                                                                                                                                                                                |

## `PuddleBucket`

Returned by `createBucket(options)` from a runtime entry point or `createPuddleBucket(options)` from `@puddledb/puddle`.

### Bucket methods

| Method                     | Description                                                                                                                                                                                                                                                                                                                                                     |
| :------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bucket.read(key, fn)`     | Lease the database for `key`, refresh its snapshot according to the configured read policy, and run `fn`.                                                                                                                                                                                                                                                       |
| `bucket.transact(key, fn)` | Lease the database for `key`, run `fn` in an immediate write transaction, and persist via conditional `PUT`.                                                                                                                                                                                                                                                    |
| `bucket.refresh(key)`      | Lease the database for `key` and check for a newer snapshot immediately.                                                                                                                                                                                                                                                                                        |
| `bucket.lease(key, fn)`    | Hold one `PuddleClient` across multiple operations until `fn` settles. Use the client only inside `fn` and let the bucket close it.                                                                                                                                                                                                                             |
| `bucket.client(key)`       | Return a lazy `PuddleClient` handle for Drizzle or direct SQL (`all`, `get`, `run`, `exec`, `read`, `transact`, `refresh`, `stats`, `close`). Each operation acquires its own lease and reopens the database if evicted. `stats()` returns zero counters and `etag: null` when absent or closed. Calling `close()` disables the handle and evicts the database. |
| `bucket.evict(key)`        | Wait for active leases on `key`, then close the cached client. Returns whether a client was evicted. Await outside leased callbacks.                                                                                                                                                                                                                            |
| `bucket.stats()`           | Return `{ size, totalBytes, hits, misses, evictions, activeLeases }`. `size` includes pending opens, and coalesced accesses to a pending open count as hits.                                                                                                                                                                                                    |
| `bucket.close()`           | Drain accepted work, close cached clients, and close the store if the bucket created it. New operations fail with `DatabaseClosedError` once shutdown begins. Await outside leased callbacks.                                                                                                                                                                   |

### Bucket options

| Option                 | Default       | Description                                                                                                                                        |
| :--------------------- | :------------ | :------------------------------------------------------------------------------------------------------------------------------------------------- |
| `store` / `s3` / `gcs` | Required      | Supply one storage source for all databases in the bucket. The caller retains ownership of a supplied `store`.                                     |
| `maxClients`           | `64`          | Client count at which idle LRU eviction starts. Accepts a positive safe integer or `Infinity` to disable the count limit.                          |
| `maxTotalBytes`        | `268_435_456` | Total current snapshot bytes (256 MiB) at which idle LRU eviction starts. Accepts a positive safe integer or `Infinity` to disable the byte limit. |
| `onBucketEvent`        | `undefined`   | Observer for `{ type: "open" \| "hit" \| "evict", key }` and `{ type: "close" }` events.                                                           |

The bucket forwards client options (`disk`, `maxStalenessMs`, `readMode`, `maxRetries`, `retryBaseDelayMs`, `writeRetry`, `readRetry`, `groupCommit`, `maxDatabaseBytes`, `sizeWarningPercent`, `logSizeWarnings`, `initConnection`, `onEvent`) to each opened database.

## Drizzle migrations

Import `migrate` from `@puddledb/puddle/drizzle/migrator`:

```ts
migrate<TSchema>(db: PuddleDatabase<TSchema>, config: PuddleMigrationConfig): Promise<void>
```

| Config shape              | Fields                                              | Behavior                                                                           |
| :------------------------ | :-------------------------------------------------- | :--------------------------------------------------------------------------------- |
| `MigrationConfig`         | `migrationsFolder`, optional `migrationsTable`      | Reads SQL migrations from `migrationsFolder` using Drizzle's `readMigrationFiles`. |
| `BundledMigrationsConfig` | `journal`, `migrations`, optional `migrationsTable` | Runs pre-bundled `drizzle-kit` migrations without runtime filesystem access.       |

`migrate` performs a read-only check on `migrationsTable` (default `"__drizzle_migrations"`) first and returns with zero uploads when no migrations are pending. When migrations are pending, it applies them inside a conflict-safe transaction. Passing a database not created by Puddle throws `ConfigurationError`.

## Events

### `PuddleEvent` (`onEvent`)

| `type`          | Fields                                                      |
| :-------------- | :---------------------------------------------------------- |
| `"commit"`      | `etag`, `byteLength`, `batchSize`, `attempts`, `durationMs` |
| `"refresh"`     | `etag`, `byteLength`, `changed`, `durationMs`               |
| `"sizeWarning"` | `byteLength`, `maxDatabaseBytes`, `percent`                 |
| `"conflict"`    | `attempt`, `etag`                                           |
| `"rateLimit"`   | `attempt`, `delayMs`, `retryAfterMs`                        |
| `"error"`       | `operation` (`"refresh" \| "write" \| "close"`), `error`    |

### `PuddleBucketEvent` (`onBucketEvent`)

| `type`    | Fields   |
| :-------- | :------- |
| `"open"`  | `key`    |
| `"hit"`   | `key`    |
| `"evict"` | `key`    |
| `"close"` | _(none)_ |

## Errors

All errors extend `PuddleError` and carry a stable `.code` string:

| Error                              | `.code`                         | Properties and meaning                                                                                                                                                                                              |
| :--------------------------------- | :------------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ConfigurationError`               | `CONFIGURATION`                 | Invalid options, credentials, or Node.js version for `@puddledb/puddle/node`.                                                                                                                                       |
| `ConditionalWriteUnsupportedError` | `CONDITIONAL_WRITE_UNSUPPORTED` | Store does not enforce conditional writes or omitted required version/ETag metadata.                                                                                                                                |
| `ConflictError`                    | `CONFLICT`                      | Conditional upload retries exhausted. Includes optional `attempts` and `lastEtag`.                                                                                                                                  |
| `RateLimitError`                   | `RATE_LIMIT`                    | Object store throttled the request (`429` or S3 `SlowDown`/`TooManyRequests`) and retries are disabled or exhausted. Includes `attempts` on write failures and optional `retryAfterMs`.                             |
| `TransientStoreError`              | `TRANSIENT_STORE`               | Temporary server (`500`/`502`/`503`/`504`) or network failure on a read or confirmed-uncommitted upload after retries are disabled or exhausted. Includes `attempts` on write failures and optional `retryAfterMs`. |
| `AmbiguousWriteError`              | `AMBIGUOUS_WRITE`               | Upload failed with a transport or server error and remote commit outcome could not be confirmed. Refresh before retrying non-idempotent work.                                                                       |
| `DatabaseTooLargeError`            | `DATABASE_TOO_LARGE`            | Downloaded or serialized database exceeds `maxDatabaseBytes`. Includes `byteLength` and `maxDatabaseBytes`.                                                                                                         |
| `InvalidDatabaseError`             | `INVALID_DATABASE`              | Remote bytes are not a valid SQLite 3 database file.                                                                                                                                                                |
| `DatabaseClosedError`              | `DATABASE_CLOSED`               | Operation attempted after `close()` started.                                                                                                                                                                        |
