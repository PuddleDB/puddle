# @puddledb/puddle

## 0.4.0

### Minor Changes

- b7a1915: Added opt-in `deferredWrites` with single-object metadata leases (`puddle-lease`), `readOnly: true` clients, explicit `client.flush()`, and `stats().leaseState` (`"none" | "provisional" | "dormant" | "active" | "poisoned" | "closed"`). In `deferredWrites` mode, writes commit locally after acquiring the object-metadata lease and consolidate into periodic or explicit conditional `PUT`s, `close()` flushes buffered writes and clears live lease metadata, and fencing failures throw `LeaseHeldError` or poison the client with `LeaseLostError`.
- 4f830ee: Added `singleWriter()`, `cachedReads()`, and `readOnly()` workload preset builders across `@puddledb/puddle`, `@puddledb/puddle/node`, `@puddledb/puddle/bun`, and `@puddledb/puddle/better-sqlite3`, along with preset selection, rolling-deploy (`SIGTERM` and `/readyz`), and lease documentation. Each helper returns an inspectable options slice that spreads into `open()`, `openPuddle()`, `drizzle()`, `createBucket()`, and `createPuddleBucket()`, preserving nested lease defaults on partial `singleWriter()` overrides.

## 0.3.0

### Minor Changes

- 4ad9e57: Default to `maxStalenessMs: 0` for fresh reads. Puddle checks snapshot freshness with a HEAD request on each read by default. Set `maxStalenessMs: 15_000` to keep the previous 15-second window between checks.
- 09a4e14: Add the `@puddledb/puddle/drizzle/migrator` entry point for applying Drizzle migrations from a folder or a bundled journal. Databases with no pending migrations skip snapshot writes.
- 770a860: Added automatic jittered retries for object-store uploads (`writeRetry`) and `HEAD`/`GET` reads (`readRetry`), sharing `RetryOptions`, `RateLimitError`, and `TransientStoreError`, along with `stats().rateLimits` and `"rateLimit"` events. Throttled uploads retry directly while coalescing queued `groupCommit` writes during backoff, transient `5xx` and network upload failures retry only after `HEAD` confirms the remote ETag is unchanged, and transient read failures retry across boot, refresh, conflict replay, and write reconciliation.

## 0.2.0

### Minor Changes

- 7a87882: Added async `all`, `get`, `run`, and `exec` methods to `PuddleClient`. Renamed `client.write(fn)` to `client.transact(fn)` for atomic batches with conflict replay.
- 5b1f948: Added the optional `@puddledb/puddle/better-sqlite3` entry point (`createBetterSqlite3Engine`, `betterSqlite3Engine`, `open`, `createBucket`, `drizzle`) and lowered the package baseline to Node.js 20+ / ES2022.
- 3810340: Added `createBucket` and `createPuddleBucket` to manage multiple SQLite databases by object key. Use `bucket.transact(key, fn)` for a keyed transaction. Call `all`, `get`, `run`, or `exec` on the lazy handle from `bucket.client(key)`, or pass the handle to Drizzle. Use `bucket.lease(key, fn)` to keep a client open across multiple operations. Set `maxClients` or `maxTotalBytes` to `Infinity` to keep locally cached databases open without automatic eviction.
- ad80df3: Added optional ephemeral local-disk backing (`disk?: boolean | { dir?: string }`) for SQLite snapshots on `nodeSqliteEngine` and `bunSqliteEngine`, with WAL checkpointing to `DELETE` journal mode before upload and automatic per-client temp directory cleanup.
- cc333fe: Allow `maxDatabaseBytes: Infinity` to disable the snapshot size limit. With a finite limit, emit a `sizeWarning` event and log a warning once per client when a snapshot reaches 80% of the limit by default. Use `sizeWarningPercent` to change or disable the threshold and `logSizeWarnings` to control console logging.

## 0.1.0

### Minor Changes

- Initial release of `@puddledb/puddle`, a SQLite persistence layer backed by standard cloud object storage buckets (S3-compatible stores and native Google Cloud Storage) with Node.js (`node:sqlite`), Bun (`bun:sqlite`), and Drizzle ORM entry points.
