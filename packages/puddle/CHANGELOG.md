# @puddledb/puddle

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
