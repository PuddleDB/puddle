---
"@puddledb/puddle": minor
---

Added `createBucket` and `createPuddleBucket` to manage multiple SQLite databases by object key. Use `bucket.transact(key, fn)` for a keyed transaction. Call `all`, `get`, `run`, or `exec` on the lazy handle from `bucket.client(key)`, or pass the handle to Drizzle. Use `bucket.lease(key, fn)` to keep a client open across multiple operations. Set `maxClients` or `maxTotalBytes` to `Infinity` to keep locally cached databases open without automatic eviction.
