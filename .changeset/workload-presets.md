---
"@puddledb/puddle": minor
---

Added `singleWriter()`, `cachedReads()`, and `readOnly()` workload preset builders across `@puddledb/puddle`, `@puddledb/puddle/node`, `@puddledb/puddle/bun`, and `@puddledb/puddle/better-sqlite3`, along with preset selection, rolling-deploy (`SIGTERM` and `/readyz`), and lease documentation. Each helper returns an inspectable options slice that spreads into `open()`, `openPuddle()`, `drizzle()`, `createBucket()`, and `createPuddleBucket()`, preserving nested lease defaults on partial `singleWriter()` overrides.
