---
"@puddledb/puddle": minor
---

Added optional ephemeral local-disk backing (`disk?: boolean | { dir?: string }`) for SQLite snapshots on `nodeSqliteEngine` and `bunSqliteEngine`, with WAL checkpointing to `DELETE` journal mode before upload and automatic per-client temp directory cleanup.
