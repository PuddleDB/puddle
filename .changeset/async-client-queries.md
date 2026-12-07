---
"@puddledb/puddle": minor
---

Added async `all`, `get`, `run`, and `exec` methods to `PuddleClient`. Renamed `client.write(fn)` to `client.transact(fn)` for atomic batches with conflict replay.
