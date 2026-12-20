---
"@puddledb/puddle": minor
---

Added opt-in `deferredWrites` with single-object metadata leases (`puddle-lease`), `readOnly: true` clients, explicit `client.flush()`, and `stats().leaseState` (`"none" | "provisional" | "dormant" | "active" | "poisoned" | "closed"`). In `deferredWrites` mode, writes commit locally after acquiring the object-metadata lease and consolidate into periodic or explicit conditional `PUT`s, `close()` flushes buffered writes and clears live lease metadata, and fencing failures throw `LeaseHeldError` or poison the client with `LeaseLostError`.
