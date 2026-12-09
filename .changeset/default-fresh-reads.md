---
"@puddledb/puddle": minor
---

Default to `maxStalenessMs: 0` for fresh reads. Puddle checks snapshot freshness with a HEAD request on each read by default. Set `maxStalenessMs: 15_000` to keep the previous 15-second window between checks.
