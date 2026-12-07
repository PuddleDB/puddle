---
"@puddledb/puddle": minor
---

Allow `maxDatabaseBytes: Infinity` to disable the snapshot size limit. With a finite limit, emit a `sizeWarning` event and log a warning once per client when a snapshot reaches 80% of the limit by default. Use `sizeWarningPercent` to change or disable the threshold and `logSizeWarnings` to control console logging.
