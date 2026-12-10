---
"@puddledb/puddle": minor
---

Added automatic jittered retries for object-store uploads (`writeRetry`) and `HEAD`/`GET` reads (`readRetry`), sharing `RetryOptions`, `RateLimitError`, and `TransientStoreError`, along with `stats().rateLimits` and `"rateLimit"` events. Throttled uploads retry directly while coalescing queued `groupCommit` writes during backoff, transient `5xx` and network upload failures retry only after `HEAD` confirms the remote ETag is unchanged, and transient read failures retry across boot, refresh, conflict replay, and write reconciliation.
