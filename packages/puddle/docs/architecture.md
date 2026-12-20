# Architecture and tradeoffs

Puddle coordinates a local SQLite connection with a single `.db` object in S3-compatible storage or Google Cloud Storage. Understanding how snapshots, conditional writes, and read freshness work makes it clear where Puddle fits and when to choose another database.

## How reads and writes work

In the default immediate mode, Puddle coordinates every read and write directly against the bucket:

```text
Boot   ──► GET object ──► open local SQLite DB

Read   ──► within maxStalenessMs?
             ├─ yes ──► query local snapshot (0 network calls)
             └─ no  ──► HEAD ──► unchanged: query local snapshot
                             └── changed:   GET + swap snapshot

Write  ──► run on staging DB ──► serialize ──► conditional PUT
             ├─ 200 OK  ──► swap snapshot + resolve
             └─ 412/409 ──► GET latest + replay transaction
```

Missing objects start as an empty SQLite database and are created in your bucket on the first write. Concurrent reads past `maxStalenessMs` share a single coalesced `HEAD` check, and writes run inside an immediate SQLite transaction using native preconditions (`If-Match` / `If-None-Match` on S3, `ifGenerationMatch` on GCS) so the local snapshot only swaps after the bucket confirms the commit.

## Deferred writes and single-object leases

When you configure `singleWriter()` (or `deferredWrites`), Puddle trades immediate per-write upload durability for sub-millisecond local commits and consolidated flushes, coordinated through custom metadata on the `.db` object itself (`puddle-lease`):

```text
open() ──► foreign live lease?
             ├─ yes ──► provisional (reads check HEAD until foreign lease clears)
             └─ no  ──► dormant
                          │
                          ▼ first write [HEAD + sync conditional PUT with puddle-lease]
                        active (local <1 ms commits, periodic/explicit flush())
                          ├── safety window exceeded ─► poisoned (selfFence)
                          ├── 412/409 on flush PUT   ─► poisoned (remoteConflict)
                          └── close()                ─► closed [final flush + release]
```

Key properties of the deferred lease lifecycle:

- **Single control point:** The lease lives in object metadata (`x-amz-meta-puddle-lease` on S3/R2, custom `metadata` via atomic multipart uploads on GCS), keeping every `.db` object a standard SQLite 3 file with zero extra `.lock` objects or internal SQLite tables. Because S3/R2 `ETag` hashes body bytes only, lease-acquiring no-op writes and clean-`close()` releases increment SQLite's standard header file-change counter so `ETag` advances cleanly.
- **Bucket-authoritative expiry:** Lease expiry is computed exclusively from bucket-authoritative timestamps (`serverDate - lastModified`), never by comparing wall clocks across client hosts. Idle clean clients issue zero background heartbeat `PUT`s.
- **Surge rolling-deploy handoffs:** `open()` loads the snapshot without acquiring a write lease so readiness probes pass immediately. If another writer holds a live lease at boot, the client starts in `"provisional"` state and checks `HEAD` on reads until the old writer releases on `close()` (which clears live lease metadata even when no writes are buffered so the replacement does not wait out `ttlMs`).
- **Fencing without silent split-brain:** Competing writers wait on `HEAD` up to `acquireTimeoutMs` and fail with `LeaseHeldError` rather than buffering uncommitted writes. While active, if the local monotonic clock exceeds `ttlMs * safetyFactor` or a flush `PUT` receives `412`/`409`, the client transitions permanently to `"poisoned"`, fires `leaseLost`, invokes `onConflict(LeaseLostError)`, and never replays deferred flushes.
- **Transient recovery:** Temporary `5xx`, `429`, or transport failures keep buffered writes dirty, reconcile ambiguous outcomes against remote state, and retry with backoff inside the local safety window before self-fencing.

## Read freshness and multi-client behavior

Read consistency is configurable per client or bucket, while immediate-mode writes and reads inside `transact()` always serialize against the latest remote snapshot via conditional `PUT`:

- **Fresh reads (default):** `maxStalenessMs` defaults to `0` with `readMode: "revalidate"`. Each read issues a coalesced `HEAD` check (downloading only if the ETag changed), giving cross-client read-after-write consistency out of the box. Group multiple queries inside `client.read(fn)` to share one check.
- **Cached reads (`cachedReads()`):** `cachedReads()` sets `maxStalenessMs: 15_000` with `readMode: "revalidate"` by default. Reads stay local with zero network calls inside the 15-second window, and the first read after expiry waits for a coalesced `HEAD` (and `GET` if changed). Pass `readMode: "swr"` on long-lived containers to serve the stale snapshot immediately while refreshing in the background.
- **Single-writer local reads (`singleWriter()`):** Sets `maxStalenessMs: Infinity` while guarding boot handoffs with `"provisional"` `HEAD` checks until any prior foreign lease clears. Once active or dormant, reads run purely in-process with zero network calls.
- **Manual refresh:** Call `client.refresh()` (or `bucket.refresh(key)`) to check remote metadata immediately and swap the local snapshot if it changed. In `singleWriter()` mode, active-lease refreshes return the local snapshot without overwriting uncommitted writes.

## Concurrency, group commit, and retries (immediate mode)

In the default immediate mode, writes are serialized by the bucket's compare-and-swap precondition across any number of clients, with no external coordinator to operate.

- **Conflict replay:** If another writer commits to the same database first, the bucket rejects the upload with `412` or `409`. Puddle downloads the latest snapshot, runs `initConnection`, and replays the SQL statement or transaction callback up to `maxRetries` times (default `5`) with jittered exponential backoff (`retryBaseDelayMs`, default `25`). If retries are exhausted, Puddle throws `ConflictError`.
- **Deterministic callbacks:** Because conflicting transactions replay, keep `transact()` and `db.transaction()` callbacks deterministic and free of external side effects.
- **Group commit:** With `groupCommit: true` (default), concurrent writes queued behind an in-flight upload on the same client are batched into one staging commit and one conditional `PUT`.
- **Ambiguous write outcomes:** If an upload fails with a transport or server error and Puddle cannot confirm whether the bucket committed the snapshot, it throws `AmbiguousWriteError`. Refresh and inspect state before retrying non-idempotent work.
- **Transient retries:** Puddle retries throttled uploads, confirmed-uncommitted transient upload failures (coalescing queued `groupCommit` writes during backoff), and transient `HEAD`/`GET` failures by default. See [API reference](./api-reference.md) for `writeRetry` and `readRetry` options.

## Local snapshot storage (`disk` mode)

By default (`disk: false`), Puddle holds active and staging SQLite snapshots in memory. Set `disk: true` to keep active and staging files in a per-client directory under the OS temp directory, or `disk: { dir: "/path/to/temp" }` to pick an existing writable parent directory.

`client.close()` removes the per-client temp directory. The bucket remains the durable store, and each upload and download still buffers the full snapshot.

## Database size limits and warnings

`maxDatabaseBytes` caps snapshot downloads and uploads at 64 MiB (`67_108_864` bytes) by default. Set it to a positive safe integer in bytes to change the limit, or to `Infinity` to disable both the limit and size warnings.

With a finite limit, Puddle emits a `sizeWarning` event once per client when a snapshot first reaches `sizeWarningPercent` (default `80`, valid between `0` and `100` exclusive) during open, refresh, or commit. Set `sizeWarningPercent: false` to disable warnings.

The `sizeWarning` event passes `{ byteLength, maxDatabaseBytes, percent }` to `onEvent`, where `percent` is the actual snapshot size as a percentage of the limit. Puddle also logs a console warning by default; set `logSizeWarnings: false` to suppress console logging while keeping the `onEvent` callback.

## Limitations

In the default immediate mode, Puddle waits for the bucket to acknowledge a full-file upload on every committed write and downloads the full file on cold open or remote change. Writes carry object-storage round-trip latency that grows with file size and network distance, while keeping the runtime tiny and letting standard object storage handle durability, forking, and backups.

With `singleWriter()`, sequential mutations commit locally and batch into periodic or explicit flushes. An ungraceful crash (`SIGKILL`, OOM, or container eviction) can lose writes buffered since the last completed `flush()`, even with `disk: true` on ephemeral storage. Use `await client.flush()` as an explicit durability barrier when needed, and call `await client.close()` on `SIGTERM` or `SIGINT`.

Puddle works best for small individual databases with low multi-writer contention (Puddle's own `maxDatabaseBytes` limit defaults to 64 MiB and is configurable). If your total dataset grows large, shard across multiple databases so each file stays small while total bucket storage remains unbounded.

Because every database is a plain SQLite file (and works with Drizzle), outgrowing Puddle on a hot database is a clean handover rather than a rewrite:

| Workload shape                                                 | Why Puddle hits a ceiling                                                                                                                                                                            | What to swap to instead                                                                                                                                                                                                   |
| :------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Large or write-heavy single SQLite database (self-hosted)**  | Full-file uploads and downloads add latency, bandwidth cost, and memory pressure on every commit and cold boot.                                                                                      | If you can run a sidecar process on a persistent disk, export the `.db` file and swap to [Litestream](https://litestream.io/) instead (same SQLite schema and bucket).                                                    |
| **High write volume or frequent concurrent writes (hosted)**   | Conditional `PUT` serialization, conflict replays, and provider per-object write rate limits (such as `429` throttling on GCS and R2) throttle throughput, raise request costs, and can fail writes. | Swap to [Turso](https://turso.tech/), [Cloudflare D1](https://developers.cloudflare.com/d1/), [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/), or a managed relational database instead. |
| **High-throughput stateful actors or real-time collaboration** | Round-trip object storage uploads on every commit cannot match in-memory actor coordination.                                                                                                         | Swap to [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/) or a dedicated stateful server instead.                                                                                          |

### Cost profile

Puddle runs at your bucket's raw storage and request rates, which makes the cost tradeoff straightforward:

- **Idle storage and warm reads:** Idle databases cost only raw object storage, and local reads carry zero per-row billing or proprietary query limits.
- **Write volume and egress:** In immediate mode, every committed write (or group-commit batch) is one conditional `PUT` (Class A request) uploading the full file. In `singleWriter()` mode, sequential writes consolidate into at most one `PUT` per `flushIntervalMs` (or explicit `flush()`), lowering Class A request volume and reducing `429` throttling risk on GCS and R2. Colocate compute and bucket in the same region (or use R2) to avoid egress charges.
