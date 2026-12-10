# Architecture and tradeoffs

Puddle coordinates a local SQLite connection with a single `.db` object in S3-compatible storage or Google Cloud Storage. Understanding how snapshots, conditional writes, and read freshness work makes it clear where Puddle fits and when to choose another database.

## How reads and writes work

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

## Concurrency, group commit, and retries

Writes are serialized by the bucket's compare-and-swap precondition across any number of clients, with no external coordinator to operate.

- **Conflict replay:** If another writer commits to the same database first, the bucket rejects the upload with `412` or `409`. Puddle downloads the latest snapshot, runs `initConnection`, and replays the SQL statement or transaction callback up to `maxRetries` times (default `5`) with jittered exponential backoff (`retryBaseDelayMs`, default `25`). If retries are exhausted, Puddle throws `ConflictError`.
- **Deterministic callbacks:** Because conflicting transactions replay, keep `transact()` and `db.transaction()` callbacks deterministic and free of external side effects.
- **Group commit:** With `groupCommit: true` (default), concurrent writes queued behind an in-flight upload on the same client are batched into one staging commit and one conditional `PUT`.
- **Ambiguous write outcomes:** If an upload fails with a transport or server error and Puddle cannot confirm whether the bucket committed the snapshot, it throws `AmbiguousWriteError`. Refresh and inspect state before retrying non-idempotent work.
- **Transient retries:** Puddle retries throttled uploads, confirmed-uncommitted transient upload failures (coalescing queued `groupCommit` writes during backoff), and transient `HEAD`/`GET` failures by default. See [API reference](./api-reference.md) for `writeRetry` and `readRetry` options.

## Read freshness and multi-client behavior

Read consistency is configurable per client or bucket, while writes and reads inside `transact()` always serialize against the latest remote snapshot via conditional `PUT`:

- **Fresh reads (default):** `maxStalenessMs` defaults to `0` with `readMode: "revalidate"`. Each read issues a coalesced `HEAD` check (downloading only if the ETag changed), giving cross-client read-after-write consistency out of the box. Group multiple queries inside `client.read(fn)` to share one check.
- **Multiple clients with bounded staleness:** Set `maxStalenessMs` to a positive window (for example `15_000` ms) with `readMode: "revalidate"`. Reads stay local with zero network calls inside the window, and the first read after expiry waits for a coalesced `HEAD` (and `GET` if changed).
- **Multiple clients with stale-while-revalidate:** Combine a positive `maxStalenessMs` with `readMode: "swr"` to serve the local snapshot immediately when stale while refreshing in the background.
- **Single exclusive owner:** Set `maxStalenessMs: Infinity` when only one client writes to the database at a time. Reads stay local with zero network calls and full consistency.
- **Manual refresh:** Call `client.refresh()` (or `bucket.refresh(key)`) to check remote metadata immediately and swap the local snapshot if it changed.

## Local snapshot storage (`disk` mode)

By default (`disk: false`), Puddle holds active and staging SQLite snapshots in memory. Set `disk: true` to keep active and staging files in a per-client directory under the OS temp directory, or `disk: { dir: "/path/to/temp" }` to pick an existing writable parent directory.

`client.close()` removes the per-client temp directory. The bucket remains the durable store, and each upload and download still buffers the full snapshot.

## Database size limits and warnings

`maxDatabaseBytes` caps snapshot downloads and uploads at 64 MiB (`67_108_864` bytes) by default. Set it to a positive safe integer in bytes to change the limit, or to `Infinity` to disable both the limit and size warnings.

With a finite limit, Puddle emits a `sizeWarning` event once per client when a snapshot first reaches `sizeWarningPercent` (default `80`, valid between `0` and `100` exclusive) during open, refresh, or commit. Set `sizeWarningPercent: false` to disable warnings.

The `sizeWarning` event passes `{ byteLength, maxDatabaseBytes, percent }` to `onEvent`, where `percent` is the actual snapshot size as a percentage of the limit. Puddle also logs a console warning by default; set `logSizeWarnings: false` to suppress console logging while keeping the `onEvent` callback.

## Limitations

Puddle waits for the bucket to acknowledge a full-file upload on every committed write and downloads the full file on cold open or remote change. Writes carry object-storage round-trip latency that grows with file size and network distance, while keeping the runtime tiny and letting standard object storage handle durability, forking, and backups.

Puddle works best for small individual databases with low write contention (Puddle's own `maxDatabaseBytes` limit defaults to 64 MiB and is configurable). If your total dataset grows large, shard across multiple databases so each file stays small while total bucket storage remains unbounded.

Because every database is a plain SQLite file (and works with Drizzle), outgrowing Puddle on a hot database is a clean handover rather than a rewrite:

| Workload shape                                                 | Why Puddle hits a ceiling                                                                                                                                                                            | What to swap to instead                                                                                                                                                                                                   |
| :------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Large or write-heavy single SQLite database (self-hosted)**  | Full-file uploads and downloads add latency, bandwidth cost, and memory pressure on every commit and cold boot.                                                                                      | If you can run a sidecar process on a persistent disk, export the `.db` file and swap to [Litestream](https://litestream.io/) instead (same SQLite schema and bucket).                                                    |
| **High write volume or frequent concurrent writes (hosted)**   | Conditional `PUT` serialization, conflict replays, and provider per-object write rate limits (such as `429` throttling on GCS and R2) throttle throughput, raise request costs, and can fail writes. | Swap to [Turso](https://turso.tech/), [Cloudflare D1](https://developers.cloudflare.com/d1/), [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/), or a managed relational database instead. |
| **High-throughput stateful actors or real-time collaboration** | Round-trip object storage uploads on every commit cannot match in-memory actor coordination.                                                                                                         | Swap to [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/) or a dedicated stateful server instead.                                                                                          |

### Cost profile

Puddle runs at your bucket's raw storage and request rates, which makes the cost tradeoff straightforward:

- **Idle storage and warm reads:** Idle databases cost only raw object storage, and local reads carry zero per-row billing or proprietary query limits.
- **Write volume and egress:** Every committed write is one conditional `PUT` (Class A request) uploading the full file, so high write volume can be cheaper per write on a dedicated serverless SQLite host or a persistent disk. Batch related mutations inside `transact()`, and colocate compute and bucket in the same region (or use R2) to avoid egress charges.
