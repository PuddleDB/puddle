# Architecture and tradeoffs

Puddle coordinates a local SQLite connection with a single `.db` object in S3-compatible storage or Google Cloud Storage. Understanding how snapshots, conditional writes, and read freshness work makes it clear where Puddle fits and when to choose another database.

## How reads and writes work

```text
Boot   ──► GET key ──► open local SQLite DB

Read   ──► within maxStalenessMs?
             ├─ yes ──► query local snapshot (0 network calls)
             └─ no  ──► HEAD ──► unchanged: query local snapshot
                             └── changed:   GET + swap snapshot

Write  ──► run on staging DB ──► serialize ──► conditional PUT
             ├─ 200 OK  ──► swap snapshot + resolve
             └─ 412/409 ──► GET latest + replay transaction
```

Missing keys start as an empty SQLite database and are created in your bucket on the first write. Concurrent reads past `maxStalenessMs` share a single coalesced `HEAD` check, and writes run inside an immediate SQLite transaction using native preconditions (`If-Match` / `If-None-Match` on S3, `ifGenerationMatch` on GCS) so the local snapshot only swaps after the bucket confirms the commit.

## Concurrency, group commit, and retries

Writes are serialized by the bucket's compare-and-swap precondition across any number of clients, with no external coordinator to operate.

- **Conflict replay:** If another writer commits to the same key first, the bucket rejects the upload with `412` or `409`. Puddle downloads the latest snapshot, runs `initConnection`, and replays the SQL statement or transaction callback up to `maxRetries` times (default `5`) with jittered exponential backoff (`retryBaseDelayMs`, default `25`). If retries are exhausted, Puddle throws `ConflictError`.
- **Deterministic callbacks:** Because conflicting transactions replay, keep `transact()` and `db.transaction()` callbacks deterministic and free of external side effects.
- **Group commit:** With `groupCommit: true` (default), concurrent writes queued behind an in-flight upload on the same client are batched into one staging commit and one conditional `PUT`.
- **Ambiguous write outcomes:** If an upload fails with a transport or server error and Puddle cannot confirm whether the bucket committed the snapshot, it throws `AmbiguousWriteError`. Refresh and inspect state before retrying non-idempotent work.

## Read freshness and multi-client behavior

Read consistency is configurable per client or bucket, while writes and reads inside `transact()` always serialize against the latest remote snapshot via conditional `PUT`:

- **Fresh reads (default):** `maxStalenessMs` defaults to `0` with `readMode: "revalidate"`. Each read issues a coalesced `HEAD` check (downloading only if the ETag changed), giving cross-client read-after-write consistency out of the box. Group multiple queries inside `client.read(fn)` to share one check.
- **Multiple clients with bounded staleness:** Set `maxStalenessMs` to a positive window (for example `15_000` ms) with `readMode: "revalidate"`. Reads stay local with zero network calls inside the window, and the first read after expiry waits for a coalesced `HEAD` (and `GET` if changed).
- **Multiple clients with stale-while-revalidate:** Combine a positive `maxStalenessMs` with `readMode: "swr"` to serve the local snapshot immediately when stale while refreshing in the background.
- **Single exclusive owner:** Set `maxStalenessMs: Infinity` when only one client writes to the key at a time. Reads stay local with zero network calls and full consistency.
- **Manual refresh:** Call `client.refresh()` (or `bucket.refresh(key)`) to check remote metadata immediately and swap the local snapshot if it changed.

## Local snapshot storage (`disk` mode)

By default (`disk: false`), Puddle holds active and staging SQLite snapshots in memory. Set `disk: true` to keep active and staging files in a per-client directory under the OS temp directory, or `disk: { dir: "/path/to/temp" }` to pick an existing writable parent directory.

`client.close()` removes the per-client temp directory. The bucket remains the durable store, and each upload and download still buffers the full snapshot.

## Database size limits and warnings

`maxDatabaseBytes` caps snapshot downloads and uploads at 64 MiB (`67_108_864` bytes) by default. Set it to a positive safe integer in bytes to change the limit, or to `Infinity` to disable both the limit and size warnings.

With a finite limit, Puddle emits a `sizeWarning` event once per client when a snapshot first reaches `sizeWarningPercent` (default `80`, valid between `0` and `100` exclusive) during open, refresh, or commit. Set `sizeWarningPercent: false` to disable warnings.

The `sizeWarning` event passes `{ byteLength, maxDatabaseBytes, percent }` to `onEvent`, where `percent` is the actual snapshot size as a percentage of the limit. Puddle also logs a console warning by default; set `logSizeWarnings: false` to suppress console logging while keeping the `onEvent` callback.

## Limitations

Puddle uploads the entire SQLite file on every committed write and downloads the entire file on cold open or remote change. That design keeps the runtime tiny and lets standard object storage handle durability, forking, and versioning, but it creates clear physical boundaries.

Puddle works best for small individual database files with low write contention per key (Puddle's own `maxDatabaseBytes` limit defaults to 64 MiB and is configurable). If your total dataset grows large, shard across multiple databases (one per key) so each file stays small while total bucket storage remains unbounded.

When a workload grows beyond those bounds, consider another tool better suited to that shape:

| Workload shape                                                 | Why Puddle is a poor fit                                                                                                            | Alternatives to consider                                                                                                                                                             |
| :------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Large single-file SQLite databases**                         | Full-file uploads and downloads add latency, bandwidth cost, and memory pressure on every commit and cold boot.                     | Consider [Litestream](https://litestream.io/) for streaming WAL replication on a persistent disk, or a managed relational database (PostgreSQL, MySQL).                              |
| **Frequent concurrent writes on one key**                      | Conditional `PUT` serialization and conflict replays throttle throughput and eventually throw `ConflictError` under hot contention. | Consider a managed relational database, [Cloudflare D1](https://developers.cloudflare.com/d1/), or [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/). |
| **High-throughput stateful actors or real-time collaboration** | Round-trip object storage uploads on every commit cannot match in-memory actor coordination.                                        | Consider [Cloudflare Durable Objects](https://developers.cloudflare.com/durable-objects/) or a dedicated stateful server.                                                            |
| **Large analytical queries over object storage**               | Puddle is transactional row-oriented SQLite over whole files, not columnar scan execution over Parquet or Iceberg.                  | Consider [DuckDB](https://duckdb.org/).                                                                                                                                              |

### Backups and recovery

Enable Object Versioning on your bucket with a lifecycle rule to expire older versions according to your retention policy. Every committed transaction is a complete, standard SQLite file that you can download, inspect with `sqlite3`, or restore to an earlier version directly in your bucket.
