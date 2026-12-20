# Storage providers

Puddle persists each database as a standard SQLite 3 file in an object storage bucket and coordinates concurrent commits with native conditional writes.

## S3-compatible stores (`s3`)

Pass `s3` to connect to AWS S3, Cloudflare R2, or any S3-compatible store that enforces conditional `PutObject` preconditions (`If-Match` and `If-None-Match`).

```ts
import { open } from "@puddledb/puddle/node";

const client = await open({
  s3: {
    bucket: "my-app-db",
    region: "us-east-1",
    prefix: "prod",
  },
  key: "app.db",
});
```

### Cloudflare R2 and custom endpoints

For Cloudflare R2, use `region: "auto"` with your account endpoint. For local S3 emulators or endpoints that require path-style URLs, also set `forcePathStyle: true`:

```ts
const client = await open({
  s3: {
    bucket: "my-r2-bucket",
    region: "auto",
    endpoint: `https://${process.env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
    accessKeyId: process.env.R2_ACCESS_KEY_ID,
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY,
  },
  key: "app.db",
});
```

Cloudflare R2 enforces per-object write rate limits (`HTTP 429`) that you can hit under frequent writes to the same object, so batch mutations inside `transact()` and shard across separate databases for active workloads.

### Passing your own AWS SDK client

If you pass a pre-configured `@aws-sdk/client-s3` instance via `s3.client`, configure it with `maxAttempts: 1`. SDK-level retries on a `PutObject` whose response was lost can hide write outcomes from Puddle's conflict and reconciliation logic.

### Verifying conditional-write support

Some S3-compatible stores and emulators silently ignore `If-Match` or `If-None-Match`. Set `verifyConditionalWrites: true` on `open()` (or call `verifyStoreConditionalWrites(store, key)` directly) to probe conditional-write enforcement at startup using a temporary sibling object. The probe requires delete permission on that object.

## Google Cloud Storage (`gcs`)

Pass `gcs` instead of `s3` to use Puddle's native GCS JSON API client with `ifGenerationMatch` preconditions. Do not point the `s3` adapter at GCS's S3-interop endpoint; use the native `gcs` adapter instead.

```ts
import { open } from "@puddledb/puddle/node";

const client = await open({
  gcs: { bucket: "my-app-db" },
  key: "app.db",
});
```

Google Cloud Storage enforces per-object write rate limits (`HTTP 429`) that you can hit under frequent writes to the same object, so batch mutations inside `transact()` and shard across separate databases for active workloads.

### GCS credential resolution

At the default GCS endpoint (`https://storage.googleapis.com`), Puddle resolves credentials in this order:

1. `accessToken` (static bearer token).
2. `getAccessToken` (callback invoked per request).
3. `serviceAccount` (service account object or JSON string).
4. `credentialsFile` (path to a service account JSON file) or the `GOOGLE_APPLICATION_CREDENTIALS` environment variable.
5. The Google Cloud metadata server (`metadataUrl`, defaulting to the standard GCE/Cloud Run/GKE metadata endpoint). On Cloud Run, GKE, or GCE, credentials resolve automatically without extra configuration.

## Custom object stores (`store`)

Supply `store` with any implementation of the `ObjectStore` interface (`head`, `get`, `put`, and optional `delete` and `close`) for custom storage backends or in-memory testing. Return `null` for missing objects on `head` and `get`; throw `ConflictError` on conditional `PUT` mismatches, `RateLimitError` on throttling, and `TransientStoreError` on temporary server or network failures to opt into Puddle's retry and replay policies. You can also wrap `createS3ObjectStore` or `createGcsObjectStore` to map additional provider-specific errors into these classes; do not retry `put` directly inside a wrapper, because Puddle must reconcile ambiguous outcomes first. When you pass `store`, you retain ownership of it and Puddle does not close it when `client.close()` or `bucket.close()` runs.

## Single-object metadata leases (`singleWriter()`)

When using `singleWriter()`, Puddle coordinates single-writer ownership directly on the `.db` object with zero extra lock files or internal SQLite tables:

- **S3 and Cloudflare R2:** Stores the lease in `x-amz-meta-puddle-lease` custom object metadata on each conditional `PUT`.
- **Google Cloud Storage:** Uses atomic `uploadType=multipart` conditional uploads (`ifGenerationMatch`) so snapshot bytes and `metadata` commit in one request.
- **Custom stores:** Return `serverDate`, `lastModified`, and `metadata` from `head` and `get` and persist `metadata` on conditional `put` to support leases, or pass `singleWriter({ lease: false })` if your own infrastructure enforces exclusive ownership.

## Bucket-native operations

Because every committed snapshot is a plain SQLite 3 file in your bucket, standard bucket features work directly on your databases:

- **Forking and backups:** Copy an object to fork, clone, or back up a database without running custom backup tooling.
- **Inspection and deletion:** Download any snapshot and open it directly in the `sqlite3` CLI, or delete a database with a single object delete.
