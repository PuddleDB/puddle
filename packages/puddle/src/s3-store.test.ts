import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { afterEach, expect, it } from "vitest";
import {
  ConditionalWriteUnsupportedError,
  ConflictError,
  DatabaseTooLargeError,
  RateLimitError,
  TransientStoreError,
  createS3ObjectStore,
  verifyStoreConditionalWrites,
} from "./index.js";
import { open as openNode } from "./node.js";
import { create, expectRows, insert } from "./test-fixtures.js";

const cleanup: Array<() => unknown> = [];
afterEach(async () => {
  for (const close of cleanup.reverse()) await close();
  cleanup.length = 0;
});

async function serve(bodyEtags = false) {
  const requests: Array<{
    method?: string;
    path?: string;
    ifMatch?: string;
    ifNoneMatch?: string;
  }> = [];
  const objects = new Map<string, { body: Buffer; etag: string; lease?: string }>();
  const lastModified = new Date("2026-01-01T00:00:00Z");
  let version = 0;
  let conflictStatus = 412;
  let omitEtag = false;
  let nextPutResponse:
    | { status: number; headers?: Record<string, string>; body?: string }
    | undefined;
  let failReads = false;
  const server = createServer(async (req, res) => {
    const path = req.url!.split("?")[0];
    const ifMatch = req.headers["if-match"];
    const ifNoneMatch = req.headers["if-none-match"];
    requests.push({ method: req.method, path, ifMatch, ifNoneMatch });
    const current = objects.get(path);
    if (req.method === "PUT") {
      const buffers: Buffer[] = [];
      for await (const chunk of req) buffers.push(chunk);
      if (nextPutResponse) {
        const response = nextPutResponse;
        nextPutResponse = undefined;
        res.writeHead(response.status, response.headers).end(response.body);
        return;
      }
      if ((ifMatch && current?.etag !== ifMatch) || (ifNoneMatch === "*" && current)) {
        const code = conflictStatus === 412 ? "PreconditionFailed" : "ConditionalRequestConflict";
        res
          .writeHead(conflictStatus, { "content-type": "application/xml" })
          .end(`<Error><Code>${code}</Code></Error>`);
        return;
      }
      const body = Buffer.concat(buffers);
      const etag = `"${bodyEtags ? createHash("md5").update(body).digest("hex") : ++version}"`;
      const lease = req.headers["x-amz-meta-puddle-lease"] as string | undefined;
      objects.set(path, { etag, body, lease });
      res.writeHead(200, omitEtag ? {} : { etag }).end();
    } else if (req.method === "DELETE") {
      objects.delete(path);
      res.writeHead(204).end();
    } else if (failReads) {
      failReads = false;
      res.writeHead(503, { "retry-after": "1" }).end();
    } else if (current) {
      res
        .writeHead(200, {
          ...(omitEtag ? {} : { etag: current.etag }),
          "content-length": current.body.length,
          "last-modified": lastModified.toUTCString(),
          date: lastModified.toUTCString(),
          ...(current.lease && { "x-amz-meta-puddle-lease": current.lease }),
        })
        .end(req.method === "HEAD" ? undefined : current.body);
    } else {
      res
        .writeHead(404, { "content-type": "application/xml" })
        .end("<Error><Code>NoSuchKey</Code></Error>");
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  cleanup.push(
    () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      ),
  );
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing HTTP server address");
  const s3 = {
    bucket: "test",
    prefix: "snapshots/",
    region: "us-east-1",
    endpoint: `http://127.0.0.1:${address.port}`,
    forcePathStyle: true,
    accessKeyId: "local-test",
    secretAccessKey: "local-test",
  };
  return {
    s3,
    requests,
    failNextRead: () => {
      failReads = true;
    },
    objects,
    lastModified,
    setConflictStatus: (status: number) => {
      conflictStatus = status;
    },
    omitEtag: () => {
      omitEtag = true;
    },
    failNextPut: (response: {
      status: number;
      headers?: Record<string, string>;
      body?: string;
    }) => {
      nextPutResponse = response;
    },
  };
}

it("sends actual S3 conditional headers, maps 404/412/409, and deletes probes", async () => {
  const http = await serve();
  const store = createS3ObjectStore(http.s3);
  cleanup.push(() => store.close?.());
  expect(await store.head("probe")).toBeNull();
  expect(await store.get("probe")).toBeNull();
  await verifyStoreConditionalWrites(store, "probe");
  expect(http.objects.size).toBe(0);
  const a = await openNode({ s3: http.s3, key: "db" });
  cleanup.push(a.close);
  await create(a);
  const b = await openNode({ s3: http.s3, key: "db", sleep: async () => {} });
  cleanup.push(b.close);
  await insert(a, "first");
  http.setConflictStatus(409);
  await expect(store.put("db", Uint8Array.of(1), { ifMatch: '"wrong"' })).rejects.toBeInstanceOf(
    ConflictError,
  );
  await insert(b, "second");
  await a.refresh();
  await expectRows(a, ["first", "second"]);
  expect(http.requests).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ method: "PUT", path: "/test/snapshots/db", ifNoneMatch: "*" }),
      expect.objectContaining({ method: "PUT", path: "/test/snapshots/db", ifMatch: '"2"' }),
      expect.objectContaining({ method: "HEAD", path: "/test/snapshots/db" }),
      expect.objectContaining({ method: "GET", path: "/test/snapshots/db" }),
      expect.objectContaining({ method: "DELETE", path: "/test/snapshots/probe" }),
    ]),
  );
});

it("requires ETags from PUT, GET and HEAD", async () => {
  const http = await serve();
  const store = createS3ObjectStore(http.s3);
  cleanup.push(() => store.close?.());
  http.omitEtag();
  await expect(store.put("db", Uint8Array.of(1), { ifNoneMatch: "*" })).rejects.toBeInstanceOf(
    ConditionalWriteUnsupportedError,
  );
  await expect(store.get("db")).rejects.toBeInstanceOf(ConditionalWriteUnsupportedError);
  await expect(store.head("db")).rejects.toBeInstanceOf(ConditionalWriteUnsupportedError);
});

it("rejects GCS S3-interoperability endpoints unless the override is explicit", async () => {
  const config = { bucket: "test", endpoint: "https://bucket.storage.googleapis.com" };
  expect(() => createS3ObjectStore(config)).toThrow(ConditionalWriteUnsupportedError);
  await createS3ObjectStore({ ...config, allowUnsupportedEndpoints: true }).close?.();
});

it("rejects oversized GET responses via maxBytes before buffering", async () => {
  const http = await serve();
  const store = createS3ObjectStore(http.s3);
  cleanup.push(() => store.close?.());
  await store.put("big", new Uint8Array(1024), { ifNoneMatch: "*" });
  await expect(store.get("big", { maxBytes: 128 })).rejects.toBeInstanceOf(DatabaseTooLargeError);
});

it("maps 429 and 503 SlowDown PUT responses to RateLimitError with Retry-After and retries through open", async () => {
  const http = await serve();
  const store = createS3ObjectStore(http.s3);
  cleanup.push(() => store.close?.());

  http.failNextPut({ status: 429, headers: { "retry-after": "2" } });
  const err429 = await store
    .put("db", Uint8Array.of(1), { ifNoneMatch: "*" })
    .catch((error: unknown) => error);
  expect(err429).toBeInstanceOf(RateLimitError);
  expect(err429).toMatchObject({ code: "RATE_LIMIT", retryAfterMs: 2_000 });

  http.failNextPut({
    status: 503,
    headers: { "content-type": "application/xml", "retry-after": "1.5" },
    body: "<Error><Code>SlowDown</Code></Error>",
  });
  const errSlowDown = await store
    .put("db", Uint8Array.of(1), { ifNoneMatch: "*" })
    .catch((error: unknown) => error);
  expect(errSlowDown).toBeInstanceOf(RateLimitError);
  expect(errSlowDown).toMatchObject({ code: "RATE_LIMIT", retryAfterMs: 1_500 });

  http.failNextPut({
    status: 503,
    headers: { "content-type": "application/xml", "retry-after": "1" },
    body: "<Error><Code>ServiceUnavailable</Code></Error>",
  });
  const err503 = await store
    .put("db", Uint8Array.of(1), { ifNoneMatch: "*" })
    .catch((error: unknown) => error);
  expect(err503).toBeInstanceOf(TransientStoreError);
  expect(err503).not.toBeInstanceOf(RateLimitError);
  expect(err503).toMatchObject({ code: "TRANSIENT_STORE", retryAfterMs: 1_000 });

  const sleeps: number[] = [];
  const client = await openNode({
    s3: http.s3,
    key: "retried",
    random: () => 0.5,
    sleep: async (ms) => {
      sleeps.push(ms);
    },
  });
  cleanup.push(client.close);
  http.failNextPut({ status: 429, headers: { "retry-after": "1" } });
  await create(client);
  http.failNextPut({
    status: 503,
    headers: { "content-type": "application/xml", "retry-after": "1" },
    body: "<Error><Code>ServiceUnavailable</Code></Error>",
  });
  await insert(client, "after-503");
  expect(sleeps).toEqual([1_000, 1_000]);
  expect(client.stats()).toMatchObject({ puts: 4, heads: 1, rateLimits: 1 });
  await expectRows(client, ["after-503"]);
});

it("retries a bare S3 503 on HEAD and GET through the client and honors Retry-After", async () => {
  const { s3, requests, failNextRead } = await serve();
  const delays: number[] = [];
  failNextRead();
  const client = await openNode({
    s3,
    key: "db",
    sleep: async (ms) => {
      delays.push(ms);
    },
  });
  cleanup.push(() => client.close());
  failNextRead();
  await expect(client.refresh()).resolves.toMatchObject({ changed: false });
  expect(delays).toEqual([1_000, 1_000]);
  expect(requests.map(({ method }) => method)).toEqual(["GET", "GET", "HEAD", "HEAD"]);
});

it("fences byte-identical S3 lease acquisition and release with standard SQLite counters", async () => {
  const http = await serve(true);
  const store = createS3ObjectStore(http.s3);
  cleanup.push(() => store.close?.());
  const original = await openNode({ s3: http.s3, key: "db" });
  cleanup.push(original.close);
  await create(original);
  const before = (await store.get("db"))!;
  const writer = await openNode({ s3: http.s3, key: "db", deferredWrites: {} });
  cleanup.push(writer.close);
  await writer.exec("UPDATE entries SET value = value WHERE 0");
  const acquired = (await store.get("db"))!;
  expect(acquired.etag).not.toBe(before.etag);
  expect(acquired).toMatchObject({
    metadata: { "puddle-lease": expect.stringMatching(/:30000$/) },
    serverDate: http.lastModified,
    lastModified: http.lastModified,
  });
  expect(await store.head("db")).toMatchObject({
    metadata: acquired.metadata,
    serverDate: acquired.serverDate,
  });
  await expect(store.put("db", before.body, { ifMatch: before.etag })).rejects.toBeInstanceOf(
    ConflictError,
  );
  await writer.close();
  const released = (await store.get("db"))!;
  expect(released.metadata?.["puddle-lease"]).toBeUndefined();
  expect(released.etag).not.toBe(acquired.etag);
  for (const offset of [24, 92]) {
    const counter = (bytes: Uint8Array) =>
      new DataView(bytes.buffer, bytes.byteOffset).getUint32(offset);
    expect(counter(acquired.body)).toBe(counter(before.body) + 1);
    expect(counter(released.body)).toBe(counter(acquired.body) + 1);
  }
  expect(released.body.byteLength).toBe(before.body.byteLength);
  expect(http.objects.size).toBe(1);
  const reopened = await openNode({ s3: http.s3, key: "db" });
  cleanup.push(reopened.close);
  expect(await reopened.get("PRAGMA integrity_check")).toEqual({ integrity_check: "ok" });
});
