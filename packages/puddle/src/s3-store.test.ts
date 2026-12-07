import { once } from "node:events";
import { createServer } from "node:http";
import { afterEach, expect, it } from "vitest";
import {
  ConditionalWriteUnsupportedError,
  ConflictError,
  DatabaseTooLargeError,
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

async function serve() {
  const requests: Array<{
    method?: string;
    path?: string;
    ifMatch?: string;
    ifNoneMatch?: string;
  }> = [];
  const objects = new Map<string, { body: Buffer; etag: string }>();
  let version = 0;
  let conflictStatus = 412;
  let omitEtag = false;
  const server = createServer(async (req, res) => {
    const path = req.url!.split("?")[0];
    const ifMatch = req.headers["if-match"];
    const ifNoneMatch = req.headers["if-none-match"];
    requests.push({ method: req.method, path, ifMatch, ifNoneMatch });
    const current = objects.get(path);
    if (req.method === "PUT") {
      const buffers: Buffer[] = [];
      for await (const chunk of req) buffers.push(chunk);
      if ((ifMatch && current?.etag !== ifMatch) || (ifNoneMatch === "*" && current)) {
        const code = conflictStatus === 412 ? "PreconditionFailed" : "ConditionalRequestConflict";
        res
          .writeHead(conflictStatus, { "content-type": "application/xml" })
          .end(`<Error><Code>${code}</Code></Error>`);
        return;
      }
      const etag = `"${++version}"`;
      objects.set(path, { etag, body: Buffer.concat(buffers) });
      res.writeHead(200, omitEtag ? {} : { etag }).end();
    } else if (req.method === "DELETE") {
      objects.delete(path);
      res.writeHead(204).end();
    } else if (current) {
      res
        .writeHead(200, {
          ...(omitEtag ? {} : { etag: current.etag }),
          "content-length": current.body.length,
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
    objects,
    setConflictStatus: (status: number) => {
      conflictStatus = status;
    },
    omitEtag: () => {
      omitEtag = true;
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
