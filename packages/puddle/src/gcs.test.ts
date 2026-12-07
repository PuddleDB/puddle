import { generateKeyPairSync, verify } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { join } from "node:path";
import { expect, test, vi, type TestContext } from "vitest";
import {
  ConditionalWriteUnsupportedError,
  ConfigurationError,
  ConflictError,
  createGcsObjectStore,
  DatabaseTooLargeError,
  verifyStoreConditionalWrites,
} from "./index.js";
import { open } from "./node.js";
import { create, expectRows, insert } from "./test-fixtures.js";

async function readRequest(req: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk);
  return Buffer.concat(chunks);
}

async function listen(
  t: TestContext,
  handler: (req: IncomingMessage, res: ServerResponse) => unknown,
) {
  const server = createServer(handler);
  const ready = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await ready;
  t.onTestFinished(async () => {
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected TCP listener");
  return `http://127.0.0.1:${address.port}`;
}

async function mockGcs(t: TestContext, conflictStatus = 412) {
  const objects = new Map<string, { generation: string; body: Buffer }>();
  let generation = 9_007_199_254_740_992n;
  const stats = { conflicts: 0, uploads: 0 };
  const prefix = "/storage/v1/b/test%20bucket/o";
  const endpoint = await listen(t, async (req, res) => {
    const url = new URL(req.url!, "http://localhost");
    if (req.method === "POST" && url.pathname === `/upload${prefix}`) {
      stats.uploads++;
      const match = url.searchParams.get("ifGenerationMatch");
      const name = url.searchParams.get("name");
      if (
        url.searchParams.get("uploadType") !== "media" ||
        !name ||
        !match ||
        !/^\d+$/.test(match) ||
        req.headers["content-type"] !== "application/octet-stream"
      ) {
        res.writeHead(400).end();
        return;
      }
      const body = await readRequest(req);
      const existing = objects.get(name);
      if (match !== (existing?.generation ?? "0")) {
        stats.conflicts++;
        res.writeHead(conflictStatus).end();
        return;
      }
      const entry = { generation: String(++generation), body };
      objects.set(name, entry);
      res.end(JSON.stringify({ generation: entry.generation }));
      return;
    }
    if (!url.pathname.startsWith(`${prefix}/`)) {
      res.writeHead(400).end();
      return;
    }
    const name = decodeURIComponent(url.pathname.slice(prefix.length + 1));
    const entry = objects.get(name);
    if (!entry) {
      res.writeHead(404).end();
    } else if (req.method === "DELETE") {
      objects.delete(name);
      res.writeHead(204).end();
    } else if (req.method === "GET" && url.searchParams.get("alt") === "media") {
      res
        .writeHead(200, {
          "x-goog-generation": entry.generation,
          "content-length": entry.body.length,
        })
        .end(entry.body);
    } else if (req.method === "GET" && url.searchParams.get("fields") === "generation,size") {
      res.end(JSON.stringify({ generation: entry.generation, size: String(entry.body.length) }));
    } else {
      res.writeHead(400).end();
    }
  });
  return { config: { bucket: "test bucket", endpoint, prefix: "snapshots///" }, objects, stats };
}

test("GCS object operations preserve exact generations, encode keys, and enforce CAS", async (t) => {
  const { config, objects, stats } = await mockGcs(t);
  const store = createGcsObjectStore(config);
  const key = "folder/ä +?%.db";
  expect(await store.head(key)).toBeNull();
  expect(await store.get(key)).toBeNull();
  const body = Uint8Array.of(1, 2, 3);
  const created = await store.put(key, body, { ifNoneMatch: "*" });
  expect(created.etag).toBe("9007199254740993");
  expect(await store.head(key)).toEqual({ ...created, size: 3 });
  expect(await store.get(key, { maxBytes: 3 })).toEqual({ ...created, body: Buffer.from(body) });
  await expect(store.put(key, body, { ifNoneMatch: "*" })).rejects.toBeInstanceOf(ConflictError);
  await expect(store.put(key, body, { ifMatch: " " })).rejects.toBeInstanceOf(ConfigurationError);
  const updated = await store.put(key, Uint8Array.of(4), { ifMatch: created.etag });
  await expect(store.put(key, body, { ifMatch: created.etag })).rejects.toBeInstanceOf(
    ConflictError,
  );
  expect(await store.head(key)).toEqual({ ...updated, size: 1 });
  expect(stats.uploads).toBe(4);
  await verifyStoreConditionalWrites(store, "probe");
  expect([...objects.keys()]).toEqual([`snapshots/${key}`]);
  await store.delete!(key);
  await store.delete!(key);
  expect(await store.get(key)).toBeNull();
});

test("409 is reported as a conflict after a single upload", async (t) => {
  const { config, stats } = await mockGcs(t, 409);
  const store = createGcsObjectStore(config);
  await expect(store.put("db", Uint8Array.of(1), { ifMatch: "1" })).rejects.toBeInstanceOf(
    ConflictError,
  );
  expect(stats.uploads).toBe(1);
});

test("overlapping SQLite instances replay a GCS 412 and refresh the winning snapshot", async (t) => {
  const { config, stats } = await mockGcs(t);
  const connect = async () => {
    const client = await open({
      gcs: config,
      key: "db",
      maxStalenessMs: Infinity,
      sleep: async () => {},
    });
    t.onTestFinished(() => client.close());
    return client;
  };
  const a = await connect();
  await create(a);
  const b = await connect();
  await insert(a, "first");
  await insert(b, "second");
  expect(stats.conflicts).toBe(1);
  await expectRows(b, ["first", "second"]);
  await expectRows(a, ["first"]);
  expect(await a.refresh()).toMatchObject({ changed: true });
  await expectRows(a, ["first", "second"]);
});

test("rejects a media download with no generation", async (t) => {
  const endpoint = await listen(t, (_req, res) => res.end("data"));
  const store = createGcsObjectStore({ endpoint, bucket: "test" });
  await expect(store.get("db")).rejects.toBeInstanceOf(ConditionalWriteUnsupportedError);
});

test.for(["length", "chunked"])(
  "cancels an oversized %s response before it finishes",
  async (mode, t) => {
    let closed!: () => void;
    const cancelled = new Promise<void>((resolve) => {
      closed = resolve;
    });
    const endpoint = await listen(t, (_req, res) => {
      res.once("close", closed);
      res.setHeader("x-goog-generation", "1");
      if (mode === "length") {
        res.setHeader("content-length", "100");
        res.flushHeaders();
      } else {
        res.write("abc");
        res.write("def");
      }
    });
    const store = createGcsObjectStore({ endpoint, bucket: "test" });
    await expect(store.get("db", { maxBytes: 5 })).rejects.toMatchObject({
      code: new DatabaseTooLargeError(0, 5).code,
      byteLength: mode === "length" ? 100 : 6,
    });
    await cancelled;
  },
);

test("uses the static token or calls the supplied token provider per request", async (t) => {
  const authorization: Array<string | undefined> = [];
  const endpoint = await listen(t, (req, res) => {
    authorization.push(req.headers.authorization);
    res.writeHead(404).end();
  });
  const config = { endpoint, bucket: "test" };
  const supplier = vi.fn().mockResolvedValueOnce("first").mockResolvedValueOnce("second");
  await createGcsObjectStore({ ...config, accessToken: "static", getAccessToken: supplier }).head(
    "db",
  );
  const store = createGcsObjectStore({ ...config, getAccessToken: supplier });
  await store.head("db");
  await store.get("db");
  await createGcsObjectStore(config).head("db");
  expect(authorization).toEqual(["Bearer static", "Bearer first", "Bearer second", undefined]);
});

test("signs and exchanges a service account JWT and coalesces refreshes at the 60-second margin", async (t) => {
  const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const authorization: Array<string | undefined> = [];
  const assertions: URLSearchParams[] = [];
  const email = "test@example.invalid";
  let now = 1_700_000_000_000;
  const endpoint = await listen(t, async (req, res) => {
    if (req.url === "/token" && req.method === "POST") {
      assertions.push(new URLSearchParams((await readRequest(req)).toString()));
      res.end(JSON.stringify({ access_token: `signed-${assertions.length}`, expires_in: 3600 }));
    } else {
      authorization.push(req.headers.authorization);
      res.writeHead(404).end();
    }
  });
  const tokenUri = `${endpoint}/token`;
  const credentials = JSON.stringify({
    client_email: email,
    private_key: privateKey.export({ format: "pem", type: "pkcs8" }),
    token_uri: tokenUri,
  });
  const store = createGcsObjectStore({
    endpoint,
    bucket: "test",
    serviceAccount: credentials,
    now: () => now,
  });
  await Promise.all([store.head("db"), store.get("db")]);
  now += 3_539_000;
  await store.head("db");
  now += 1_000;
  await Promise.all([store.head("db"), store.get("db")]);
  expect(authorization).toEqual([
    "Bearer signed-1",
    "Bearer signed-1",
    "Bearer signed-1",
    "Bearer signed-2",
    "Bearer signed-2",
  ]);
  expect(assertions).toHaveLength(2);
  for (const [i, form] of assertions.entries()) {
    expect(form.get("grant_type")).toBe("urn:ietf:params:oauth:grant-type:jwt-bearer");
    const [header, claims, signature] = form.get("assertion")!.split(".");
    expect(
      verify(
        "RSA-SHA256",
        Buffer.from(`${header}.${claims}`),
        publicKey,
        Buffer.from(signature, "base64url"),
      ),
    ).toBe(true);
    expect(JSON.parse(Buffer.from(header, "base64url").toString())).toEqual({
      alg: "RS256",
      typ: "JWT",
    });
    const iat = 1_700_000_000 + i * 3540;
    expect(JSON.parse(Buffer.from(claims, "base64url").toString())).toEqual({
      iss: email,
      scope: "https://www.googleapis.com/auth/devstorage.read_write",
      aud: tokenUri,
      iat,
      exp: iat + 3600,
    });
  }

  const dir = await mkdtemp(join(process.cwd(), ".gcs-credentials-"));
  t.onTestFinished(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "account.json");
  await writeFile(path, credentials);
  await createGcsObjectStore({ endpoint, bucket: "test", credentialsFile: path }).head("db");
  expect(authorization.at(-1)).toBe("Bearer signed-3");
  vi.stubEnv("GOOGLE_APPLICATION_CREDENTIALS", path);
  try {
    await createGcsObjectStore({
      bucket: "test",
      fetch: ((input, init) =>
        fetch(
          String(input).replace("https://storage.googleapis.com", endpoint),
          init,
        )) as typeof fetch,
    }).head("db");
    expect(authorization.at(-1)).toBe("Bearer signed-4");
  } finally {
    vi.unstubAllEnvs();
  }
});

test("fetches metadata tokens with the Google header and caches until the refresh margin", async (t) => {
  const headers: Array<string | undefined> = [];
  const authorization: Array<string | undefined> = [];
  let now = 0;
  const endpoint = await listen(t, (req, res) => {
    if (req.url === "/metadata") {
      headers.push(req.headers["metadata-flavor"] as string | undefined);
      res.end(JSON.stringify({ access_token: `metadata-${headers.length}`, expires_in: 120 }));
    } else {
      authorization.push(req.headers.authorization);
      res.writeHead(404).end();
    }
  });
  const store = createGcsObjectStore({
    endpoint,
    bucket: "test",
    metadataUrl: `${endpoint}/metadata`,
    now: () => now,
  });
  await Promise.all([store.head("db"), store.get("db")]);
  now = 59_999;
  await store.head("db");
  now = 60_000;
  await store.get("db");
  expect(headers).toEqual(["Google", "Google"]);
  expect(authorization).toEqual([
    "Bearer metadata-1",
    "Bearer metadata-1",
    "Bearer metadata-1",
    "Bearer metadata-2",
  ]);
});
