import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { S3Client } from "@aws-sdk/client-s3";
import { sql } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { drizzle } from "./drizzle.js";
import { ConfigurationError, DatabaseClosedError, type PuddleBucket } from "./index.js";
import { createBucket, open } from "./node.js";
import { create, expectRows, gate, insert, MemoryStore } from "./test-fixtures.js";

const buckets: PuddleBucket[] = [];
function setup(options: Parameters<typeof createBucket>[0]) {
  const bucket = createBucket(options);
  buckets.push(bucket);
  return bucket;
}

afterEach(async () => {
  try {
    await Promise.all(buckets.splice(0).map((bucket) => bucket.close()));
  } finally {
    vi.restoreAllMocks();
  }
});

it("evicts the least recently used idle key at the count limit", async () => {
  const bucket = setup({ store: new MemoryStore(), maxClients: 2 });
  await bucket.read("a", () => {});
  await bucket.read("b", () => {});
  await bucket.read("a", () => {});
  await bucket.read("c", () => {});
  expect(await bucket.evict("b")).toBe(false);
  expect(bucket.stats()).toEqual({
    size: 2,
    totalBytes: 0,
    hits: 1,
    misses: 3,
    evictions: 1,
    activeLeases: 0,
  });
});

it("removes disk workspaces on LRU eviction and bucket shutdown", async () => {
  const dir = await mkdtemp(join(tmpdir(), "puddle-bucket-test-"));
  const evictedA = Promise.withResolvers<void>();
  const evictedB = Promise.withResolvers<void>();
  const bucket = createBucket({
    store: new MemoryStore(),
    disk: { dir },
    maxClients: 1,
    onBucketEvent(event) {
      if (event.type === "evict" && event.key === "a") evictedA.resolve();
      if (event.type === "evict" && event.key === "b") evictedB.resolve();
    },
  });
  try {
    const client = bucket.client("a");
    await create(client);
    await insert(client, "saved");
    const original = await readdir(dir);
    expect(original).toHaveLength(1);

    await bucket.read("b", () => {});
    await evictedA.promise;
    const second = await readdir(dir);
    expect(second).toHaveLength(1);
    expect(second).not.toEqual(original);

    await expectRows(client, ["saved"]);
    await evictedB.promise;
    const reopened = await readdir(dir);
    expect(reopened).toHaveLength(1);
    expect(reopened).not.toEqual(second);

    await bucket.close();
    expect(await readdir(dir)).toEqual([]);
  } finally {
    await bucket.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("coalesces concurrent opens and retries after a shared failure", async () => {
  const store = new MemoryStore();
  const opening = gate();
  const failure = new Error("GET failed");
  const get = vi.spyOn(store, "get").mockImplementationOnce(async () => {
    await opening.pause();
    throw failure;
  });
  const bucket = setup({ store });
  const first = bucket.read("a", () => {});
  const second = bucket.refresh("a");
  const results = Promise.allSettled([first, second]);
  try {
    await opening.entered;
    expect(get).toHaveBeenCalledTimes(1);
    expect(bucket.stats()).toMatchObject({ hits: 1, misses: 1, activeLeases: 2 });
  } finally {
    opening.release();
  }
  expect(await results).toEqual([
    { status: "rejected", reason: failure },
    { status: "rejected", reason: failure },
  ]);
  expect(bucket.stats()).toMatchObject({ size: 0, activeLeases: 0 });
  await bucket.read("a", () => {});
  expect(get).toHaveBeenCalledTimes(2);
});

it("keeps a leased client usable during capacity pressure and explicit eviction", async () => {
  const store = new MemoryStore();
  const bucket = setup({ store, maxClients: 1 });
  const lease = gate();
  const active = bucket.lease("a", async (client) => {
    await lease.pause();
    await create(client);
  });
  let eviction: Promise<boolean>;
  let reopened: Promise<unknown>;
  try {
    await lease.entered;
    await bucket.read("b", () => {});
    expect(await bucket.evict("b")).toBe(false);
    eviction = bucket.evict("a");
    const get = vi.spyOn(store, "get");
    reopened = bucket.read("a", (conn) => conn.get("SELECT count(*) AS count FROM entries"));
    expect(get).not.toHaveBeenCalled();
    expect(bucket.stats()).toMatchObject({ size: 1, evictions: 1, activeLeases: 1 });
  } finally {
    lease.release();
  }
  await active;
  expect(await eviction).toBe(true);
  expect(await reopened).toEqual({ count: 0 });
  expect(bucket.stats()).toMatchObject({ misses: 3, evictions: 2, activeLeases: 0 });
});

it("evicts by aggregate snapshot bytes and allows an oversized write to finish", async () => {
  const store = new MemoryStore();
  const seed = await open({ store, key: "a" });
  await create(seed);
  const databaseBytes = seed.stats().byteLength;
  await seed.close();
  const bucket = setup({ store, maxTotalBytes: databaseBytes });
  await bucket.read("a", () => {});
  await create(bucket.client("b"));
  expect(await bucket.evict("a")).toBe(false);
  expect(bucket.stats()).toMatchObject({ size: 1, totalBytes: databaseBytes, evictions: 1 });
  await insert(bucket.client("b"), "x".repeat(databaseBytes * 2));
  expect(bucket.stats()).toMatchObject({ size: 0, totalBytes: 0, evictions: 2 });
  expect(
    await bucket.read("b", (conn) => conn.get("SELECT length(value) AS length FROM entries")),
  ).toEqual({ length: databaseBytes * 2 });
  expect(bucket.stats()).toMatchObject({ size: 0, misses: 3, evictions: 3 });
});

it.each(["explicit", "background"] as const)(
  "enforces the byte limit after an %s refresh",
  async (mode) => {
    const store = new MemoryStore();
    const evicted = Promise.withResolvers<void>();
    const bucket = setup({
      store,
      maxTotalBytes: 1,
      maxStalenessMs: 0,
      readMode: "swr",
      onBucketEvent(event) {
        if (event.type === "evict") evicted.resolve();
      },
    });
    await bucket.lease("a", () => {});
    const writer = await open({ store, key: "a" });
    try {
      await create(writer);
      if (mode === "explicit") {
        expect(await bucket.refresh("a")).toMatchObject({ changed: true });
      } else {
        const refresh = gate();
        store.beforeHead = refresh.pause;
        try {
          await bucket.read("a", () => {});
          await refresh.entered;
          expect(bucket.stats()).toMatchObject({ size: 1, totalBytes: 0, activeLeases: 0 });
        } finally {
          refresh.release();
        }
      }
      await evicted.promise;
      expect(bucket.stats()).toMatchObject({ size: 0, totalBytes: 0, evictions: 1 });
    } finally {
      await writer.close();
    }
  },
);

it("reopens an evicted Drizzle handle and reports only resident client stats", async () => {
  const bucket = setup({ store: new MemoryStore(), maxClients: 1 });
  const client = bucket.client("a");
  const db = drizzle(client);
  expect(client.stats()).toMatchObject({ etag: null, byteLength: 0, gets: 0 });
  expect(bucket.stats().misses).toBe(0);
  await db.run(sql`CREATE TABLE items (value TEXT)`);
  await db.run(sql`INSERT INTO items VALUES ('saved')`);
  expect(client.stats().byteLength).toBeGreaterThan(0);
  await bucket.read("b", () => {});
  expect(client.stats()).toMatchObject({ etag: null, byteLength: 0, writes: 0 });
  expect(await db.all(sql`SELECT value FROM items`)).toEqual([{ value: "saved" }]);
  expect(client.stats()).toMatchObject({ gets: 1, reads: 1, writes: 0 });
  await client.close();
  expect(client.stats()).toMatchObject({ etag: null, byteLength: 0, gets: 0 });
  await expect(client.refresh()).rejects.toBeInstanceOf(DatabaseClosedError);
  expect(bucket.stats().size).toBe(0);
  await bucket.read("a", () => {});
});

it("drains an accepted open and callback without closing a caller-supplied store", async () => {
  const close = vi.fn();
  const store = Object.assign(new MemoryStore(), { close });
  const opening = gate();
  const lease = gate();
  store.afterGet = opening.pause;
  const bucket = setup({ store });
  const work = bucket.lease("a", async (client) => {
    await lease.pause();
    await create(client);
  });
  const shutdown = bucket.close();
  const closed = vi.fn();
  void shutdown.then(closed);
  try {
    await opening.entered;
    expect(closed).not.toHaveBeenCalled();
    await expect(bucket.read("b", () => {})).rejects.toBeInstanceOf(DatabaseClosedError);
    opening.release();
    await lease.entered;
    expect(closed).not.toHaveBeenCalled();
  } finally {
    opening.release();
    lease.release();
  }
  await work;
  await shutdown;
  expect(bucket.close()).toBe(shutdown);
  expect(bucket.stats()).toMatchObject({ size: 0, activeLeases: 0 });
  expect(store.objects.has("a")).toBe(true);
  expect(close).not.toHaveBeenCalled();
});

it("reuses one owned S3 store and closes it only on shutdown", async () => {
  const send = vi.spyOn(S3Client.prototype, "send").mockRejectedValue({ name: "NoSuchKey" });
  const destroy = vi.spyOn(S3Client.prototype, "destroy");
  const events: string[] = [];
  const bucket = setup({
    s3: { bucket: "snapshots", region: "us-east-1" },
    maxClients: 1,
    maxStalenessMs: Infinity,
    onBucketEvent(event) {
      events.push(event.type);
      throw new Error("observer failed");
    },
  });
  expect(send).not.toHaveBeenCalled();
  await bucket.read("a", () => {});
  await bucket.read("a", () => {});
  await bucket.read("b", () => {});
  expect(await bucket.evict("a")).toBe(false);
  expect(send).toHaveBeenCalledTimes(2);
  expect(send.mock.contexts[0]).toBe(send.mock.contexts[1]);
  expect(destroy).not.toHaveBeenCalled();
  await bucket.close();
  expect(destroy).toHaveBeenCalledExactlyOnceWith();
  expect(events).toEqual(["open", "hit", "open", "evict", "close"]);
});

it("keeps more than the default number of clients with an unlimited client count", async () => {
  const bucket = setup({ store: new MemoryStore(), maxClients: Infinity });
  for (let i = 0; i < 65; i++) {
    await bucket.read(`db-${i}`, () => {});
  }
  expect(bucket.stats()).toMatchObject({ size: 65, evictions: 0 });
});

it("keeps populated snapshots with unlimited bytes and still enforces the client count", async () => {
  const bucket = setup({ store: new MemoryStore(), maxClients: 1, maxTotalBytes: Infinity });
  await create(bucket.client("a"));
  expect(bucket.stats()).toMatchObject({ size: 1, evictions: 0 });
  expect(bucket.stats().totalBytes).toBeGreaterThan(0);

  await bucket.read("b", () => {});
  expect(bucket.stats()).toMatchObject({ size: 1, totalBytes: 0, evictions: 1 });
});

it("validates storage selection, limits, and keys", async () => {
  const store = new MemoryStore();
  // @ts-expect-error Simulate a JavaScript caller supplying no storage source.
  expect(() => createBucket({})).toThrow(ConfigurationError);
  // @ts-expect-error Simulate a JavaScript caller supplying two storage sources.
  expect(() => createBucket({ store, s3: { bucket: "snapshots" } })).toThrow(ConfigurationError);
  for (const invalid of [0, -1, 1.5, NaN, -Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    expect(() => createBucket({ store, maxClients: invalid })).toThrow(ConfigurationError);
    expect(() => createBucket({ store, maxTotalBytes: invalid })).toThrow(ConfigurationError);
  }
  const bucket = setup({ store });
  await expect(bucket.read("", () => {})).rejects.toBeInstanceOf(ConfigurationError);
  await expect(bucket.evict(" ")).rejects.toBeInstanceOf(ConfigurationError);
  expect(() => bucket.client(" ")).toThrow(ConfigurationError);
});

it("persists a keyed transaction and leases each direct SQL operation across eviction", async () => {
  const bucket = setup({ store: new MemoryStore(), maxClients: 1 });
  const handle = bucket.client("a");
  await handle.exec("CREATE TABLE items (value TEXT)");
  const value = await bucket.transact("a", (conn) => {
    conn.run("INSERT INTO items VALUES (?)", ["from transaction"]);
    return conn.get("SELECT value FROM items");
  });
  expect(value).toEqual({ value: "from transaction" });
  expect(await handle.run("INSERT INTO items VALUES (?)", ["from run"])).toMatchObject({
    changes: 1,
  });

  await bucket.read("b", () => {});
  expect(handle.stats().etag).toBeNull();
  expect(await handle.get("SELECT value FROM items WHERE value = ?", ["from run"])).toEqual({
    value: "from run",
  });
  expect(await handle.all("SELECT value FROM items WHERE rowid > ? ORDER BY rowid", [0])).toEqual([
    { value: "from transaction" },
    { value: "from run" },
  ]);
});

it("rejects each direct SQL operation after closing a keyed handle", async () => {
  const bucket = setup({ store: new MemoryStore() });
  const handle = bucket.client("a");
  await handle.close();
  await expect(handle.all("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(handle.get("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(handle.run("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(handle.exec("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  expect(bucket.stats().misses).toBe(0);
});
