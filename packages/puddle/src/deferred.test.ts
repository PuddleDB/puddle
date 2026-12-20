import { afterEach, expect, it, vi } from "vitest";
import {
  ConfigurationError,
  ConflictError,
  InvalidDatabaseError,
  LeaseHeldError,
  LeaseLostError,
  RateLimitError,
  TransientStoreError,
  openPuddle,
} from "./index.js";
import type { PuddleEvent, RuntimePuddleOptions } from "./core.js";
import type { LocalSqliteConnection } from "./engine.js";
import { nodeSqliteEngine, open as openNode } from "./node.js";
import { create, gate, insert, MemoryStore, open, rows } from "./test-fixtures.js";

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const manual = { flushIntervalMs: null } as const;

it("persists the first write, buffers subsequent writes, and flushes only the captured version", async () => {
  const store = new MemoryStore();
  const client = await open(store, { deferredWrites: manual, maxStalenessMs: 0 });
  expect(client.stats().leaseState).toBe("dormant");
  expect(store.heads).toBe(0);
  await create(client);
  expect(client.stats().leaseState).toBe("active");
  await insert(client, "buffered");
  expect(await rows(client)).toEqual(["buffered"]);
  expect(store.puts).toHaveLength(1);
  expect(store.heads).toBe(1);
  const blocked = gate();
  store.beforePut = blocked.pause;
  const flushing = client.flush();
  await blocked.entered;
  await insert(client, "during upload");
  store.beforePut = undefined;
  blocked.release();
  await flushing;
  const replica = await open(store);
  expect(await rows(replica)).toEqual(["buffered"]);
  await client.close();
  await replica.refresh();
  expect(await rows(replica)).toEqual(["buffered", "during upload"]);
  expect(store.puts.at(-1)?.metadata).toEqual({});
  expect(client.stats().leaseState).toBe("closed");
  await replica.close();
});

it("checks provisional readers through handoff, reloads once, and then acquires on write", async () => {
  const store = new MemoryStore();
  const events: PuddleEvent[] = [];
  const writer = await open(store, {
    deferredWrites: manual,
    onEvent: (event) => events.push(event),
  });
  await create(writer);
  const reader = await open(store, { deferredWrites: manual, maxStalenessMs: Infinity });
  expect(reader.stats().leaseState).toBe("provisional");
  await insert(writer, "handoff");
  expect(await rows(reader)).toEqual([]);
  expect(reader.stats()).toMatchObject({ heads: 1, gets: 1 });
  await writer.close();
  expect(events.map(({ type }) => type)).toContain("leaseReleased");
  expect(await rows(reader)).toEqual(["handoff"]);
  expect(reader.stats()).toMatchObject({ leaseState: "dormant", heads: 2, gets: 2 });
  await rows(reader);
  expect(reader.stats()).toMatchObject({ heads: 2, gets: 2 });
  await insert(reader, "new owner");
  expect(reader.stats().leaseState).toBe("active");
  expect(await rows(reader)).toEqual(["handoff", "new owner"]);
  await reader.close();
});

it("times out behind a live lease using bucket time for expiry and monotonic time for waiting", async () => {
  let time = 0;
  vi.spyOn(performance, "now").mockImplementation(() => time);
  const store = new MemoryStore();
  const writer = await open(store, { deferredWrites: manual });
  await create(writer);
  const events: PuddleEvent[] = [];
  const contender = await open(store, {
    deferredWrites: { ...manual, lease: { acquireTimeoutMs: 250 } },
    now: () => Number.MAX_SAFE_INTEGER,
    sleep: async (ms) => {
      time += ms;
    },
    onEvent: (event) => events.push(event),
  });
  const write = vi.fn();
  await expect(contender.transact(write)).rejects.toBeInstanceOf(LeaseHeldError);
  expect(write).not.toHaveBeenCalled();
  expect(store.puts).toHaveLength(1);
  expect(contender.stats().leaseState).toBe("provisional");
  expect(events).toContainEqual({
    type: "leaseWaiting",
    holderId: expect.any(String),
    waitMs: 250,
  });
  await contender.close();
  await writer.close();
});

it("takes over an expired lease and permanently fences the old writer on CAS conflict", async () => {
  vi.spyOn(performance, "now").mockReturnValue(0);
  const store = new MemoryStore();
  const onConflict = vi.fn();
  const onEvent = vi.fn();
  const old = await open(store, { deferredWrites: { ...manual, onConflict }, onEvent });
  await create(old);
  await insert(old, "unflushed");
  store.serverTime += 30_000;
  const takeover = await open(store, { deferredWrites: manual });
  expect(takeover.stats().leaseState).toBe("dormant");
  await insert(takeover, "winner");
  await expect(old.flush()).rejects.toMatchObject({ cause: "remoteConflict" });
  expect(old.stats().leaseState).toBe("poisoned");
  expect(onEvent).toHaveBeenCalledWith({ type: "leaseLost", cause: "remoteConflict" });
  expect(onConflict).toHaveBeenCalledExactlyOnceWith(expect.any(LeaseLostError));
  await expect(insert(old, "replay")).rejects.toBeInstanceOf(LeaseLostError);
  await old.close();
  expect(await rows(takeover)).toEqual(["winner"]);
  await takeover.close();
});

it("self-fences before invoking a write callback at the safety boundary", async () => {
  const clock = vi.spyOn(performance, "now").mockReturnValue(0);
  const store = new MemoryStore();
  const client = await open(store, {
    deferredWrites: { ...manual, lease: { ttlMs: 100, safetyFactor: 0.5 } },
  });
  await create(client);
  clock.mockReturnValue(50);
  const write = vi.fn();
  await expect(client.transact(write)).rejects.toMatchObject({ cause: "selfFence" });
  expect(write).not.toHaveBeenCalled();
  expect(client.stats().leaseState).toBe("poisoned");
  await client.close();
  expect(store.puts).toHaveLength(1);
});

it("retries transient PUTs, then reconciles a lost success response without another PUT", async () => {
  const store = new MemoryStore();
  const client = await open(store, { deferredWrites: manual });
  await create(client);
  await insert(client, "buffered");
  store.beforePut = () => {
    store.beforePut = undefined;
    throw new RateLimitError();
  };
  store.afterPut = () => {
    store.afterPut = undefined;
    throw new Error("connection lost");
  };
  await client.flush();
  expect(store.puts).toHaveLength(3);
  await client.flush();
  expect(store.puts).toHaveLength(3);
  expect(client.stats().etag).toBe(store.objects.get("db")?.etag);
  await client.close();
});

it("self-fences a dirty flush when retry backoff reaches the safety window", async () => {
  let time = 0;
  vi.spyOn(performance, "now").mockImplementation(() => time);
  const store = new MemoryStore();
  const client = await open(store, {
    deferredWrites: { ...manual, lease: { ttlMs: 100 } },
    sleep: async (ms) => {
      time += ms;
    },
  });
  await create(client);
  await insert(client, "buffered");
  store.beforePut = () => {
    throw new TransientStoreError();
  };
  await expect(client.flush()).rejects.toMatchObject({ cause: "selfFence" });
  expect(client.stats().leaseState).toBe("poisoned");
  expect(store.version).toBe(1);
  await client.close();
});

it("flushes on the configured timer and stops uploading when clean", async () => {
  vi.useFakeTimers();
  const store = new MemoryStore();
  const writer = await open(store, { deferredWrites: { flushIntervalMs: 50 } });
  await create(writer);
  await insert(writer, "one");
  await insert(writer, "two");
  await vi.advanceTimersByTimeAsync(49);
  expect(store.puts).toHaveLength(1);
  await vi.advanceTimersByTimeAsync(1);
  expect(store.puts).toHaveLength(2);
  await vi.advanceTimersByTimeAsync(200);
  expect(store.puts).toHaveLength(2);
  await writer.close();
});

it("finishes a clean close after a release CAS conflict", async () => {
  const store = new MemoryStore();
  const writer = await open(store, { deferredWrites: manual });
  await create(writer);
  const original = store.objects.get("db");
  store.beforePut = () => {
    throw new ConflictError();
  };
  await writer.close();
  expect(writer.stats().leaseState).toBe("closed");
  expect(store.objects.get("db")).toBe(original);
});

it("does not attempt a clean release after the local safety window expires", async () => {
  const clock = vi.spyOn(performance, "now").mockReturnValue(0);
  const store = new MemoryStore();
  const writer = await open(store, { deferredWrites: manual });
  await create(writer);
  clock.mockReturnValue(24_000);
  await writer.close();
  expect(store.puts).toHaveLength(1);
});

it("supports deferred disk snapshots without lease metadata when lease is false", async () => {
  const store = new MemoryStore();
  const writer = await open(store, { deferredWrites: { ...manual, lease: false }, disk: true });
  await create(writer);
  await insert(writer, "disk");
  await writer.close();
  expect(store.heads).toBe(0);
  expect(store.puts).toEqual([{ ifNoneMatch: "*" }, { ifMatch: '"1"' }]);
  const reader = await open(store);
  expect(await rows(reader)).toEqual(["disk"]);
  expect(await reader.get("PRAGMA integrity_check")).toEqual({ integrity_check: "ok" });
  await reader.close();
});

it("rejects read-only mutations synchronously and drains immediate commits through flush", async () => {
  const store = new MemoryStore();
  const writer = await open(store);
  const setup = create(writer);
  await writer.flush();
  await setup;
  expect(writer.stats()).toMatchObject({ leaseState: "none", heads: 0 });
  const reader = await open(store, { readOnly: true, maxStalenessMs: 0 });
  const mutate =
    "WITH data(value) AS (VALUES ('no')) INSERT INTO entries SELECT * FROM data RETURNING value";
  for (const invoke of [
    () => reader.run(mutate),
    () => reader.exec(mutate),
    () => reader.transact(vi.fn()),
    () => reader.all(mutate),
    () => reader.get(mutate),
  ]) {
    expect(invoke).toThrow(ConfigurationError);
  }
  expect(reader.stats()).toMatchObject({ writes: 0, heads: 0, puts: 0 });
  await expect(reader.read((conn) => conn.get("PRAGMA user_version = 4"))).rejects.toBeInstanceOf(
    ConfigurationError,
  );
  expect(await reader.all("SELECT * FROM entries")).toEqual([]);
  expect(store.puts).toHaveLength(1);
  await reader.close();
  await writer.close();
});

it.each([
  { readOnly: true },
  { maxRetries: 0 },
  { retryBaseDelayMs: 0 },
  { groupCommit: false },
  { writeRetry: false },
])("rejects deferred option collisions at runtime for %j", async (collision) => {
  const store = new MemoryStore();
  const get = vi.spyOn(store, "get");
  await expect(
    openNode({ store, key: "db", deferredWrites: {}, ...collision } as RuntimePuddleOptions),
  ).rejects.toBeInstanceOf(ConfigurationError);
  expect(get).not.toHaveBeenCalled();
});

function checkOptionTypes(base: { store: MemoryStore; key: string }) {
  // @ts-expect-error Read-only clients cannot defer writes.
  void openNode({ ...base, deferredWrites: {}, readOnly: true });
  // @ts-expect-error Deferred writes cannot replay on CAS conflicts.
  void openNode({ ...base, deferredWrites: {}, maxRetries: 0 });
  // @ts-expect-error Deferred writes cannot set replay backoff.
  void openNode({ ...base, deferredWrites: {}, retryBaseDelayMs: 0 });
  // @ts-expect-error Deferred writes use lease-specific PUT retries.
  void openNode({ ...base, deferredWrites: {}, writeRetry: false });
  // @ts-expect-error Deferred writes cannot use immediate group commits.
  void openNode({ ...base, deferredWrites: {}, groupCommit: false });
}
void checkOptionTypes;

it("retains provisional freshness checks after a failed handoff reload", async () => {
  const store = new MemoryStore();
  const owner = await open(store, { deferredWrites: manual });
  await create(owner);
  const reader = await open(store, { deferredWrites: manual, maxStalenessMs: Infinity });
  await insert(owner, "handoff");
  await owner.close();
  const handoff = store.objects.get("db")!;
  store.objects.set("db", { ...handoff, body: Uint8Array.of(1) });
  await expect(rows(reader)).rejects.toBeInstanceOf(InvalidDatabaseError);
  expect(reader.stats().leaseState).toBe("provisional");
  store.objects.set("db", handoff);
  expect(await rows(reader)).toEqual(["handoff"]);
  await reader.close();
});

it("preserves prototype methods on a read-only custom engine connection", async () => {
  class Connection implements LocalSqliteConnection {
    #sqlite = nodeSqliteEngine.open(null);
    exec(sql: string) {
      this.#sqlite.exec(sql);
    }
    run(sql: string) {
      return this.#sqlite.run(sql);
    }
    all(sql: string) {
      return this.#sqlite.all(sql);
    }
    get(sql: string) {
      return this.#sqlite.get(sql);
    }
    serialize() {
      return this.#sqlite.serialize();
    }
    isInTransaction() {
      return this.#sqlite.isInTransaction();
    }
    close() {
      this.#sqlite.close();
    }
  }
  const client = await openPuddle({
    key: "db",
    engine: { open: () => new Connection() },
    store: new MemoryStore(),
    readOnly: true,
  });
  await expect(client.read((conn) => conn.isInTransaction())).resolves.toBe(false);
  await client.close();
});

it("explains how an operator can resolve lease contention", () => {
  const error = new LeaseHeldError("writer", 250.6);
  expect(error.message).toContain("251 ms");
  for (const advice of [
    "single-writer ownership",
    "client.close()",
    "SIGTERM",
    "acquireTimeoutMs",
  ]) {
    expect(error.message).toContain(advice);
  }
});

it.each([
  ["selfFence", "local monotonic lease safety window"],
  ["remoteConflict", "412/409"],
] as const)("explains permanent lease loss from %s", (cause, reason) => {
  const error = new LeaseLostError(cause);
  expect(error.message).toContain(reason);
  expect(error.message).toContain("permanently poisoned");
});
