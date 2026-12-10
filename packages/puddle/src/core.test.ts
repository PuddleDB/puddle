import { afterEach, expect, it, vi } from "vitest";
import {
  AmbiguousWriteError,
  ConditionalWriteUnsupportedError,
  ConfigurationError,
  DatabaseClosedError,
  DatabaseTooLargeError,
  InvalidDatabaseError,
  RateLimitError,
  TransientStoreError,
  type PuddleEvent,
} from "./index.js";
import {
  create,
  expectRows,
  gate,
  insert,
  MemoryStore,
  open,
  rows,
  type Client,
} from "./test-fixtures.js";

const clients: Client[] = [];
const connect: typeof open = async (...args) => {
  const client = await open(...args);
  clients.push(client);
  return client;
};
afterEach(async () => {
  await Promise.all(clients.splice(0).map((client) => client.close()));
  vi.restoreAllMocks();
});

it("creates the first object conditionally and boots another client from its snapshot", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  expect(a.stats()).toMatchObject({ etag: null, gets: 1, byteLength: 0 });
  await a.transact((conn) =>
    conn.exec("CREATE TABLE entries (value TEXT); INSERT INTO entries VALUES ('saved')"),
  );
  expect(store.puts).toEqual([{ ifNoneMatch: "*" }]);
  await expectRows(await connect(store), ["saved"]);
});

it("checks freshness by default on each parameterized read without uploading", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { now: () => 42 });
  await create(client);
  await insert(client, "saved");

  await expect(
    client.all<{ value: string }>("SELECT value FROM entries WHERE value = ?", ["saved"]),
  ).resolves.toEqual([{ value: "saved" }]);
  await expect(
    client.get<{ value: string }>("SELECT value FROM entries WHERE value = ?", ["saved"]),
  ).resolves.toEqual({ value: "saved" });
  await expect(
    client.get("SELECT value FROM entries WHERE value = ?", ["missing"]),
  ).resolves.toBeUndefined();
  expect(store.heads).toBe(3);
  expect(client.stats()).toMatchObject({ reads: 3, writes: 2 });
  expect(store.puts).toHaveLength(2);
});

it("persists parameterized mutations that return rows through all and get", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);

  await expect(
    client.all("INSERT INTO entries VALUES (?), (?) RETURNING value", ["first", "second"]),
  ).resolves.toEqual([{ value: "first" }, { value: "second" }]);
  await expect(
    client.get("UPDATE entries SET value = ? WHERE value = ? RETURNING value", [
      "updated",
      "first",
    ]),
  ).resolves.toEqual({ value: "updated" });

  expect(store.puts).toHaveLength(3);
  await expectRows(await connect(store), ["second", "updated"]);
});

it("persists a write PRAGMA and reads it back without another PUT", async () => {
  const store = new MemoryStore();
  const client = await connect(store);

  await expect(client.get("PRAGMA user_version = 7")).resolves.toBeUndefined();
  const replica = await connect(store);
  await expect(replica.get("PRAGMA user_version")).resolves.toEqual({ user_version: 7 });
  expect(store.puts).toHaveLength(1);
});

it.each(["run", "exec"] as const)("replays %s against the conflict winner", async (method) => {
  const store = new MemoryStore();
  const winner = await connect(store);
  await create(winner);
  const stale = await connect(store);
  await insert(winner, "winner");
  vi.spyOn(store, "get").mockRejectedValueOnce(new RateLimitError());

  if (method === "run") {
    await expect(stale.run("INSERT INTO entries VALUES (?)", ["run"])).resolves.toEqual({
      changes: 1,
      lastInsertRowid: 2,
    });
  } else {
    await expect(
      stale.exec(
        "INSERT INTO entries VALUES ('exec'); UPDATE entries SET value = 'updated' WHERE value = 'winner'",
      ),
    ).resolves.toBeUndefined();
  }

  expect(stale.stats()).toMatchObject({ conflicts: 1, puts: 2 });
  await expectRows(
    await connect(store),
    method === "run" ? ["run", "winner"] : ["exec", "updated"],
  );
});

it.each([new Uint8Array(512), new TextEncoder().encode("SQLite format 3\0".padEnd(512, "x"))])(
  "rejects malformed stored SQLite bytes",
  async (body) => {
    const store = new MemoryStore();
    store.objects.set("db", { etag: '"bad"', body });
    await expect(connect(store)).rejects.toBeInstanceOf(InvalidDatabaseError);
  },
);

it.each([412, 409])("preserves both concurrent writes after a %s conflict", async (status) => {
  const store = new MemoryStore();
  store.conflictStatus = status;
  const a = await connect(store);
  await create(a);
  const b = await connect(store);
  await Promise.all([insert(a, "a"), insert(b, "b")]);
  expect(a.stats().conflicts + b.stats().conflicts).toBe(1);
  await expectRows(await connect(store), ["a", "b"]);
});

it("converges when two instances migrate an empty store", async () => {
  const store = new MemoryStore();
  const [a, b] = await Promise.all([connect(store), connect(store)]);
  await Promise.all([create(a), create(b)]);
  expect(store.puts.slice(0, 2)).toEqual([{ ifNoneMatch: "*" }, { ifNoneMatch: "*" }]);
  await expectRows(await connect(store), []);
});

it("keeps the conflict winner's snapshot after retry exhaustion", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);
  const b = await connect(store, { maxRetries: 0 });
  await insert(a, "winner");
  await expect(insert(b, "discarded")).rejects.toMatchObject({
    attempts: 1,
    lastEtag: a.stats().etag,
  });
  await expectRows(b, ["winner"]);
});

it("rolls back a failed upload when remote ETag is unchanged", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { now: () => 0 });
  await create(client);
  store.beforePut = () => {
    throw new Error("HTTP 500");
  };
  await expect(insert(client, "phantom")).rejects.toThrow("HTTP 500");
  expect(store.heads).toBe(1);
  await expectRows(client, []);
});

it("reconciles and resolves a successful PUT whose response was lost", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { now: () => 42 });
  await create(client);
  store.afterPut = () => {
    throw new Error("timeout");
  };
  vi.spyOn(store, "head").mockRejectedValueOnce(new RateLimitError());
  vi.spyOn(store, "get").mockRejectedValueOnce(new RateLimitError());
  await expect(insert(client, "durable")).resolves.toMatchObject({ changes: 1 });
  expect(client.stats()).toMatchObject({ heads: 2, gets: 3, puts: 2, lastVerifiedAt: 42 });
  await expectRows(client, ["durable"]);
});

it("throws AmbiguousWriteError and forces verification when reconciliation cannot reach S3", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { now: () => 42, maxStalenessMs: 10 });
  await create(client);
  store.afterPut = () => {
    throw new Error("timeout");
  };
  store.beforeHead = () => {
    throw new Error("network down");
  };
  await expect(insert(client, "durable")).rejects.toBeInstanceOf(AmbiguousWriteError);
  expect(client.stats().lastVerifiedAt).toBe(0);
  store.beforeHead = undefined;
  await expectRows(client, ["durable"]);
  expect(client.stats().lastVerifiedAt).toBe(42);
});

it("rolls back a user error without sending a PUT", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);
  await expect(
    client.transact((conn) => {
      conn.run("INSERT INTO entries VALUES ('phantom')");
      throw new Error("callback failed");
    }),
  ).rejects.toThrow("callback failed");
  expect(store.puts).toHaveLength(1);
  await expectRows(client, []);
});

it("batches successful siblings and isolates a failed callback", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);
  const result = await Promise.allSettled([
    insert(client, "a"),
    client.transact((conn) => {
      conn.run("INSERT INTO entries VALUES ('failed')");
      throw new Error("callback failed");
    }),
    insert(client, "b"),
  ]);
  expect(result.map(({ status }) => status)).toEqual(["fulfilled", "rejected", "fulfilled"]);
  expect(store.puts).toHaveLength(2);
  await expectRows(client, ["a", "b"]);
});

it("replays the entire batch including a callback that failed on stale state", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);
  const b = await connect(store, {
    random: () => 0.5,
    sleep: async (ms) => {
      expect(ms).toBe(12.5);
    },
  });
  await insert(a, "remote");
  await Promise.all([
    b.transact((conn) => {
      if (!conn.get("SELECT * FROM entries WHERE value = 'remote'"))
        throw new Error("missing prerequisite");
      conn.run("INSERT INTO entries VALUES ('previously failed')");
    }),
    insert(b, "sibling"),
  ]);
  expect(b.stats()).toMatchObject({ puts: 2, conflicts: 1, batches: 1 });
  await expectRows(b, ["previously failed", "remote", "sibling"]);
});

it("uses one PUT per callback with group commit disabled", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { groupCommit: false });
  await create(client);
  await Promise.all([insert(client, "a"), insert(client, "b")]);
  expect(client.stats()).toMatchObject({ batches: 3, puts: 3 });
});

it("checks lazily, resets the TTL on writes, and coalesces concurrent stale readers", async () => {
  const store = new MemoryStore();
  let clock = 100;
  const client = await connect(store, { now: () => clock, maxStalenessMs: 10 });
  clock = 109;
  await create(client);
  clock = 110;
  await expectRows(client, []);
  expect(store.heads).toBe(0);
  clock = 119;
  const head = gate();
  store.beforeHead = head.pause;
  const reading = Promise.all(Array.from({ length: 10 }, () => rows(client)));
  await head.entered;
  expect(store.heads).toBe(1);
  head.release();
  expect(await reading).toEqual(Array.from({ length: 10 }, () => []));
});

it.each(["revalidate", "swr"] as const)(
  "refreshes a previously booted replica in %s mode",
  async (readMode) => {
    const store = new MemoryStore();
    const a = await connect(store);
    await create(a);
    const b = await connect(store, { readMode, maxStalenessMs: 0 });
    await insert(a, "remote");
    const head = gate();
    store.beforeHead = head.pause;
    const reading = rows(b);
    await head.entered;
    if (readMode === "swr") await expect(reading).resolves.toEqual([]);
    const refresh = b.refresh();
    head.release();
    await expect(refresh).resolves.toMatchObject({ changed: true });
    if (readMode === "revalidate") await expect(reading).resolves.toEqual(["remote"]);
    await expectRows(b, ["remote"]);
  },
);

it("discards a slow refresh download after a concurrent local commit", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);
  const b = await connect(store);
  await insert(a, "remote");
  const download = gate();
  store.afterGet = async () => {
    store.afterGet = undefined;
    await download.pause();
  };
  const refreshing = b.refresh();
  await download.entered;
  await insert(b, "local");
  download.release();
  await expect(refreshing).resolves.toEqual({ changed: false, etag: b.stats().etag });
  await expectRows(b, ["local", "remote"]);
});

it("keeps async readers on their original snapshot through a concurrent write", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);
  const reader = gate();
  const reading = client.read(async (conn) => {
    await reader.pause();
    return conn.all("SELECT value FROM entries");
  });
  await reader.entered;
  await insert(client, "new");
  reader.release();
  await expect(reading).resolves.toEqual([]);
  await expectRows(client, ["new"]);
});

it("skips automatic checks at Infinity but honors an explicit refresh", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);
  const b = await connect(store, { maxStalenessMs: Infinity });
  await insert(a, "remote");
  await expectRows(b, []);
  expect(store.heads).toBe(0);
  await b.refresh();
  await expectRows(b, ["remote"]);
});

it("reapplies initConnection on boot, conflict reload, refresh and failed-upload rollback", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);
  let initialized = 0;
  const b = await connect(store, {
    initConnection: (conn) => {
      initialized++;
      conn.exec("PRAGMA foreign_keys = ON; CREATE TEMP TABLE connection_marker (value)");
    },
  });
  async function check(expectedOpens: number) {
    expect(initialized).toBe(expectedOpens);
    expect(await b.read((conn) => conn.get("PRAGMA foreign_keys"))).toEqual({ foreign_keys: 1 });
    expect(await b.read((conn) => conn.all("SELECT * FROM connection_marker"))).toEqual([]);
  }
  await check(1);
  await insert(a, "external");
  await insert(b, "retried");
  await check(4);
  await insert(a, "refreshed");
  await b.refresh();
  await check(5);
  store.beforePut = () => {
    throw new Error("failure");
  };
  await expect(insert(b, "rolled back")).rejects.toThrow("failure");
  await check(7);
});

it("restores the committed snapshot and avoids uploads past the byte limit", async () => {
  const store = new MemoryStore();
  const client = await connect(store, { maxDatabaseBytes: 8192, sizeWarningPercent: false });
  await create(client);
  await expect(insert(client, "x".repeat(16_000))).rejects.toBeInstanceOf(DatabaseTooLargeError);
  expect(store.puts).toHaveLength(1);
  await expectRows(client, []);
  await expect(connect(store, { maxDatabaseBytes: 1 })).rejects.toBeInstanceOf(
    DatabaseTooLargeError,
  );
});

it.each([0, -1, NaN, -Infinity, 1.5, Number.MAX_SAFE_INTEGER + 1])(
  "rejects maxDatabaseBytes %s",
  async (maxDatabaseBytes) => {
    await expect(connect(new MemoryStore(), { maxDatabaseBytes })).rejects.toBeInstanceOf(
      ConfigurationError,
    );
  },
);

it.each([0, 100, -1, NaN, Infinity])(
  "rejects sizeWarningPercent %s",
  async (sizeWarningPercent) => {
    await expect(connect(new MemoryStore(), { sizeWarningPercent })).rejects.toBeInstanceOf(
      ConfigurationError,
    );
  },
);

it("loads, refreshes, and commits large snapshots with an uncapped GET and no warnings", async () => {
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const store = new MemoryStore();
  const writer = await connect(store, { maxDatabaseBytes: 128 * 1024 });
  await create(writer);
  const largeValue = "x".repeat(32_000);
  await insert(writer, largeValue);
  await expect(connect(store, { maxDatabaseBytes: 8192 })).rejects.toBeInstanceOf(
    DatabaseTooLargeError,
  );

  const get = vi.spyOn(store, "get");
  const onEvent = vi.fn<(event: PuddleEvent) => void>();
  const client = await connect(store, { maxDatabaseBytes: Infinity, onEvent });
  await expectRows(client, [largeValue]);
  await insert(writer, "remote");
  expect(await client.refresh()).toMatchObject({ changed: true });
  expect(get.mock.calls).toEqual([["db"], ["db"]]);
  await insert(client, "local");
  await expectRows(client, ["local", "remote", largeValue]);
  expect(onEvent).not.toHaveBeenCalledWith(expect.objectContaining({ type: "sizeWarning" }));
  expect(warn).not.toHaveBeenCalled();
});

it.each(
  ["open", "refresh", "commit"].flatMap((phase) => [
    { phase, disk: false },
    { phase, disk: true },
  ]),
)(
  "warns once when $phase first reaches the default threshold (disk: $disk)",
  async ({ phase, disk }) => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const store = new MemoryStore();
    const writer = await connect(store);
    const onEvent = vi.fn<(event: PuddleEvent) => void>();
    if (phase === "open") await create(writer);
    const client = await connect(store, { disk, maxDatabaseBytes: 10_240, onEvent });

    if (phase !== "open") {
      expect(warn).not.toHaveBeenCalled();
      expect(onEvent).not.toHaveBeenCalled();
    }
    if (phase === "refresh") {
      await create(writer);
      expect(await client.refresh()).toMatchObject({ changed: true });
    }
    if (phase === "commit") await create(client);
    expect(onEvent).toHaveBeenCalledWith({
      type: "sizeWarning",
      byteLength: 8192,
      maxDatabaseBytes: 10_240,
      percent: 80,
    });
    expect(warn).toHaveBeenCalledWith(
      expect.stringMatching(/db.*8192.*10240.*maxDatabaseBytes.*Infinity/),
    );

    await writer.refresh();
    await insert(writer, "remote");
    await client.refresh();
    await insert(client, "local");
    expect(onEvent.mock.calls.filter(([event]) => event.type === "sizeWarning")).toHaveLength(1);
    expect(warn).toHaveBeenCalledTimes(1);
  },
);

it("disables both warning deliveries with sizeWarningPercent false", async () => {
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const onEvent = vi.fn<(event: PuddleEvent) => void>();
  const client = await connect(new MemoryStore(), {
    maxDatabaseBytes: 8192,
    sizeWarningPercent: false,
    onEvent,
  });
  await create(client);
  expect(onEvent).not.toHaveBeenCalledWith(expect.objectContaining({ type: "sizeWarning" }));
  expect(warn).not.toHaveBeenCalled();
});

it("uses a fractional threshold and emits the actual percentage with logging disabled", async () => {
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const onEvent = vi.fn<(event: PuddleEvent) => void>();
  const client = await connect(new MemoryStore(), {
    maxDatabaseBytes: 16_384,
    sizeWarningPercent: 49.5,
    logSizeWarnings: false,
    onEvent,
  });
  await create(client);
  expect(onEvent).toHaveBeenCalledWith({
    type: "sizeWarning",
    byteLength: 8192,
    maxDatabaseBytes: 16_384,
    percent: 50,
  });
  expect(warn).not.toHaveBeenCalled();
});

it.each(["ifMatch", "ifNoneMatch"] as const)(
  "detects ignored %s and removes the probe",
  async (ignore) => {
    const store = new MemoryStore();
    store.ignore = ignore;
    await expect(connect(store, { verifyConditionalWrites: true })).rejects.toBeInstanceOf(
      ConditionalWriteUnsupportedError,
    );
    expect(store.objects.size).toBe(0);
  },
);

it("verifies both conditions on a compliant store and removes the probe", async () => {
  const store = new MemoryStore();
  await connect(store, { verifyConditionalWrites: true });
  expect(store.puts).toHaveLength(3);
  expect(store.objects.size).toBe(0);
});

it("drains accepted writes on close and rejects subsequent operations", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);
  const putting = gate();
  store.beforePut = putting.pause;
  const written = insert(client, "pending");
  await putting.entered;
  const closing = client.close();
  expect(client.close()).toBe(closing);
  await expect(rows(client)).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(insert(client, "late")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(client.refresh()).rejects.toBeInstanceOf(DatabaseClosedError);
  putting.release();
  await Promise.all([written, closing]);
  await expectRows(await connect(store), ["pending"]);
  await expect(client.all("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(client.get("SELECT 1")).rejects.toBeInstanceOf(DatabaseClosedError);
  await expect(client.run("INSERT INTO entries VALUES (?)", ["late"])).rejects.toBeInstanceOf(
    DatabaseClosedError,
  );
  await expect(client.exec("DELETE FROM entries")).rejects.toBeInstanceOf(DatabaseClosedError);
});

it("serves committed rows during a pending PUT and ignores observer errors", async () => {
  const store = new MemoryStore();
  const client = await connect(store, {
    onEvent: () => {
      throw new Error("observer");
    },
  });
  await create(client);
  const putting = gate();
  store.beforePut = putting.pause;
  const write = insert(client, "pending");
  await putting.entered;
  await expectRows(client, []);
  putting.release();
  await write;
  await expectRows(client, ["pending"]);
});

it("emits byteLength, batchSize, attempts, changed, and durationMs on commit and refresh events", async () => {
  const store = new MemoryStore();
  const events: PuddleEvent[] = [];
  let clock = 1_000;
  const a = await connect(store, {
    now: () => clock,
    onEvent: (event) => events.push(event),
  });
  await create(a);
  const b = await connect(store, { now: () => clock });
  await insert(b, "from-b");

  clock = 1_050;
  await insert(a, "from-a");
  clock = 1_100;
  await a.refresh();

  const commits = events.filter(
    (event): event is Extract<PuddleEvent, { type: "commit" }> => event.type === "commit",
  );
  const conflictCommit = commits.at(-1)!;
  expect(conflictCommit).toMatchObject({
    batchSize: 1,
    attempts: 2,
    durationMs: 0,
  });
  expect(conflictCommit.byteLength).toBeGreaterThan(0);

  const refreshes = events.filter(
    (event): event is Extract<PuddleEvent, { type: "refresh" }> => event.type === "refresh",
  );
  expect(refreshes.at(-1)).toMatchObject({
    changed: false,
    durationMs: 0,
  });
  expect(refreshes.at(-1)!.byteLength).toBe(conflictCommit.byteLength);
});

it("retries rate-limited PUTs with equal-jitter backoff, Retry-After floor, no HEAD reconciliation, and no callback replay", async () => {
  const store = new MemoryStore();
  let clock = 1_000;
  const sleeps: number[] = [];
  const events: PuddleEvent[] = [];
  const client = await connect(store, {
    now: () => clock,
    random: () => 0.5,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
    },
    onEvent: (event) => events.push(event),
  });
  await create(client);

  let remainingRateLimits = 3;
  store.beforePut = () => {
    if (remainingRateLimits === 3) {
      remainingRateLimits--;
      throw new RateLimitError();
    }
    if (remainingRateLimits === 2) {
      remainingRateLimits--;
      throw new RateLimitError(undefined, { retryAfterMs: 1_200 });
    }
    if (remainingRateLimits === 1) {
      remainingRateLimits--;
      throw new RateLimitError(undefined, { retryAfterMs: 100 });
    }
  };

  let callbackRuns = 0;
  await client.transact((conn) => {
    callbackRuns++;
    conn.run("INSERT INTO entries VALUES (?)", ["saved"]);
  });

  // Equal jitter at random=0.5: 0.75 * base * 2^(attempt-1) => 375, max(750, 1200)=1200, max(1500, 100)=1500
  expect(sleeps).toEqual([375, 1_200, 1_500]);
  expect(callbackRuns).toBe(1);
  expect(store.heads).toBe(0);
  expect(client.stats()).toMatchObject({
    puts: 5,
    heads: 0,
    conflicts: 0,
    rateLimits: 3,
    rollbacks: 0,
  });
  expect(events.filter((event) => event.type === "rateLimit")).toEqual([
    { type: "rateLimit", attempt: 1, delayMs: 375, retryAfterMs: undefined },
    { type: "rateLimit", attempt: 2, delayMs: 1_200, retryAfterMs: 1_200 },
    { type: "rateLimit", attempt: 3, delayMs: 1_500, retryAfterMs: 100 },
  ]);
  const commit = events.filter((event) => event.type === "commit").at(-1);
  expect(commit).toMatchObject({ attempts: 4, batchSize: 1, durationMs: 3_075 });
  await expectRows(await connect(store), ["saved"]);
});

it("coalesces writes queued during rate-limit backoff when groupCommit is enabled, and replays the combined batch on subsequent 412", async () => {
  const store = new MemoryStore();
  const a = await connect(store);
  await create(a);

  const sleeping = gate();
  let backoffStarted = false;
  const b = await connect(store, {
    random: () => 0.5,
    sleep: async () => {
      if (!backoffStarted) {
        backoffStarted = true;
        await sleeping.pause();
      }
    },
  });

  let rateLimitOnce = true;
  store.beforePut = () => {
    if (rateLimitOnce) {
      rateLimitOnce = false;
      throw new RateLimitError();
    }
  };

  let firstRuns = 0;
  let secondRuns = 0;
  const first = b.transact((conn) => {
    firstRuns++;
    conn.run("INSERT INTO entries VALUES (?)", ["first"]);
    return "first-ok";
  });

  await Promise.race([sleeping.entered, first]);
  const second = b.transact((conn) => {
    secondRuns++;
    conn.run("INSERT INTO entries VALUES (?)", ["second"]);
    return "second-ok";
  });
  // Another replica commits while b is sleeping on rate-limit backoff.
  await insert(a, "remote");
  sleeping.release();

  await expect(Promise.all([first, second])).resolves.toEqual(["first-ok", "second-ok"]);
  // First ran initially + once on 412 replay; second ran on coalesce + once on 412 replay.
  expect(firstRuns).toBe(2);
  expect(secondRuns).toBe(2);
  expect(b.stats()).toMatchObject({ batches: 1, rateLimits: 1, conflicts: 1, puts: 3 });
  await expectRows(await connect(store), ["first", "remote", "second"]);
});

it("does not coalesce queued writes during rate-limit backoff when groupCommit is disabled", async () => {
  const store = new MemoryStore();
  const sleeping = gate();
  let backoffStarted = false;
  const client = await connect(store, {
    groupCommit: false,
    sleep: async () => {
      if (!backoffStarted) {
        backoffStarted = true;
        await sleeping.pause();
      }
    },
  });
  await create(client);

  let rateLimitOnce = true;
  store.beforePut = () => {
    if (rateLimitOnce) {
      rateLimitOnce = false;
      throw new RateLimitError();
    }
  };

  const first = insert(client, "first");
  await Promise.race([sleeping.entered, first]);
  const second = insert(client, "second");
  sleeping.release();

  await Promise.all([first, second]);
  expect(client.stats()).toMatchObject({ batches: 3, rateLimits: 1, puts: 4 });
  await expectRows(client, ["first", "second"]);
});

it("enforces writeRetry false, maxRetries, maxWaitMs, and Retry-After exceeding remaining budget", async () => {
  const store = new MemoryStore();
  let clock = 0;
  const sleeps: number[] = [];
  const disabled = await connect(store, { writeRetry: false });
  await create(disabled);
  store.beforePut = () => {
    throw new RateLimitError(undefined, { retryAfterMs: 500 });
  };
  await expect(insert(disabled, "disabled")).rejects.toMatchObject({
    code: "RATE_LIMIT",
    attempts: 1,
    retryAfterMs: 500,
  });
  expect(store.heads).toBe(0);
  await expectRows(disabled, []);

  // Bound by maxRetries
  store.beforePut = undefined;
  const retryCapped = await connect(store, {
    now: () => clock,
    random: () => 0,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
    },
    writeRetry: { maxRetries: 2, baseDelayMs: 500, maxDelayMs: 4_000, maxWaitMs: 10_000 },
  });
  store.beforePut = () => {
    throw new RateLimitError();
  };
  await expect(insert(retryCapped, "capped")).rejects.toMatchObject({
    code: "RATE_LIMIT",
    attempts: 3,
  });
  expect(sleeps).toEqual([250, 500]);
  expect(retryCapped.stats()).toMatchObject({ rateLimits: 3, rollbacks: 1 });

  // Bound by maxWaitMs (clamps sleep and stops when budget runs out)
  clock = 0;
  sleeps.length = 0;
  store.beforePut = undefined;
  const lagCapped = await connect(store, {
    now: () => clock,
    random: () => 1,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
    },
    writeRetry: { maxRetries: 5, baseDelayMs: 500, maxDelayMs: 4_000, maxWaitMs: 900 },
  });
  store.beforePut = () => {
    throw new RateLimitError();
  };
  await expect(insert(lagCapped, "lag")).rejects.toMatchObject({
    code: "RATE_LIMIT",
    attempts: 3,
  });
  expect(sleeps).toEqual([500, 400]);

  // Immediate failure when Retry-After exceeds remaining maxWaitMs
  clock = 0;
  sleeps.length = 0;
  store.beforePut = () => {
    throw new RateLimitError(undefined, { retryAfterMs: 1_500 });
  };
  await expect(insert(lagCapped, "too-long")).rejects.toMatchObject({
    code: "RATE_LIMIT",
    attempts: 1,
    retryAfterMs: 1_500,
  });
  expect(sleeps).toEqual([]);
});

it("rejects the batch with DatabaseTooLargeError if a coalesced write exceeds maxDatabaseBytes", async () => {
  const store = new MemoryStore();
  const sleeping = gate();
  let backoffStarted = false;
  const client = await connect(store, {
    maxDatabaseBytes: 8192,
    sizeWarningPercent: false,
    sleep: async () => {
      if (!backoffStarted) {
        backoffStarted = true;
        await sleeping.pause();
      }
    },
  });
  await create(client);

  let rateLimitOnce = true;
  store.beforePut = () => {
    if (rateLimitOnce) {
      rateLimitOnce = false;
      throw new RateLimitError();
    }
  };

  const first = insert(client, "small");
  await Promise.race([sleeping.entered, first]);
  const second = insert(client, "x".repeat(16_000));
  sleeping.release();

  const settled = await Promise.allSettled([first, second]);
  expect(settled[0].status).toBe("rejected");
  expect(settled[1].status).toBe("rejected");
  expect((settled[0] as PromiseRejectedResult).reason).toBeInstanceOf(DatabaseTooLargeError);
  expect((settled[1] as PromiseRejectedResult).reason).toBeInstanceOf(DatabaseTooLargeError);
  await expectRows(client, []);
});

it.each([
  { maxRetries: -1 },
  { maxRetries: 1.5 },
  { maxRetries: Infinity },
  { baseDelayMs: -1 },
  { baseDelayMs: NaN },
  { baseDelayMs: Infinity },
  { maxDelayMs: -1 },
  { maxDelayMs: NaN },
  { maxWaitMs: -1 },
  { maxWaitMs: NaN },
])("rejects invalid writeRetry option %o", async (writeRetry) => {
  await expect(connect(new MemoryStore(), { writeRetry })).rejects.toBeInstanceOf(
    ConfigurationError,
  );
});

it("reconciles unchanged ETag and retries TransientStoreError writes with coalescing and budget caps", async () => {
  const store = new MemoryStore();
  let clock = 0;
  const sleeps: number[] = [];
  const sleeping = gate();
  let paused = false;
  const client = await connect(store, {
    now: () => clock,
    random: () => 0,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
      if (!paused) {
        paused = true;
        await sleeping.pause();
      }
    },
  });
  await create(client);

  let failOnce = true;
  store.beforePut = () => {
    if (failOnce) {
      failOnce = false;
      throw new TransientStoreError("HTTP 503", { retryAfterMs: 800 });
    }
  };

  const first = insert(client, "first");
  await Promise.race([sleeping.entered, first]);
  const second = insert(client, "second");
  sleeping.release();

  await Promise.all([first, second]);
  expect(sleeps).toEqual([800]);
  expect(store.heads).toBe(1);
  expect(client.stats()).toMatchObject({ puts: 3, heads: 1, rateLimits: 0, rollbacks: 0 });
  await expectRows(client, ["first", "second"]);

  // Exhausting write retries on persistent TransientStoreError rolls back and surfaces attempts
  store.beforePut = () => {
    throw new TransientStoreError("HTTP 503", { retryAfterMs: 100 });
  };
  await expect(insert(client, "never")).rejects.toMatchObject({
    code: "TRANSIENT_STORE",
    attempts: 5,
    retryAfterMs: 100,
  });
  await expectRows(client, ["first", "second"]);
});

it("promotes silently committed TransientStoreError writes and throws AmbiguousWriteError when remote diverged", async () => {
  const store = new MemoryStore();
  const sleeps: number[] = [];
  const client = await connect(store, {
    sleep: async (ms) => {
      sleeps.push(ms);
    },
  });
  await create(client);

  // Silent commit before transient transport drop -> reconcile & promote without retrying PUT
  store.afterPut = () => {
    throw new TransientStoreError("socket closed");
  };
  await expect(insert(client, "promoted")).resolves.toMatchObject({ changes: 1 });
  expect(sleeps).toEqual([]);
  expect(client.stats()).toMatchObject({ puts: 2, heads: 1 });
  await expectRows(client, ["promoted"]);

  // Diverged remote ETag with different bytes -> AmbiguousWriteError, no PUT retry
  store.afterPut = undefined;
  const peer = await connect(store);
  store.beforePut = () => {
    // Simulate a concurrent write landing before our HEAD reconciliation
    store.beforePut = undefined;
    throw new TransientStoreError("socket reset");
  };
  const origHead = store.head.bind(store);
  let raceOnce = true;
  vi.spyOn(store, "head").mockImplementation(async (key) => {
    if (raceOnce) {
      raceOnce = false;
      await insert(peer, "concurrent");
    }
    return origHead(key);
  });
  await expect(insert(client, "ambiguous")).rejects.toBeInstanceOf(AmbiguousWriteError);
  expect(sleeps).toEqual([]);
  await expectRows(client, ["concurrent", "promoted"]);
});

it("honors Retry-After on boot and keeps read throttles out of write telemetry", async () => {
  const store = new MemoryStore();
  const get = vi
    .spyOn(store, "get")
    .mockRejectedValueOnce(new RateLimitError(undefined, { retryAfterMs: 1_200 }));
  const sleep = vi.fn(async () => {});
  const onEvent = vi.fn();
  const client = await connect(store, { sleep, onEvent, writeRetry: false });
  expect(sleep.mock.calls).toEqual([[1_200]]);
  expect(get).toHaveBeenCalledTimes(2);
  expect(client.stats()).toMatchObject({ gets: 2, rateLimits: 0 });
  expect(onEvent).not.toHaveBeenCalled();
});

it.each([
  [false, 1],
  [{ maxRetries: 1 }, 2],
  [{ maxWaitMs: 999 }, 1],
] as const)("bounds retries for readRetry=%o", async (readRetry, attempts) => {
  const store = new MemoryStore();
  const error = new RateLimitError(undefined, { retryAfterMs: 1_000 });
  const get = vi.spyOn(store, "get").mockRejectedValue(error);
  await expect(connect(store, { readRetry })).rejects.toBe(error);
  expect(get).toHaveBeenCalledTimes(attempts);
});

it.each([
  new DatabaseTooLargeError(2, 1),
  new ConditionalWriteUnsupportedError("missing version"),
  new ConfigurationError("invalid credentials"),
  new InvalidDatabaseError(),
])("fails immediately on %s", async (error) => {
  const store = new MemoryStore();
  const get = vi.spyOn(store, "get").mockRejectedValue(error);
  await expect(connect(store)).rejects.toBe(error);
  expect(get).toHaveBeenCalledTimes(1);
});

it.each(["revalidate", "swr"] as const)("retries stale reads in %s mode", async (readMode) => {
  const store = new MemoryStore();
  const writer = await connect(store);
  await create(writer);
  const reader = await connect(store, { readMode, maxStalenessMs: 0 });
  await insert(writer, "remote");
  vi.spyOn(store, "head").mockRejectedValueOnce(new RateLimitError());
  vi.spyOn(store, "get").mockRejectedValueOnce(new RateLimitError());

  await expectRows(reader, readMode === "swr" ? [] : ["remote"]);
  if (readMode === "swr") await reader.refresh();
  expect(reader.stats()).toMatchObject({ heads: 2, gets: 3 });
  await expectRows(reader, ["remote"]);
});
