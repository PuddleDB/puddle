import { describe, expect, it } from "vitest";
import { open, createBucket } from "./node.js";
import { ConfigurationError } from "./errors.js";
import { MemoryStore, create, insert, rows } from "./test-fixtures.js";
import { cachedReads, readOnly, singleWriter } from "./workload.js";

describe("workload builders", () => {
  it("merges single-writer defaults without losing explicit values", () => {
    expect(singleWriter()).toEqual({
      maxStalenessMs: Infinity,
      deferredWrites: {
        flushIntervalMs: 1000,
        lease: { ttlMs: 30000, acquireTimeoutMs: 10000, safetyFactor: 0.8 },
      },
    });
    expect(
      singleWriter({ flushIntervalMs: null, lease: { acquireTimeoutMs: 20000, ttlMs: undefined } }),
    ).toEqual({
      maxStalenessMs: Infinity,
      deferredWrites: {
        flushIntervalMs: null,
        lease: { ttlMs: 30000, acquireTimeoutMs: 20000, safetyFactor: 0.8 },
      },
    });
    const onConflict = () => {};
    expect(singleWriter({ lease: false, onConflict }).deferredWrites).toEqual({
      flushIntervalMs: 1000,
      lease: false,
      onConflict,
    });
  });
  it("applies cached and read-only options", () => {
    expect(cachedReads({ maxStalenessMs: undefined, readMode: undefined })).toEqual({
      maxStalenessMs: 15000,
      readMode: "revalidate",
    });
    expect(cachedReads({ maxStalenessMs: 2, readMode: "swr" })).toEqual({
      maxStalenessMs: 2,
      readMode: "swr",
    });
    expect(readOnly()).toEqual({ readOnly: true });
    expect(readOnly({ maxStalenessMs: 2, readMode: "swr" })).toEqual({
      readOnly: true,
      maxStalenessMs: 2,
      readMode: "swr",
    });
  });
});

it("opens clients with workload settings and flushes deferred writes", async () => {
  const store = new MemoryStore();
  const writer = await open({ store, key: "client", ...singleWriter({ flushIntervalMs: null }) });
  await create(writer);
  await insert(writer, "buffered");
  expect(store.puts).toHaveLength(1);
  await writer.flush();
  expect(store.puts).toHaveLength(2);
  await writer.close();
  const cached = await open({ store, key: "client", ...cachedReads() });
  expect(await rows(cached)).toEqual(["buffered"]);
  await cached.close();
  const reader = await open({ store, key: "client", ...readOnly() });
  expect(await rows(reader)).toEqual(["buffered"]);
  expect(() => reader.transact(() => {})).toThrow(ConfigurationError);
  await reader.close();
});

it("opens and closes a bucket with single-writer settings", async () => {
  const store = new MemoryStore();
  const bucket = createBucket({ store, ...singleWriter() });
  await bucket.transact("bucket", (conn) => conn.exec("CREATE TABLE entries (value TEXT)"));
  await bucket.transact("bucket", (conn) => conn.run("INSERT INTO entries VALUES (?)", ["bucket"]));
  await bucket.close();
  const reader = await open({ store, key: "bucket", ...readOnly() });
  expect(await rows(reader)).toEqual(["bucket"]);
  await reader.close();
});
