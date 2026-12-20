import { expect, it } from "vitest";
import { cachedReads, readOnly, singleWriter, openPuddle, createPuddleBucket } from "./index.js";
import { open, drizzle, createBucket } from "./node.js";
import * as node from "./node.js";
import type * as bun from "./bun.js";
import * as better from "./better-sqlite3.js";
import type { ObjectStore } from "./store.js";
import type { LocalSqliteEngine } from "./engine.js";

function typeChecks() {
  const store = null as unknown as ObjectStore;
  const engine = null as unknown as LocalSqliteEngine;
  for (const config of [singleWriter(), cachedReads(), readOnly()]) {
    void open({ store, key: "test", ...config });
    void openPuddle({ store, engine, key: "test", ...config });
    void drizzle({ store, key: "test", ...config });
    createBucket({ store, ...config });
    createPuddleBucket({ store, engine, ...config });
  }
  // @ts-expect-error read-only and deferred writes are mutually exclusive
  void open({ store, key: "test", ...singleWriter(), ...readOnly() });
  // @ts-expect-error read-only and deferred writes are mutually exclusive
  void open({ store, key: "test", ...readOnly(), ...singleWriter() });
  (null as unknown as typeof bun).singleWriter();
  (null as unknown as typeof bun).cachedReads();
  (null as unknown as typeof bun).readOnly();
  better.singleWriter();
  better.cachedReads();
  better.readOnly();
}
void typeChecks;
it("exports workload builders from runtime entry points", () => {
  expect(node.singleWriter).toBe(singleWriter);
  expect(node.cachedReads).toBe(cachedReads);
  expect(node.readOnly).toBe(readOnly);
  expect(better.singleWriter).toBe(singleWriter);
  expect(better.cachedReads).toBe(cachedReads);
  expect(better.readOnly).toBe(readOnly);
});
