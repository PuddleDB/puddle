import assert from "node:assert/strict";
import { sql } from "drizzle-orm";
import { ConflictError } from "../dist/index.js";
import { drizzle, open } from "../dist/bun.js";

function createMemoryStore() {
  const objects = new Map();
  let seq = 0;
  return {
    async get(key) {
      const entry = objects.get(key);
      if (!entry) return null;
      return { body: new Uint8Array(entry.body), etag: entry.etag };
    },
    async head(key) {
      const entry = objects.get(key);
      return entry ? { etag: entry.etag, size: entry.body.byteLength } : null;
    },
    async put(key, body, condition) {
      const existing = objects.get(key);
      if ("ifNoneMatch" in condition) {
        if (existing) {
          throw new ConflictError("Precondition failed", { attempts: 1, lastEtag: existing.etag });
        }
      } else if (!existing || existing.etag !== condition.ifMatch) {
        throw new ConflictError("Precondition failed", {
          attempts: 1,
          lastEtag: existing?.etag ?? null,
        });
      }
      const etag = `"v${++seq}"`;
      objects.set(key, { body: new Uint8Array(body), etag });
      return { etag };
    },
    async delete(key) {
      objects.delete(key);
    },
  };
}

const store = createMemoryStore();
const client = await open({ store, key: "bun-smoke.db" });
try {
  await client.transact((conn) => {
    conn.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
    conn.run("INSERT INTO items (name) VALUES (?)", ["from-bun"]);
  });
  const rows = await client.all("SELECT name FROM items");
  assert.equal(await client.get("SELECT name FROM items WHERE name = ?", ["missing"]), undefined);
  assert.deepEqual(
    rows.map((r) => r.name),
    ["from-bun"],
  );
} finally {
  await client.close();
}

const { db, close } = await drizzle({ store, key: "bun-smoke.db" });
try {
  const rows = await db.all(sql`SELECT name FROM items`);
  assert.deepEqual(
    rows.map((r) => r.name),
    ["from-bun"],
  );
} finally {
  await close();
}

console.log("Verified Bun runtime smoke test for @puddledb/puddle/bun");
