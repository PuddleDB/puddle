import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, beforeEach, expect, it } from "vitest";
import {
  AmbiguousWriteError,
  ConfigurationError,
  DatabaseTooLargeError,
  InvalidDatabaseError,
  openPuddle,
} from "./index.js";
import { nodeSqliteEngine } from "./node.js";
import {
  create,
  expectRows,
  gate,
  insert,
  MemoryStore,
  open,
  type Client,
} from "./test-fixtures.js";

let dir: string;
const clients: Client[] = [];

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "puddle-test-"));
});

afterEach(async () => {
  try {
    await Promise.all(clients.splice(0).map((client) => client.close()));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

const connect: typeof open = async (store, options) => {
  const client = await open(store, { maxStalenessMs: Infinity, disk: { dir }, ...options });
  clients.push(client);
  return client;
};

it("boots clients from a self-contained WAL snapshot and owns separate directories", async () => {
  const store = new MemoryStore();
  const writer = await connect(store, {
    initConnection: (conn) => conn.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0"),
  });
  await create(writer);
  await insert(writer, "saved");
  expect(writer.stats().byteLength).toBe(store.objects.get("db")!.body.byteLength);
  await expectRows(await connect(store), ["saved"]);
  await expectRows(await connect(store, { disk: false }), ["saved"]);
  expect(readdirSync(dir)).toHaveLength(2);
  await writer.close();
  expect(readdirSync(dir)).toHaveLength(1);
});

it("retains a retired disk snapshot until its last reader finishes", async () => {
  const store = new MemoryStore();
  const client = await connect(store, {
    initConnection: (conn) => conn.exec("PRAGMA journal_mode = WAL"),
  });
  await create(client);
  const [workspace] = readdirSync(dir);
  const files = () => readdirSync(join(dir, workspace));
  const [initial] = files();
  const readGate = gate();
  const putGate = gate();
  const reading = client.read(async (conn) => {
    await readGate.pause();
    return conn.all("SELECT value FROM entries");
  });
  await readGate.entered;
  store.beforePut = putGate.pause;
  const writing = insert(client, "new");
  try {
    await putGate.entered;
    await expectRows(client, []);
    expect(files()).toHaveLength(2);
    putGate.release();
    await writing;
    expect(files()).toContain(initial);
    expect(readdirSync(join(dir, workspace, initial))).toContain("local.db-wal");
    await expectRows(client, ["new"]);
  } finally {
    putGate.release();
    readGate.release();
    await Promise.allSettled([reading, writing]);
  }
  expect(await reading).toEqual([]);
  expect(files()).toHaveLength(1);
  expect(files()).not.toContain(initial);
  await client.close();
  expect(readdirSync(dir)).toEqual([]);
});

it.each([412, 409])("cleans up staging files when replaying a %s conflict", async (status) => {
  const store = new MemoryStore();
  store.conflictStatus = status;
  const winner = await connect(store, { disk: false });
  await create(winner);
  const client = await connect(store);
  await insert(winner, "winner");
  await insert(client, "replayed");
  await expectRows(client, ["replayed", "winner"]);
  expect(client.stats().conflicts).toBe(1);
  const [workspace] = readdirSync(dir);
  expect(readdirSync(join(dir, workspace))).toHaveLength(1);
});

it("enforces the snapshot size cap and removes failed staging and boot files", async () => {
  const store = new MemoryStore();
  await expect(
    connect(store, {
      initConnection(conn) {
        conn.exec("PRAGMA journal_mode = WAL");
        throw new Error("init failed");
      },
    }),
  ).rejects.toThrow("init failed");
  store.objects.set("db", {
    etag: '"invalid"',
    body: new TextEncoder().encode("SQLite format 3\0".padEnd(512, "x")),
  });
  await expect(connect(store)).rejects.toBeInstanceOf(InvalidDatabaseError);
  store.objects.delete("db");
  expect(readdirSync(dir)).toEqual([]);

  const client = await connect(store, { maxDatabaseBytes: 8192 });
  await create(client);
  await expect(
    client.transact((conn) => conn.exec("INSERT INTO entries VALUES (zeroblob(10000))")),
  ).rejects.toBeInstanceOf(DatabaseTooLargeError);
  await expectRows(client, []);
  expect(store.puts).toHaveLength(1);

  await expect(connect(store, { maxDatabaseBytes: 1 })).rejects.toBeInstanceOf(
    DatabaseTooLargeError,
  );
  const [workspace] = readdirSync(dir);
  expect(readdirSync(dir)).toHaveLength(1);
  expect(readdirSync(join(dir, workspace))).toHaveLength(1);
});

it("validates disk options before opening a snapshot", async () => {
  const store = new MemoryStore();
  await expect(connect(store, { disk: { dir: "" } })).rejects.toBeInstanceOf(ConfigurationError);
  await expect(
    openPuddle({ store, key: "db", disk: { dir }, engine: { open: nodeSqliteEngine.open } }),
  ).rejects.toBeInstanceOf(ConfigurationError);
  expect(readdirSync(dir)).toEqual([]);
});

it("uses the OS temp directory for disk: true and removes it on close", async () => {
  const client = await connect(new MemoryStore(), { disk: true });
  const path = await client.read((conn) => {
    const result = conn.get("PRAGMA database_list", [], true) as [number, string, string];
    return result[2];
  });
  const workspace = dirname(dirname(path));
  expect(dirname(workspace)).toBe(tmpdir());
  expect(existsSync(path)).toBe(true);
  await client.close();
  expect(existsSync(workspace)).toBe(false);
});

it("reconciles a lost PUT response and refreshes after an ambiguous write", async () => {
  const store = new MemoryStore();
  const client = await connect(store);
  await create(client);
  store.afterPut = () => {
    throw new Error("response lost");
  };
  await insert(client, "confirmed");
  await expectRows(client, ["confirmed"]);

  store.beforeHead = async () => {
    throw new Error("HEAD unavailable");
  };
  await expect(insert(client, "ambiguous")).rejects.toBeInstanceOf(AmbiguousWriteError);
  await expectRows(client, ["confirmed"]);
  store.beforeHead = undefined;
  await expect(client.refresh()).resolves.toMatchObject({ changed: true });
  await expectRows(client, ["ambiguous", "confirmed"]);
  const [workspace] = readdirSync(dir);
  expect(readdirSync(join(dir, workspace))).toHaveLength(1);
});
