import { expect } from "vitest";
import { ConflictError, type ObjectStore, type PutCondition, type StoredObject } from "./index.js";
import { open as openNode } from "./node.js";

export function gate() {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  return {
    entered: entered.promise,
    release: () => release.resolve(),
    pause: async () => {
      entered.resolve();
      await release.promise;
    },
  };
}

export class MemoryStore implements ObjectStore {
  objects = new Map<string, StoredObject>();
  puts: PutCondition[] = [];
  heads = 0;
  version = 0;
  beforeHead?: () => Promise<void>;
  afterGet?: () => Promise<void>;
  beforePut?: () => void | Promise<void>;
  afterPut?: () => void;
  ignore?: keyof { ifMatch: string; ifNoneMatch: string };
  conflictStatus = 412;

  async head(key: string) {
    this.heads++;
    await this.beforeHead?.();
    const object = this.objects.get(key);
    return object ? { etag: object.etag, size: object.body.length } : null;
  }

  async get(key: string) {
    const object = this.objects.get(key);
    await this.afterGet?.();
    return object ? { ...object, body: object.body.slice() } : null;
  }

  async put(key: string, body: Uint8Array, condition: PutCondition) {
    this.puts.push(condition);
    await this.beforePut?.();
    const current = this.objects.get(key);
    if (
      ("ifMatch" in condition &&
        this.ignore !== "ifMatch" &&
        condition.ifMatch !== current?.etag) ||
      ("ifNoneMatch" in condition && this.ignore !== "ifNoneMatch" && current)
    ) {
      throw new ConflictError("Conditional write failed", { cause: this.conflictStatus });
    }
    const etag = `"${++this.version}"`;
    this.objects.set(key, { body: body.slice(), etag });
    this.afterPut?.();
    return { etag };
  }

  async delete(key: string) {
    this.objects.delete(key);
  }
}

export function open(
  store: MemoryStore,
  options: Partial<Omit<Parameters<typeof openNode>[0], "store" | "s3" | "gcs">> = {},
) {
  return openNode({
    store,
    key: "db",
    now: () => 100_000,
    sleep: async () => {},
    ...options,
  });
}

export type Client = Awaited<ReturnType<typeof open>>;

export const create = (client: Client) =>
  client.transact((conn) => conn.exec("CREATE TABLE IF NOT EXISTS entries (value TEXT)"));
export const insert = (client: Client, value: string) =>
  client.transact((conn) => conn.run("INSERT INTO entries VALUES (?)", [value]));
export const rows = (client: Client) =>
  client.read((conn) => conn.all("SELECT value FROM entries ORDER BY value", [], true).flat());
export const expectRows = async (client: Client, values: string[]) =>
  expect(await rows(client)).toEqual(values);
