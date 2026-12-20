import { openPuddle, type PuddleClient, type PuddleOptions, type PuddleStats } from "./core.js";
import type { LocalSqliteConnection } from "./engine.js";
import { ConfigurationError, DatabaseClosedError } from "./errors.js";
import { createGcsObjectStore } from "./gcs.js";
import { assertReadOnlySql, rejectReadOnly } from "./sql-classify.js";
import { createS3ObjectStore } from "./store.js";

type Without<T, K extends PropertyKey> = T extends unknown ? Omit<T, K> : never;

/** Supply exactly one of `store`, `s3`, or `gcs`. */
export type PuddleBucketOptions = Without<PuddleOptions, "key" | "verifyConditionalWrites"> & {
  /** Maximum number of cached clients. Defaults to 64. Set to Infinity to disable this limit. */
  maxClients?: number;
  /** Total current snapshot bytes allowed in the cache. Defaults to 256 MiB. Set to Infinity to disable this limit. */
  maxTotalBytes?: number;
  onBucketEvent?: (event: PuddleBucketEvent) => void;
};

/** Options for the runtime entry points, which supply the SQLite engine. */
export type RuntimePuddleBucketOptions = Without<PuddleBucketOptions, "engine">;

export type PuddleBucketEvent = { type: "open" | "hit" | "evict"; key: string } | { type: "close" };

export interface PuddleBucketStats {
  size: number;
  totalBytes: number;
  hits: number;
  misses: number;
  evictions: number;
  activeLeases: number;
}

type Callback<T> = (conn: LocalSqliteConnection) => T | Promise<T>;

export interface PuddleBucket {
  read<T>(key: string, fn: Callback<T>): Promise<T>;
  transact<T>(key: string, fn: Callback<T>): Promise<T>;
  refresh(key: string): ReturnType<PuddleClient["refresh"]>;
  /** Hold a lease until the callback settles. Use the client only within the callback. */
  lease<T>(key: string, fn: (client: PuddleClient) => T | Promise<T>): Promise<T>;
  /** Return a lazy handle whose operations acquire a lease each time. */
  client(key: string): PuddleClient;
  /** Wait for any leases on the cached key to finish, then close it. */
  evict(key: string): Promise<boolean>;
  stats(): PuddleBucketStats;
  /** Drain accepted work and close cached clients and the bucket-owned store. */
  close(): Promise<void>;
}

interface Entry {
  opening: Promise<PuddleClient>;
  client?: PuddleClient;
  leases: number;
  retirement?: ReturnType<typeof createRetirement>;
  closing: boolean;
}

function createRetirement() {
  let resolve!: () => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<void>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

function validateKey(key: string) {
  if (typeof key !== "string" || !key.trim()) {
    throw new ConfigurationError("An object key is required");
  }
}

const emptyStats: PuddleStats = {
  leaseState: "none",
  etag: null,
  byteLength: 0,
  lastVerifiedAt: 0,
  reads: 0,
  writes: 0,
  puts: 0,
  heads: 0,
  gets: 0,
  conflicts: 0,
  rateLimits: 0,
  batches: 0,
  rollbacks: 0,
};

/** Create a bucket that lazily opens SQLite snapshots by object key. */
export function createPuddleBucket(options: PuddleBucketOptions): PuddleBucket {
  const {
    store: suppliedStore,
    s3,
    gcs,
    maxClients = 64,
    maxTotalBytes = 256 * 1024 * 1024,
    onBucketEvent,
    onEvent,
    ...clientOptions
  } = options;
  if ([suppliedStore, s3, gcs].filter((source) => source !== undefined).length !== 1) {
    throw new ConfigurationError("Supply exactly one of store, s3, or gcs");
  }
  if (maxClients !== Infinity && (!Number.isSafeInteger(maxClients) || maxClients <= 0)) {
    throw new ConfigurationError("maxClients must be a positive safe integer or Infinity");
  }
  if (maxTotalBytes !== Infinity && (!Number.isSafeInteger(maxTotalBytes) || maxTotalBytes <= 0)) {
    throw new ConfigurationError("maxTotalBytes must be a positive safe integer or Infinity");
  }
  const store = suppliedStore ?? (s3 ? createS3ObjectStore(s3) : gcs && createGcsObjectStore(gcs));
  if (!store) throw new ConfigurationError("Supply exactly one of store, s3, or gcs");

  const entries = new Map<string, Entry>();
  const work = new Set<Promise<unknown>>();
  let closing: Promise<void> | undefined;
  let hits = 0;
  let misses = 0;
  let evictions = 0;

  function emit(event: PuddleBucketEvent) {
    try {
      onBucketEvent?.(event);
    } catch {
      // Observers do not participate in bucket operations.
    }
  }

  function retire(key: string, entry: Entry, evicted: boolean): Promise<void> {
    const retirement = (entry.retirement ??= createRetirement());
    if (entry.leases === 0 && !entry.closing) {
      entry.closing = true;
      const emitEviction = evicted && entry.client !== undefined;
      if (emitEviction) evictions++;
      void entry.opening
        .then(
          (client) => client.close(),
          () => {},
        )
        .finally(() => {
          entries.delete(key);
          if (emitEviction) emit({ type: "evict", key });
        })
        .then(retirement.resolve, retirement.reject);
    }
    return retirement.promise;
  }

  function stats(): PuddleBucketStats {
    let size = 0;
    let totalBytes = 0;
    let activeLeases = 0;
    for (const entry of entries.values()) {
      activeLeases += entry.leases;
      if (entry.closing) continue;
      size++;
      totalBytes += entry.client?.stats().byteLength ?? 0;
    }
    return { size, totalBytes, hits, misses, evictions, activeLeases };
  }

  function trim() {
    const { size, totalBytes } = stats();
    let excessClients = size - maxClients;
    let excessBytes = totalBytes - maxTotalBytes;
    for (const [key, entry] of entries) {
      if (excessClients <= 0 && excessBytes <= 0) break;
      if (entry.leases || entry.closing) continue;
      excessClients--;
      excessBytes -= entry.client?.stats().byteLength ?? 0;
      void retire(key, entry, true).catch(() => {});
    }
  }

  function openEntry(key: string): Entry {
    const opening = Promise.resolve().then(() =>
      openPuddle({
        ...clientOptions,
        key,
        store,
        verifyConditionalWrites: false,
        onEvent(event) {
          if (event.type === "refresh") trim();
          onEvent?.(event);
        },
      }),
    );
    const entry: Entry = {
      opening: opening.then(
        (client) => {
          entry.client = client;
          trim();
          emit({ type: "open", key });
          return client;
        },
        (error: unknown) => {
          entries.delete(key);
          entry.retirement?.resolve();
          throw error;
        },
      ),
      leases: 0,
      closing: false,
    };
    return entry;
  }

  async function run<T>(key: string, fn: (client: PuddleClient) => T | Promise<T>): Promise<T> {
    validateKey(key);
    let entry = entries.get(key);
    while (entry?.retirement) {
      await entry.retirement.promise;
      entry = entries.get(key);
    }
    const hit = entry !== undefined;
    if (entry) {
      hits++;
      entries.delete(key);
    } else {
      misses++;
      entry = openEntry(key);
    }
    entries.set(key, entry);
    entry.leases++;
    if (hit) emit({ type: "hit", key });
    try {
      return await fn(await entry.opening);
    } finally {
      entry.leases--;
      if (entry.retirement && entries.get(key) === entry) {
        void retire(key, entry, true).catch(() => {});
      }
      trim();
    }
  }

  function lease<T>(key: string, fn: (client: PuddleClient) => T | Promise<T>): Promise<T> {
    if (closing) return Promise.reject(new DatabaseClosedError());
    const operation = run(key, fn);
    work.add(operation);
    void operation.then(
      () => work.delete(operation),
      () => work.delete(operation),
    );
    return operation;
  }

  async function evict(key: string): Promise<boolean> {
    validateKey(key);
    const entry = entries.get(key);
    if (!entry) return false;
    const cached = !entry.closing;
    await retire(key, entry, true);
    return cached && entry.client !== undefined;
  }

  const bucket: PuddleBucket = {
    read: (key, fn) => lease(key, (client) => client.read(fn)),
    transact(key, fn) {
      if (clientOptions.readOnly) rejectReadOnly();
      return lease(key, (client) => client.transact(fn));
    },
    refresh: (key) => lease(key, (client) => client.refresh()),
    lease,
    client(key) {
      if (closing) throw new DatabaseClosedError();
      validateKey(key);
      let closed: Promise<void> | undefined;
      function withHandleLease<T>(fn: (client: PuddleClient) => Promise<T>): Promise<T> {
        return closed ? Promise.reject(new DatabaseClosedError()) : lease(key, fn);
      }
      return {
        read: (fn) => withHandleLease((client) => client.read(fn)),
        transact(fn) {
          if (clientOptions.readOnly) rejectReadOnly();
          return withHandleLease((client) => client.transact(fn));
        },
        all<T = Record<string, unknown>>(sql: string, params?: unknown[]) {
          if (clientOptions.readOnly) assertReadOnlySql(sql);
          return withHandleLease((client) => client.all<T>(sql, params));
        },
        get<T = Record<string, unknown>>(sql: string, params?: unknown[]) {
          if (clientOptions.readOnly) assertReadOnlySql(sql);
          return withHandleLease((client) => client.get<T>(sql, params));
        },
        run(sql, params) {
          if (clientOptions.readOnly) rejectReadOnly();
          return withHandleLease((client) => client.run(sql, params));
        },
        exec(sql) {
          if (clientOptions.readOnly) rejectReadOnly();
          return withHandleLease((client) => client.exec(sql));
        },
        refresh: () => withHandleLease((client) => client.refresh()),
        flush: () => withHandleLease((client) => client.flush()),
        stats() {
          const entry = entries.get(key);
          return (!closed && !entry?.closing && entry?.client?.stats()) || { ...emptyStats };
        },
        close() {
          return (closed ??= Promise.resolve().then(async () => {
            await evict(key);
          }));
        },
      };
    },
    evict,
    stats,
    close() {
      return (closing ??= Promise.resolve().then(async () => {
        await Promise.allSettled(work);
        try {
          const results = await Promise.allSettled(
            Array.from(entries, ([key, entry]) => retire(key, entry, false)),
          );
          const failed = results.find((result) => result.status === "rejected");
          if (failed) throw failed.reason;
        } finally {
          if (!suppliedStore) await store.close?.();
          emit({ type: "close" });
        }
      }));
    },
  };
  return bucket;
}
