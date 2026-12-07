import { randomUUID } from "node:crypto";
import { mkdtempSync, rmdirSync } from "node:fs";
import { join } from "node:path";
import { diskParent, DiskSnapshot } from "./disk.js";
import type { LocalSqliteConnection, LocalSqliteEngine, RunResult } from "./engine.js";
import {
  AmbiguousWriteError,
  ConfigurationError,
  ConflictError,
  DatabaseClosedError,
  DatabaseTooLargeError,
  InvalidDatabaseError,
} from "./errors.js";
import { createGcsObjectStore, type GcsObjectStoreConfig } from "./gcs.js";
import { isReadOnlySql } from "./sql-classify.js";
import {
  createS3ObjectStore,
  verifyStoreConditionalWrites,
  type ObjectStore,
  type S3ObjectStoreConfig,
  type StoredObject,
} from "./store.js";

/** Observability event emitted by {@link PuddleClient} when `onEvent` is supplied. */
export type PuddleEvent =
  | {
      type: "commit";
      etag: string;
      byteLength: number;
      batchSize: number;
      attempts: number;
      durationMs: number;
    }
  | {
      type: "refresh";
      etag: string | null;
      byteLength: number;
      changed: boolean;
      durationMs: number;
    }
  | {
      type: "sizeWarning";
      byteLength: number;
      maxDatabaseBytes: number;
      /** Actual snapshot size as a percentage of the configured limit. */
      percent: number;
    }
  | { type: "conflict"; attempt: number; etag: string | null }
  | { type: "error"; operation: "refresh" | "write" | "close"; error: unknown };

/** Configuration for {@link openPuddle}. Supply exactly one of `store`, `s3`, or `gcs`. */
export type PuddleOptions = (
  | {
      /** Custom {@link ObjectStore} implementation (not closed by `client.close()`). */
      store: ObjectStore;
      s3?: never;
      gcs?: never;
    }
  | {
      /** S3-compatible bucket configuration; the client owns and closes the underlying SDK client. */
      s3: S3ObjectStoreConfig;
      store?: never;
      gcs?: never;
    }
  | {
      /** Native Google Cloud Storage bucket configuration. */
      gcs: GcsObjectStoreConfig;
      store?: never;
      s3?: never;
    }
) & {
  /** Object key for the single-file SQLite snapshot (for example `"_meta/registry.db"`). */
  key: string;
  /** Runtime SQLite engine (`nodeSqliteEngine` or `bunSqliteEngine`). */
  engine: LocalSqliteEngine;
  /** Use ephemeral SQLite files. Defaults to false. Supply dir to choose the parent directory. */
  disk?: boolean | { dir?: string };
  /**
   * Milliseconds before the next read triggers a coalesced `HeadObject` freshness check.
   * Defaults to `15_000`. Use `0` to check on every read, or `Infinity` to disable automatic checks.
   */
  maxStalenessMs?: number;
  /**
   * Freshness mode when a read exceeds `maxStalenessMs`: `"revalidate"` (default) waits for the
   * coalesced check before reading; `"swr"` serves the local snapshot and refreshes in the background.
   */
  readMode?: "revalidate" | "swr";
  /** Maximum conflict-replay attempts after `412`/`409` preconditions. Defaults to `5`. */
  maxRetries?: number;
  /** Base delay in milliseconds for jittered exponential conflict backoff. Defaults to `25`. */
  retryBaseDelayMs?: number;
  /** Combine write callbacks queued behind an in-flight upload into a single S3 PUT. Defaults to `true`. */
  groupCommit?: boolean;
  /**
   * Maximum SQLite snapshot size in bytes for downloads and uploads. Defaults to 64 MiB.
   * Use a positive safe integer for a finite limit. Use `Infinity` to disable the limit and warnings.
   */
  maxDatabaseBytes?: number;
  /**
   * Warn once per client when a snapshot reaches this percentage of a finite limit.
   * Defaults to `80`. Use a number between 0 and 100 (exclusive) or `false` to disable warnings.
   */
  sizeWarningPercent?: number | false;
  /** Log size warnings to the console. Defaults to `true`. The event is independent of logging. */
  logSizeWarnings?: boolean;
  /**
   * Probe conditional-write (`If-Match` / `If-None-Match`) enforcement during `open` using a
   * temporary sibling object key. Requires delete permission on the probe key. Defaults to `false`.
   */
  verifyConditionalWrites?: boolean;
  /**
   * Runs on every local SQLite connection open (boot, conflict reload, refresh swap, and rollback).
   * Use this for per-connection settings such as `PRAGMA foreign_keys = ON`.
   */
  initConnection?: (conn: LocalSqliteConnection) => void;
  /** Optional observer for commits, refreshes, size warnings, conflicts, and errors. Observer errors are ignored. */
  onEvent?: (event: PuddleEvent) => void;
  /** Injectable clock for deterministic testing. Defaults to `Date.now`. */
  now?: () => number;
  /** Injectable delay function for deterministic testing. */
  sleep?: (ms: number) => Promise<void>;
  /** Injectable PRNG in `[0, 1)` for deterministic backoff jitter. Defaults to `Math.random`. */
  random?: () => number;
};

/** Options for runtime entry points (`./node` and `./bun`), which supply `engine` automatically. */
export type RuntimePuddleOptions =
  | Omit<Extract<PuddleOptions, { store: ObjectStore }>, "engine">
  | Omit<Extract<PuddleOptions, { s3: S3ObjectStoreConfig }>, "engine">
  | Omit<Extract<PuddleOptions, { gcs: GcsObjectStoreConfig }>, "engine">;

/** Point-in-time snapshot metadata and cumulative operation counters. */
export interface PuddleStats {
  etag: string | null;
  byteLength: number;
  lastVerifiedAt: number;
  reads: number;
  writes: number;
  puts: number;
  heads: number;
  gets: number;
  conflicts: number;
  batches: number;
  rollbacks: number;
}

/** Result returned by {@link PuddleClient.refresh}. */
export interface RefreshResult {
  changed: boolean;
  etag: string | null;
}

type Callback<T> = (conn: LocalSqliteConnection) => T | Promise<T>;

/** Client managing a local SQLite snapshot persisted to object storage via conditional PUTs. */
export interface PuddleClient {
  /** Execute a read-only callback against the latest confirmed local snapshot. */
  read<T>(fn: Callback<T>): Promise<T>;
  /**
   * Execute a write callback inside an immediate SQLite transaction and persist the resulting
   * snapshot via conditional write preconditions before resolving. May replay on `412`/`409` conflicts.
   */
  transact<T>(fn: Callback<T>): Promise<T>;
  /** Return all rows from one statement. Mutating statements resolve after their changes persist. */
  all<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]>;
  /** Return the first row, or `undefined` if no row matches. Mutations resolve after persistence. */
  get<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T | undefined>;
  /** Execute one statement in a transaction and return its mutation metadata after persistence. */
  run(sql: string, params?: unknown[]): Promise<RunResult>;
  /** Execute SQL in a transaction and resolve after persistence. */
  exec(sql: string): Promise<void>;
  /** Check remote version metadata immediately and swap the local snapshot if a newer version exists. */
  refresh(): Promise<RefreshResult>;
  /** Return current snapshot metadata and cumulative operation counters. */
  stats(): PuddleStats;
  /** Drain accepted reads and writes, then release the local SQLite handle and owned store. */
  close(): Promise<void>;
}

interface PendingWrite {
  run: Callback<unknown>;
  resolve: (value: unknown) => void;
  reject: (error: unknown) => void;
}

type WriteResult = { ok: true; value: unknown } | { ok: false; error: unknown };

interface Snapshot {
  conn: LocalSqliteConnection;
  bytes: Uint8Array | null;
  file?: DiskSnapshot;
  byteLength: number;
  etag: string | null;
  readers: number;
}

const sqliteHeader = new TextEncoder().encode("SQLite format 3\0");

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

/** Open a runtime-neutral {@link PuddleClient} with an explicit {@link LocalSqliteEngine}. */
export async function openPuddle(options: PuddleOptions): Promise<PuddleClient> {
  const {
    key,
    engine,
    initConnection,
    onEvent,
    now = Date.now,
    random = Math.random,
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    maxStalenessMs = 15_000,
    readMode = "revalidate",
    maxRetries = 5,
    retryBaseDelayMs = 25,
    groupCommit = true,
    maxDatabaseBytes = 64 * 1024 * 1024,
    sizeWarningPercent = 80,
    logSizeWarnings = true,
  } = options;
  if (!key?.trim()) throw new ConfigurationError("An object key is required");
  if ([options.store, options.s3, options.gcs].filter(Boolean).length !== 1) {
    throw new ConfigurationError("Supply exactly one of store, s3, or gcs");
  }
  if (
    !(maxStalenessMs >= 0) ||
    !Number.isSafeInteger(maxRetries) ||
    maxRetries < 0 ||
    !Number.isFinite(retryBaseDelayMs) ||
    retryBaseDelayMs < 0 ||
    (maxDatabaseBytes !== Infinity &&
      (!Number.isSafeInteger(maxDatabaseBytes) || maxDatabaseBytes <= 0)) ||
    (readMode !== "revalidate" && readMode !== "swr")
  ) {
    throw new ConfigurationError("Invalid Puddle limits or read mode");
  }
  if (
    sizeWarningPercent !== false &&
    (!Number.isFinite(sizeWarningPercent) || sizeWarningPercent <= 0 || sizeWarningPercent >= 100)
  ) {
    throw new ConfigurationError("sizeWarningPercent must be false or a number between 0 and 100");
  }
  const sizeWarningBytes =
    sizeWarningPercent === false || maxDatabaseBytes === Infinity
      ? Infinity
      : (maxDatabaseBytes * sizeWarningPercent) / 100;
  const parent = diskParent(options.disk);
  if (parent && !engine.openFile) {
    throw new ConfigurationError("The SQLite engine does not support disk backing");
  }
  const store =
    options.store ??
    (options.s3 ? createS3ObjectStore(options.s3) : createGcsObjectStore(options.gcs!));
  const counts = {
    reads: 0,
    writes: 0,
    puts: 0,
    heads: 0,
    gets: 0,
    conflicts: 0,
    batches: 0,
    rollbacks: 0,
  };
  let lastVerifiedAt = 0;
  let needsVerification = false;
  let didWarnAboutSize = false;
  let current!: Snapshot;
  let workspace: string | undefined;
  let inFlightRefresh: Promise<RefreshResult> | undefined;
  let flush: Promise<void> | undefined;
  let closing: Promise<void> | undefined;
  const pendingReads = new Set<Promise<unknown>>();
  const queue: PendingWrite[] = [];

  function emit(event: PuddleEvent) {
    try {
      onEvent?.(event);
    } catch {
      // Observers do not participate in database operations.
    }
  }

  function warnAboutSize(byteLength: number) {
    if (didWarnAboutSize || byteLength === 0 || byteLength < sizeWarningBytes) return;

    didWarnAboutSize = true;
    const percent = (byteLength / maxDatabaseBytes) * 100;
    emit({ type: "sizeWarning", byteLength, maxDatabaseBytes, percent });

    if (logSizeWarnings) {
      try {
        console.warn(
          `Puddle database "${key}" is ${byteLength} bytes of its ${maxDatabaseBytes}-byte limit. Raise maxDatabaseBytes or set it to Infinity to disable the limit.`,
        );
      } catch {
        // Logging must not affect database operations.
      }
    }
  }

  function closeSnapshot(conn?: LocalSqliteConnection, file?: DiskSnapshot) {
    try {
      conn?.close();
      file?.remove();
    } catch (error) {
      emit({ type: "error", operation: "close", error });
    }
  }

  function checkSize(bytes: Uint8Array) {
    if (bytes.byteLength > maxDatabaseBytes) {
      throw new DatabaseTooLargeError(bytes.byteLength, maxDatabaseBytes);
    }
  }

  function removeWorkspace() {
    if (!workspace) return;
    try {
      rmdirSync(workspace);
    } catch (error) {
      emit({ type: "error", operation: "close", error });
    }
  }

  function openSnapshot(
    bytes: Uint8Array | null,
    etag: string | null,
    source?: Snapshot,
  ): Snapshot {
    const byteLength = source?.byteLength ?? bytes?.byteLength ?? 0;
    let conn: LocalSqliteConnection | undefined;
    if (bytes) {
      checkSize(bytes);
      if (
        bytes.length < sqliteHeader.length ||
        !sqliteHeader.every((value, index) => bytes[index] === value)
      ) {
        throw new InvalidDatabaseError();
      }
    }
    const file = workspace ? new DiskSnapshot(workspace) : undefined;
    try {
      file?.seed(bytes, source?.etag != null ? source.file : undefined);
      try {
        conn = file ? engine.openFile!(file.path) : engine.open(bytes);
        if (bytes) conn.get("SELECT name FROM sqlite_schema LIMIT 1");
      } catch (error) {
        if (bytes) throw new InvalidDatabaseError({ cause: error });
        throw error;
      }
      initConnection?.(conn);
      return { conn, bytes: file ? null : bytes, file, byteLength, etag, readers: 0 };
    } catch (error) {
      closeSnapshot(conn, file);
      throw error;
    }
  }

  function snapshot(object: StoredObject | null): Snapshot {
    return openSnapshot(object?.body ?? null, object?.etag ?? null);
  }

  function verified() {
    lastVerifiedAt = now();
    needsVerification = false;
  }

  function replace(next: Snapshot) {
    const previous = current;
    current = next;
    if (previous.readers === 0) closeSnapshot(previous.conn, previous.file);
    warnAboutSize(next.byteLength);
  }

  function getObject() {
    counts.gets++;
    return maxDatabaseBytes === Infinity
      ? store.get(key)
      : store.get(key, { maxBytes: maxDatabaseBytes });
  }

  try {
    if (parent) workspace = mkdtempSync(join(parent, "puddle-"));
    if (options.verifyConditionalWrites) {
      await verifyStoreConditionalWrites(store, `${key}.cas-probe-${randomUUID()}`);
    }
    current = snapshot(await getObject());
    verified();
    warnAboutSize(current.byteLength);
  } catch (error) {
    if (current) closeSnapshot(current.conn, current.file);
    removeWorkspace();
    if (!options.store) await store.close?.();
    throw error;
  }

  async function checkRemote(): Promise<RefreshResult> {
    const startedAt = now();
    const expected = current;
    const expectedEtag = expected.etag;
    counts.heads++;
    const remote = await store.head(key);
    if ((remote?.etag ?? null) === expectedEtag) {
      if (current === expected) verified();
      emit({
        type: "refresh",
        etag: current.etag,
        byteLength: current.byteLength,
        changed: false,
        durationMs: Math.max(0, now() - startedAt),
      });
      return { changed: false, etag: current.etag };
    }

    const object = await getObject();
    while (flush) await flush;
    if (current !== expected) return { changed: false, etag: current.etag };
    if ((object?.etag ?? null) === expectedEtag) {
      verified();
      emit({
        type: "refresh",
        etag: current.etag,
        byteLength: current.byteLength,
        changed: false,
        durationMs: Math.max(0, now() - startedAt),
      });
      return { changed: false, etag: current.etag };
    }
    replace(snapshot(object));
    verified();
    emit({
      type: "refresh",
      etag: current.etag,
      byteLength: current.byteLength,
      changed: true,
      durationMs: Math.max(0, now() - startedAt),
    });
    return { changed: true, etag: current.etag };
  }

  function refresh(): Promise<RefreshResult> {
    if (closing) return Promise.reject(new DatabaseClosedError());
    inFlightRefresh ??= checkRemote()
      .catch((error: unknown) => {
        emit({ type: "error", operation: "refresh", error });
        throw error;
      })
      .finally(() => {
        inFlightRefresh = undefined;
      });
    return inFlightRefresh;
  }

  async function readSnapshot<T>(fn: Callback<T>): Promise<T> {
    if (
      Number.isFinite(maxStalenessMs) &&
      (needsVerification || now() - lastVerifiedAt >= maxStalenessMs)
    ) {
      const refreshing = refresh();
      if (readMode === "revalidate") await refreshing;
      else void refreshing.catch(() => {});
    }
    const reading = current;
    reading.readers++;
    try {
      return await fn(reading.conn);
    } finally {
      reading.readers--;
      if (reading !== current && reading.readers === 0) closeSnapshot(reading.conn, reading.file);
    }
  }

  async function applyWrite(conn: LocalSqliteConnection, item: PendingWrite): Promise<WriteResult> {
    conn.exec("BEGIN IMMEDIATE");
    try {
      const value = await item.run(conn);
      conn.exec("COMMIT");
      return { ok: true, value };
    } catch (error) {
      counts.rollbacks++;
      if (conn.isInTransaction()) conn.exec("ROLLBACK");
      return { ok: false, error };
    }
  }

  function settle(batch: PendingWrite[], results: WriteResult[], failure?: { error: unknown }) {
    batch.forEach((item, index) => {
      const result = results[index];
      if (!result.ok) item.reject(result.error);
      else if (failure) item.reject(failure.error);
      else item.resolve(result.value);
    });
  }

  async function commitBatch(batch: PendingWrite[]) {
    const startedAt = now();
    for (let attempt = 1; attempt <= maxRetries + 1; attempt++) {
      const staging = openSnapshot(current.bytes, current.etag, current);
      let promoted = false;

      function promote(bytes: Uint8Array, etag: string) {
        staging.bytes = staging.file ? null : bytes;
        staging.byteLength = bytes.byteLength;
        staging.etag = etag;
        replace(staging);
        promoted = true;
      }
      try {
        const results: WriteResult[] = [];
        for (const item of batch) results.push(await applyWrite(staging.conn, item));
        const succeeded = results.filter((result) => result.ok).length;
        if (succeeded === 0) {
          settle(batch, results);
          return;
        }

        let uploading = false;
        let uploadedBytes: Uint8Array | undefined;
        try {
          const bytes = staging.file
            ? staging.file.export(staging.conn, maxDatabaseBytes)
            : staging.conn.serialize();
          checkSize(bytes);
          uploadedBytes = bytes;
          counts.puts++;
          uploading = true;
          const condition =
            current.etag === null ? ({ ifNoneMatch: "*" } as const) : { ifMatch: current.etag };
          const { etag } = await store.put(key, bytes, condition);
          promote(bytes, etag);
          verified();
          settle(batch, results);
          emit({
            type: "commit",
            etag,
            byteLength: bytes.byteLength,
            batchSize: succeeded,
            attempts: attempt,
            durationMs: Math.max(0, now() - startedAt),
          });
          return;
        } catch (error) {
          if (!(error instanceof ConflictError) || !uploading) {
            let finalError: unknown = error;
            if (uploading && uploadedBytes && !promoted) {
              try {
                counts.heads++;
                const remote = await store.head(key);
                if ((remote?.etag ?? null) === current.etag) {
                  // Remote ETag is unchanged, so the failed PUT definitely did not commit.
                  verified();
                } else {
                  const latest = await getObject();
                  if (latest && bytesEqual(latest.body, uploadedBytes)) {
                    // The remote object holds our exact snapshot: promote and resolve cleanly.
                    promote(uploadedBytes, latest.etag);
                    verified();
                    settle(batch, results);
                    emit({
                      type: "commit",
                      etag: latest.etag,
                      byteLength: uploadedBytes.byteLength,
                      batchSize: succeeded,
                      attempts: attempt,
                      durationMs: Math.max(0, now() - startedAt),
                    });
                    return;
                  }
                  if (latest) {
                    replace(snapshot(latest));
                    verified();
                  } else {
                    lastVerifiedAt = 0;
                    needsVerification = true;
                  }
                  finalError = new AmbiguousWriteError(undefined, { cause: error });
                }
              } catch {
                lastVerifiedAt = 0;
                needsVerification = true;
                finalError = new AmbiguousWriteError(undefined, { cause: error });
              }
            }
            counts.rollbacks++;
            try {
              replace(openSnapshot(current.bytes, current.etag, current));
            } finally {
              settle(batch, results, { error: finalError });
              emit({ type: "error", operation: "write", error: finalError });
            }
            return;
          }
          counts.rollbacks++;
          counts.conflicts++;
          emit({ type: "conflict", attempt, etag: current.etag });
          needsVerification = true;
          replace(snapshot(await getObject()));
          verified();
          if (attempt > maxRetries) {
            throw new ConflictError("Puddle write retries exhausted", {
              attempts: attempt,
              lastEtag: current.etag,
              cause: error,
            });
          }
        }
      } finally {
        if (!promoted) closeSnapshot(staging.conn, staging.file);
      }
      await sleep(random() * Math.min(2 ** (attempt - 1) * retryBaseDelayMs, 2_147_483_647));
    }
  }

  async function drainWrites() {
    try {
      while (queue.length) {
        const batch = queue.splice(0, groupCommit ? queue.length : 1);
        counts.batches++;
        try {
          await commitBatch(batch);
        } catch (error) {
          batch.forEach((item) => item.reject(error));
          emit({ type: "error", operation: "write", error });
        }
      }
    } finally {
      flush = undefined;
    }
  }

  function read<T>(fn: Callback<T>): Promise<T> {
    if (closing) return Promise.reject(new DatabaseClosedError());
    counts.reads++;
    const result = readSnapshot(fn);
    pendingReads.add(result);
    void result.then(
      () => pendingReads.delete(result),
      () => pendingReads.delete(result),
    );
    return result;
  }

  function transact<T>(fn: Callback<T>): Promise<T> {
    if (closing) return Promise.reject(new DatabaseClosedError());
    counts.writes++;
    return new Promise<T>((resolve, reject) => {
      queue.push({ run: fn, resolve: (value) => resolve(value as T), reject });
      flush ??= Promise.resolve().then(drainWrites);
    });
  }

  return {
    read,
    transact,
    all<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]> {
      const execute = isReadOnlySql(sql) ? read : transact;
      return execute((conn) => conn.all(sql, params) as T[]);
    },
    get<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T | undefined> {
      const execute = isReadOnlySql(sql) ? read : transact;
      return execute((conn) => (conn.get(sql, params) ?? undefined) as T | undefined);
    },
    run(sql, params) {
      return transact((conn) => conn.run(sql, params));
    },
    exec(sql) {
      return transact((conn) => conn.exec(sql));
    },
    refresh,
    stats: () => ({
      ...counts,
      etag: current.etag,
      byteLength: current.byteLength,
      lastVerifiedAt,
    }),
    close() {
      closing ??= Promise.resolve().then(async () => {
        await Promise.allSettled([flush, inFlightRefresh, ...pendingReads]);
        closeSnapshot(current.conn, current.file);
        removeWorkspace();
        if (!options.store) await store.close?.();
      });
      return closing;
    },
  };
}
