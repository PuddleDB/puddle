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
  LeaseHeldError,
  LeaseLostError,
  type LeaseLossCause,
  RateLimitError,
  TransientStoreError,
} from "./errors.js";
import { createGcsObjectStore, type GcsObjectStoreConfig } from "./gcs.js";
import { assertReadOnlySql, isReadOnlySql, rejectReadOnly } from "./sql-classify.js";
import {
  createS3ObjectStore,
  verifyStoreConditionalWrites,
  type ObjectStore,
  type ObjectVersion,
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
  | { type: "leaseWaiting"; holderId: string; waitMs: number }
  | { type: "leaseAcquired" }
  | { type: "leaseReleased" }
  | { type: "leaseLost"; cause: LeaseLossCause }
  | { type: "conflict"; attempt: number; etag: string | null }
  | { type: "rateLimit"; attempt: number; delayMs: number; retryAfterMs?: number }
  | { type: "error"; operation: "refresh" | "write" | "close"; error: unknown };

/** Configuration for equal-jitter exponential backoff on retryable object-store requests. */
export interface RetryOptions {
  /** Maximum retry attempts. Defaults to `4`. Use `0` to disable retries. */
  maxRetries?: number;
  /** Base delay in milliseconds for equal-jitter exponential backoff. Defaults to `500`. */
  baseDelayMs?: number;
  /** Maximum single backoff delay in milliseconds. Defaults to `4_000`. Use `Infinity` for no cap. */
  maxDelayMs?: number;
  /**
   * Maximum total elapsed time in milliseconds for scheduling retries before failing
   * (does not abort an in-flight request). Defaults to `10_000`. Use `Infinity` for no time limit.
   */
  maxWaitMs?: number;
}

export interface DeferredWriteOptions {
  /** Time before a background flush. Defaults to 1,000 ms. Use null for manual flushing. */
  flushIntervalMs?: number | null;
  /** Defaults to a 30-second TTL, a 10-second acquisition timeout, and an 0.8 safety factor. */
  lease?: { ttlMs?: number; acquireTimeoutMs?: number; safetyFactor?: number } | false;
  onConflict?: (error: LeaseLostError) => void;
}

export type LeaseState = "none" | "provisional" | "dormant" | "active" | "poisoned" | "closed";

type WriteMode =
  | {
      readOnly?: boolean;
      deferredWrites?: never;
      /** Maximum conflict replay attempts after a failed precondition. Defaults to 5. */
      maxRetries?: number;
      /** Base delay in milliseconds for jittered exponential backoff. Defaults to 25. */
      retryBaseDelayMs?: number;
      /** Combine writes queued behind an upload into one PUT. Defaults to true. */
      groupCommit?: boolean;
      /**
       * Jittered retry policy for conditional writes: retries throttling (`429` or S3 `SlowDown` /
       * `TooManyRequests`) directly, and retries transient `500`/`502`/`503`/`504` or recognized
       * network errors after `HEAD` confirms the remote ETag is unchanged.
       * Enabled by default (`maxRetries: 4`, `baseDelayMs: 500`, `maxDelayMs: 4_000`, `maxWaitMs: 10_000`).
       * Set to `false` or `maxRetries: 0` to disable write retries.
       */
      writeRetry?: false | RetryOptions;
    }
  | {
      readOnly?: false;
      deferredWrites: DeferredWriteOptions;
      maxRetries?: never;
      retryBaseDelayMs?: never;
      groupCommit?: never;
      writeRetry?: never;
    };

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
) &
  WriteMode & {
    /** Object key for the single-file SQLite snapshot (for example `"_meta/registry.db"`). */
    key: string;
    /** Runtime SQLite engine (`nodeSqliteEngine` or `bunSqliteEngine`). */
    engine: LocalSqliteEngine;
    /** Use ephemeral SQLite files. Defaults to false. Supply dir to choose the parent directory. */
    disk?: boolean | { dir?: string };
    /**
     * Milliseconds before the next read triggers a coalesced `HeadObject` freshness check.
     * Defaults to `0`, which checks on every read. Use `Infinity` to disable automatic checks.
     */
    maxStalenessMs?: number;
    /**
     * Freshness mode when a read exceeds `maxStalenessMs`: `"revalidate"` (default) waits for the
     * coalesced check before reading; `"swr"` serves the local snapshot and refreshes in the background.
     */
    readMode?: "revalidate" | "swr";
    /**
     * Jittered retry policy for object-store `HEAD` and `GET` on throttling, `500`/`502`/`503`/`504`,
     * and recognized socket, DNS, or timeout errors. Enabled by default (`maxRetries: 4`,
     * `baseDelayMs: 500`, `maxDelayMs: 4_000`, `maxWaitMs: 10_000`). Set to `false` or `maxRetries: 0`
     * to disable read retries.
     */
    readRetry?: false | RetryOptions;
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
    /** Optional observer for commits, refreshes, size warnings, conflicts, rate limits, and errors. Observer errors are ignored. */
    onEvent?: (event: PuddleEvent) => void;
    /** Injectable clock for deterministic testing. Defaults to `Date.now`. */
    now?: () => number;
    /** Injectable delay function for deterministic testing. */
    sleep?: (ms: number) => Promise<void>;
    /** Injectable PRNG in `[0, 1)` for deterministic backoff jitter. Defaults to `Math.random`. */
    random?: () => number;
  };

/** Options for runtime entry points (`./node` and `./bun`), which supply `engine` automatically. */
type WithoutEngine<T> = T extends unknown ? Omit<T, "engine"> : never;
export type RuntimePuddleOptions = WithoutEngine<PuddleOptions>;

/** Point-in-time snapshot metadata and cumulative operation counters. */
export interface PuddleStats {
  leaseState: LeaseState;
  etag: string | null;
  byteLength: number;
  lastVerifiedAt: number;
  reads: number;
  writes: number;
  puts: number;
  heads: number;
  gets: number;
  conflicts: number;
  rateLimits: number;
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
   * snapshot via conditional write preconditions. Immediate writes persist before resolving and may
   * replay on a conflict. Deferred writes persist on acquisition and buffer while active.
   */
  transact<T>(fn: Callback<T>): Promise<T>;
  /** Return all rows from one statement, using a transaction for mutations. */
  all<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]>;
  /** Return the first row, or `undefined` if no row matches. */
  get<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T | undefined>;
  /** Execute one statement in a transaction and return its mutation metadata. */
  run(sql: string, params?: unknown[]): Promise<RunResult>;
  /** Execute SQL in a transaction. */
  exec(sql: string): Promise<void>;
  /** Check for a newer remote snapshot unless deferred writes are active. */
  refresh(): Promise<RefreshResult>;
  /** Persist buffered writes and wait for accepted commits. */
  flush(): Promise<void>;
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

const leaseKey = "puddle-lease";
const monotonicNow = () => performance.now();

function bumpChangeCounter(bytes: Uint8Array): Uint8Array {
  if (bytes.byteLength < 100) return bytes;
  const copy = Uint8Array.from(bytes);
  const view = new DataView(copy.buffer);
  const next = (view.getUint32(24) + 1) >>> 0;
  view.setUint32(24, next);
  view.setUint32(92, next);
  return copy;
}

function transient(error: unknown): boolean {
  if (error instanceof RateLimitError || error instanceof TransientStoreError) return true;
  const response = error as { status?: number; $metadata?: { httpStatusCode?: number } } | null;
  const status = response?.status ?? response?.$metadata?.httpStatusCode;
  return status === undefined || status === 429 || status >= 500;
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
    maxStalenessMs = 0,
    readMode = "revalidate",
    maxRetries = 5,
    retryBaseDelayMs = 25,
    groupCommit = true,
    maxDatabaseBytes = 64 * 1024 * 1024,
    sizeWarningPercent = 80,
    logSizeWarnings = true,
  } = options;
  const { deferredWrites, readOnly } = options;
  if (
    deferredWrites !== undefined &&
    (readOnly ||
      options.maxRetries !== undefined ||
      options.retryBaseDelayMs !== undefined ||
      options.groupCommit !== undefined ||
      options.writeRetry !== undefined)
  ) {
    throw new ConfigurationError(
      "deferredWrites cannot be combined with readOnly, maxRetries, retryBaseDelayMs, groupCommit, or writeRetry",
    );
  }
  if (options.verifyConditionalWrites && (readOnly || deferredWrites !== undefined)) {
    throw new ConfigurationError("Conditional write probes require immediate write mode");
  }
  const requestedLease = deferredWrites?.lease;
  const { ttlMs = 30_000, acquireTimeoutMs = 10_000, safetyFactor = 0.8 } = requestedLease || {};
  const flushIntervalMs =
    deferredWrites?.flushIntervalMs === undefined ? 1_000 : deferredWrites.flushIntervalMs;
  if (
    deferredWrites !== undefined &&
    ((flushIntervalMs !== null &&
      (!Number.isFinite(flushIntervalMs) ||
        flushIntervalMs < 0 ||
        flushIntervalMs > 2_147_483_647)) ||
      !Number.isFinite(ttlMs) ||
      ttlMs <= 0 ||
      !Number.isFinite(acquireTimeoutMs) ||
      acquireTimeoutMs < 0 ||
      !(safetyFactor > 0 && safetyFactor < 1))
  ) {
    throw new ConfigurationError("Invalid deferred write interval or lease timing");
  }
  const holderId = deferredWrites && requestedLease !== false ? randomUUID() : undefined;
  const leaseValue = holderId ? `${holderId}:${ttlMs}` : undefined;
  const safetyWindow = ttlMs * safetyFactor;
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
  function retryPolicy(name: "writeRetry" | "readRetry"): Required<RetryOptions> {
    const config = options[name];
    if (config === false) return { maxRetries: 0, baseDelayMs: 0, maxDelayMs: 0, maxWaitMs: 0 };
    const {
      maxRetries = 4,
      baseDelayMs = 500,
      maxDelayMs = 4_000,
      maxWaitMs = 10_000,
    } = config ?? {};
    if (
      !Number.isSafeInteger(maxRetries) ||
      maxRetries < 0 ||
      !Number.isFinite(baseDelayMs) ||
      baseDelayMs < 0 ||
      !(maxDelayMs >= 0) ||
      !(maxWaitMs >= 0)
    ) {
      throw new ConfigurationError(`Invalid ${name} configuration`);
    }
    return { maxRetries, baseDelayMs, maxDelayMs, maxWaitMs };
  }

  const writeRetryPolicy = retryPolicy("writeRetry");
  const readPolicy = retryPolicy("readRetry");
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
    rateLimits: 0,
    batches: 0,
    rollbacks: 0,
  };
  let lastVerifiedAt = 0;
  let needsVerification = false;
  let didWarnAboutSize = false;
  let current!: Snapshot;
  let workspace: string | undefined;
  let inFlightRefresh: Promise<RefreshResult> | undefined;
  let writeDrain: Promise<void> | undefined;
  let upload: Promise<void> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let leaseState: LeaseState = deferredWrites ? "dormant" : "none";
  let leaseError: LeaseLostError | undefined;
  let lastFlushConfirmedAt = -Infinity;
  let dirtyVersion = 0;
  let flushedVersion = 0;
  let objectMetadata: Record<string, string> | undefined;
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

  function computeRetryDelay(
    policy: Required<RetryOptions>,
    retryNumber: number,
    retryAfterMs: number | undefined,
    startedAt: number,
  ): number | null {
    if (retryNumber > policy.maxRetries) return null;
    const elapsedMs = Math.max(0, now() - startedAt);
    const remainingMs = policy.maxWaitMs === Infinity ? Infinity : policy.maxWaitMs - elapsedMs;
    if (remainingMs <= 0) return null;
    const minDelay =
      retryAfterMs !== undefined && Number.isFinite(retryAfterMs) && retryAfterMs > 0
        ? retryAfterMs
        : 0;
    if (minDelay > remainingMs || minDelay > 2_147_483_647) return null;
    const expDelay = Math.min(
      policy.baseDelayMs === 0 ? 0 : 2 ** (retryNumber - 1) * policy.baseDelayMs,
      policy.maxDelayMs,
      2_147_483_647,
    );
    const jitteredDelay = expDelay * (0.5 + 0.5 * random());
    return Math.min(Math.max(jitteredDelay, minDelay), remainingMs, 2_147_483_647);
  }

  async function retryRead<T>(read: () => Promise<T>): Promise<T> {
    const startedAt = now();
    for (let retryNumber = 1; ; retryNumber++) {
      try {
        return await read();
      } catch (error) {
        if (!(error instanceof RateLimitError || error instanceof TransientStoreError)) throw error;
        const delay = computeRetryDelay(readPolicy, retryNumber, error.retryAfterMs, startedAt);
        if (delay === null) throw error;
        await sleep(delay);
      }
    }
  }

  function headObject() {
    return retryRead(() => {
      counts.heads++;
      return store.head(key);
    });
  }

  function getObject() {
    return retryRead(() => {
      counts.gets++;
      if (!holderId && store.versionsEveryPut) {
        return store.get(key, { maxBytes: maxDatabaseBytes, includeMetadata: false });
      }
      return maxDatabaseBytes === Infinity
        ? store.get(key)
        : store.get(key, { maxBytes: maxDatabaseBytes });
    });
  }

  try {
    if (parent) workspace = mkdtempSync(join(parent, "puddle-"));
    if (options.verifyConditionalWrites) {
      await verifyStoreConditionalWrites(store, `${key}.cas-probe-${randomUUID()}`);
    }
    const object = await getObject();
    current = snapshot(object);
    if (foreignHolder(object)) leaseState = "provisional";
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
    const remote = await headObject();
    if (holderId && (localReads() || (leaseState === "provisional" && foreignHolder(remote)))) {
      return { changed: false, etag: current.etag };
    }
    const handoff = leaseState === "provisional";
    if (!handoff && (remote?.etag ?? null) === expectedEtag) {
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
    while (writeDrain) await writeDrain;
    if (current !== expected || localReads()) return { changed: false, etag: current.etag };
    if (handoff && foreignHolder(object)) return { changed: false, etag: current.etag };
    if (!handoff && (object?.etag ?? null) === expectedEtag) {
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
    const next = snapshot(object);
    if (handoff) leaseState = "dormant";
    replace(next);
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
    if (leaseError) return Promise.reject(leaseError);
    if (localReads()) return Promise.resolve({ changed: false, etag: current.etag });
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
      !localReads() &&
      (leaseState === "provisional" ||
        (Number.isFinite(maxStalenessMs) &&
          (needsVerification || now() - lastVerifiedAt >= maxStalenessMs)))
    ) {
      const refreshing = refresh();
      if (readMode === "revalidate" || leaseState === "provisional") await refreshing;
      else void refreshing.catch(() => {});
    }
    const reading = current;
    reading.readers++;
    try {
      if (leaseError) throw leaseError;
      return await fn(readOnly ? readOnlyConnection(reading.conn) : reading.conn);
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
    let totalAttempts = 0;
    let writeRetryAttempts = 0;
    for (let conflictAttempt = 1; conflictAttempt <= maxRetries + 1; conflictAttempt++) {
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
        let succeeded = results.filter((result) => result.ok).length;
        if (succeeded === 0) {
          settle(batch, results);
          return;
        }

        let uploadedBytes: Uint8Array | undefined;
        async function backoffAndCoalesce(delayMs: number) {
          await sleep(delayMs);
          if (groupCommit && queue.length > 0) {
            const extra = queue.splice(0, queue.length);
            let addedSucceeded = 0;
            for (const item of extra) {
              batch.push(item);
              const result = await applyWrite(staging.conn, item);
              results.push(result);
              if (result.ok) addedSucceeded++;
            }
            if (addedSucceeded > 0) {
              succeeded += addedSucceeded;
              uploadedBytes = undefined;
            }
          }
        }

        for (;;) {
          let uploading = false;
          try {
            if (!uploadedBytes) {
              const bytes = staging.file
                ? staging.file.export(staging.conn, maxDatabaseBytes)
                : staging.conn.serialize();
              checkSize(bytes);
              uploadedBytes = bytes;
            }
            totalAttempts++;
            counts.puts++;
            uploading = true;
            const condition =
              current.etag === null ? ({ ifNoneMatch: "*" } as const) : { ifMatch: current.etag };
            const { etag } = await store.put(key, uploadedBytes, condition);
            promote(uploadedBytes, etag);
            verified();
            settle(batch, results);
            emit({
              type: "commit",
              etag,
              byteLength: uploadedBytes.byteLength,
              batchSize: succeeded,
              attempts: totalAttempts,
              durationMs: Math.max(0, now() - startedAt),
            });
            return;
          } catch (error) {
            if (error instanceof RateLimitError && uploading) {
              counts.rateLimits++;
              const nextAttempt = writeRetryAttempts + 1;
              const delayMs = computeRetryDelay(
                writeRetryPolicy,
                nextAttempt,
                error.retryAfterMs,
                startedAt,
              );
              if (delayMs === null) {
                const finalError = new RateLimitError("Puddle write rate-limit retries exhausted", {
                  attempts: nextAttempt,
                  retryAfterMs: error.retryAfterMs,
                  cause: error,
                });
                counts.rollbacks++;
                try {
                  replace(openSnapshot(current.bytes, current.etag, current));
                } finally {
                  settle(batch, results, { error: finalError });
                  emit({ type: "error", operation: "write", error: finalError });
                }
                return;
              }
              writeRetryAttempts = nextAttempt;
              emit({
                type: "rateLimit",
                attempt: writeRetryAttempts,
                delayMs,
                retryAfterMs: error.retryAfterMs,
              });
              await backoffAndCoalesce(delayMs);
              continue;
            }
            if (!(error instanceof ConflictError) || !uploading) {
              let finalError: unknown = error;
              let confirmedUncommitted = false;
              if (uploading && uploadedBytes && !promoted) {
                try {
                  const remote = await headObject();
                  if ((remote?.etag ?? null) === current.etag) {
                    // Remote ETag is unchanged, so the failed PUT definitely did not commit.
                    verified();
                    confirmedUncommitted = true;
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
                        attempts: totalAttempts,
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
              if (confirmedUncommitted && error instanceof TransientStoreError) {
                const nextAttempt = writeRetryAttempts + 1;
                const delayMs = computeRetryDelay(
                  writeRetryPolicy,
                  nextAttempt,
                  error.retryAfterMs,
                  startedAt,
                );
                if (delayMs !== null) {
                  writeRetryAttempts = nextAttempt;
                  await backoffAndCoalesce(delayMs);
                  continue;
                }
                finalError = new TransientStoreError("Puddle write retries exhausted", {
                  attempts: nextAttempt,
                  retryAfterMs: error.retryAfterMs,
                  cause: error,
                });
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
            emit({ type: "conflict", attempt: conflictAttempt, etag: current.etag });
            needsVerification = true;
            replace(snapshot(await getObject()));
            verified();
            if (conflictAttempt > maxRetries) {
              throw new ConflictError("Puddle write retries exhausted", {
                attempts: conflictAttempt,
                lastEtag: current.etag,
                cause: error,
              });
            }
            break;
          }
        }
      } finally {
        if (!promoted) closeSnapshot(staging.conn, staging.file);
      }
      await sleep(
        random() * Math.min(2 ** (conflictAttempt - 1) * retryBaseDelayMs, 2_147_483_647),
      );
    }
  }

  function readOnlyConnection(conn: LocalSqliteConnection): LocalSqliteConnection {
    return {
      serialize: () => conn.serialize(),
      isInTransaction: () => conn.isInTransaction(),
      close: () => conn.close(),
      run: rejectReadOnly,
      exec: rejectReadOnly,
      all(sql, params, arrayMode) {
        assertReadOnlySql(sql);
        return conn.all(sql, params, arrayMode);
      },
      get(sql, params, arrayMode) {
        assertReadOnlySql(sql);
        return conn.get(sql, params, arrayMode);
      },
    };
  }

  function localReads() {
    return leaseState === "active" || leaseState === "poisoned";
  }

  function foreignHolder(object: ObjectVersion | null): string | undefined {
    const lease = holderId && object?.metadata?.[leaseKey];
    if (!lease) return undefined;
    const [owner, duration, ...rest] = lease.split(":");
    const ttl = Number(duration);
    const age =
      object?.serverDate && object.lastModified
        ? object.serverDate.getTime() - object.lastModified.getTime()
        : NaN;
    if (!owner || rest.length || !Number.isFinite(ttl) || ttl <= 0 || !Number.isFinite(age)) {
      throw new ConfigurationError(
        "The stored lease requires valid metadata and bucket timestamps",
      );
    }
    return owner !== holderId && age < ttl ? owner : undefined;
  }

  async function acquireSnapshot() {
    const startedAt = monotonicNow();
    for (;;) {
      const remote = await headObject();
      const owner = foreignHolder(remote);
      if (owner) {
        const waitMs = monotonicNow() - startedAt;
        emit({ type: "leaseWaiting", holderId: owner, waitMs });
        if (waitMs >= acquireTimeoutMs) throw new LeaseHeldError(owner, waitMs);
        await sleep(Math.min(100, acquireTimeoutMs - waitMs));
        continue;
      }
      if ((remote?.etag ?? null) !== current.etag || leaseState === "provisional") {
        const latest = await getObject();
        if ((latest?.etag ?? null) !== (remote?.etag ?? null) || foreignHolder(latest)) {
          const remaining = acquireTimeoutMs - (monotonicNow() - startedAt);
          if (remaining <= 0)
            throw new ConflictError("The database changed during lease acquisition");
          await sleep(Math.min(100, remaining));
          continue;
        }
        replace(snapshot(latest));
        verified();
      }
      objectMetadata = remote?.metadata;
      leaseState = "dormant";
      return;
    }
  }

  function insideSafetyWindow() {
    return !holderId || monotonicNow() - lastFlushConfirmedAt < safetyWindow;
  }

  function loseLease(cause: LeaseLossCause): never {
    if (!leaseError) {
      leaseError = new LeaseLostError(cause);
      leaseState = "poisoned";
      if (cause === "remoteConflict") counts.conflicts++;
      if (timer) clearTimeout(timer);
      timer = undefined;
      emit({ type: "leaseLost", cause });
      try {
        deferredWrites?.onConflict?.(leaseError);
      } catch (error) {
        emit({ type: "error", operation: "write", error });
      }
    }
    throw leaseError;
  }

  function checkLease() {
    if (leaseError) throw leaseError;
    if (!insideSafetyWindow()) loseLease("selfFence");
  }

  function snapshotBytes(staging: Snapshot): Uint8Array {
    const bytes = staging.file
      ? staging.file.export(staging.conn, maxDatabaseBytes)
      : staging.conn.serialize();
    checkSize(bytes);
    return bytes;
  }

  function metadataForPut(release: boolean) {
    if (!leaseValue) return undefined;
    const metadata = { ...objectMetadata };
    if (release) delete metadata[leaseKey];
    else metadata[leaseKey] = leaseValue;
    return metadata;
  }

  async function putDeferred(
    bytes: Uint8Array,
    etag: string | null,
    mode: "acquire" | "flush" | "release" | "cleanRelease",
  ) {
    const release = mode === "release" || mode === "cleanRelease";
    const metadata = metadataForPut(release);
    const condition = etag === null ? { ifNoneMatch: "*" as const } : { ifMatch: etag };
    const startedAt = monotonicNow();
    // Keep the failed attempt's start time so reconciliation cannot extend its safety window.
    let uncertain: { startedAt: number; error: unknown } | undefined;
    let attempts = 0;
    let retry = 0;
    for (;;) {
      if (mode !== "acquire") {
        if (mode === "cleanRelease" && !insideSafetyWindow()) return null;
        checkLease();
      }
      try {
        let confirmed: { etag: string };
        const attemptStartedAt = uncertain?.startedAt ?? monotonicNow();
        if (uncertain) {
          const latest = await getObject();
          if ((latest?.etag ?? null) === etag) {
            const failure = uncertain.error;
            uncertain = undefined;
            throw failure;
          }
          if (
            !latest ||
            !bytesEqual(latest.body, bytes) ||
            (holderId && latest.metadata?.[leaseKey] !== metadata?.[leaseKey])
          ) {
            throw new ConflictError();
          }
          confirmed = latest;
        } else {
          attempts++;
          counts.puts++;
          try {
            confirmed = await store.put(
              key,
              bytes,
              metadata === undefined ? condition : { ...condition, metadata },
            );
          } catch (error) {
            if (!(error instanceof ConflictError) && transient(error)) {
              uncertain = { startedAt: attemptStartedAt, error };
              continue;
            }
            throw error;
          }
        }
        if (leaseError) throw leaseError;
        lastFlushConfirmedAt = attemptStartedAt;
        verified();
        return { etag: confirmed.etag, attempts, durationMs: monotonicNow() - startedAt };
      } catch (error) {
        if (error instanceof ConflictError) {
          if (mode === "cleanRelease") return null;
          if (mode === "acquire") throw error;
          loseLease("remoteConflict");
        }
        if (error instanceof LeaseLostError || !transient(error)) throw error;
        if (mode === "acquire" && monotonicNow() - startedAt >= safetyWindow) {
          throw new AmbiguousWriteError(undefined, { cause: uncertain?.error ?? error });
        }
        if (!holderId && retry >= 5) {
          throw new AmbiguousWriteError(undefined, { cause: uncertain?.error ?? error });
        }
      }
      await sleep(Math.min(25 * 2 ** retry++, 1_000));
    }
  }

  function scheduleFlush() {
    if (
      closing ||
      leaseError ||
      timer ||
      flushIntervalMs === null ||
      dirtyVersion === flushedVersion
    )
      return;
    timer = setTimeout(() => {
      void flush()
        .catch((error: unknown) => {
          emit({ type: "error", operation: "write", error });
          if (error instanceof LeaseLostError && !deferredWrites?.onConflict) throw error;
        })
        .finally(() => {
          timer = undefined;
          scheduleFlush();
        });
    }, flushIntervalMs);
    timer.unref?.();
  }

  async function writeDeferred(item: PendingWrite) {
    if (leaseError) throw leaseError;
    const first = leaseState !== "active";
    if (first && holderId) await acquireSnapshot();
    if (!first) checkLease();
    const staging = openSnapshot(current.bytes, current.etag, current);
    const previous = current;
    let next = staging;
    try {
      const result = await applyWrite(staging.conn, item);
      if (!result.ok) {
        item.reject(result.error);
        return;
      }
      if (!first) checkLease();
      if (previous.etag === null) {
        const [pages] = staging.conn.get("PRAGMA page_count", [], true) as [number];
        if (pages === 0) staging.conn.exec("PRAGMA user_version = 0");
      }
      let bytes = snapshotBytes(staging);
      if (holderId && !store.versionsEveryPut && previous.etag !== null) {
        const priorBytes = previous.file ? previous.file.readImage() : previous.bytes!;
        if (bytesEqual(priorBytes, bytes)) {
          bytes = bumpChangeCounter(bytes);
          next = openSnapshot(bytes, previous.etag);
        }
      }
      if (first) {
        const confirmed = (await putDeferred(bytes, current.etag, "acquire"))!;
        next.etag = confirmed.etag;
        leaseState = "active";
        replaceDeferred(next, bytes);
        emit({ type: "commit", ...confirmed, byteLength: bytes.byteLength, batchSize: 1 });
        if (holderId) emit({ type: "leaseAcquired" });
      } else {
        next.etag = current.etag;
        replaceDeferred(next, bytes);
        dirtyVersion++;
        scheduleFlush();
      }
      item.resolve(result.value);
    } finally {
      if (staging !== current) closeSnapshot(staging.conn, staging.file);
      if (next !== staging && next !== current) closeSnapshot(next.conn, next.file);
    }
  }

  function replaceDeferred(next: Snapshot, bytes: Uint8Array) {
    next.bytes = next.file ? null : bytes;
    next.byteLength = bytes.byteLength;
    replace(next);
  }

  async function persistDeferred(version: number, mode: "flush" | "release" | "cleanRelease") {
    let bytes = current.file ? current.file.readImage() : current.bytes!;
    if (mode === "cleanRelease" && !store.versionsEveryPut) bytes = bumpChangeCounter(bytes);
    const confirmed = await putDeferred(bytes, current.etag, mode);
    if (!confirmed) return;
    current.etag = confirmed.etag;
    const batchSize = version - flushedVersion;
    flushedVersion = version;
    if (batchSize) emit({ type: "commit", ...confirmed, byteLength: bytes.byteLength, batchSize });
    if (mode !== "flush" && holderId) emit({ type: "leaseReleased" });
  }

  async function flush(): Promise<void> {
    if (closing) throw new DatabaseClosedError();
    await writeDrain;
    const target = dirtyVersion;
    if (leaseError) throw leaseError;
    while (flushedVersion < target) {
      if (closing) return closing;
      upload ??= persistDeferred(dirtyVersion, "flush").finally(() => {
        upload = undefined;
      });
      await upload;
    }
  }

  async function finishDeferred() {
    if (dirtyVersion !== flushedVersion) await persistDeferred(dirtyVersion, "release");
    else if (holderId && insideSafetyWindow()) await persistDeferred(dirtyVersion, "cleanRelease");
  }

  async function drainWrites() {
    try {
      while (queue.length) {
        const batch = queue.splice(0, groupCommit && !deferredWrites ? queue.length : 1);
        counts.batches++;
        try {
          if (deferredWrites) await writeDeferred(batch[0]);
          else await commitBatch(batch);
        } catch (error) {
          batch.forEach((item) => item.reject(error));
          emit({ type: "error", operation: "write", error });
        }
      }
    } finally {
      writeDrain = undefined;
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
    if (readOnly) rejectReadOnly();
    if (closing) return Promise.reject(new DatabaseClosedError());
    counts.writes++;
    return new Promise<T>((resolve, reject) => {
      queue.push({ run: fn, resolve: (value) => resolve(value as T), reject });
      writeDrain ??= Promise.resolve().then(drainWrites);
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
    flush,
    stats: () => ({
      ...counts,
      leaseState,
      etag: current.etag,
      byteLength: current.byteLength,
      lastVerifiedAt,
    }),
    close() {
      closing ??= Promise.resolve().then(async () => {
        if (timer) clearTimeout(timer);
        await Promise.allSettled([writeDrain, inFlightRefresh, ...pendingReads]);
        try {
          await upload;
          if (!leaseError && leaseState === "active") await finishDeferred();
        } catch (error) {
          emit({ type: "error", operation: "close", error });
          throw error;
        } finally {
          if (deferredWrites) leaseState = "closed";
          closeSnapshot(current.conn, current.file);
          removeWorkspace();
          if (!options.store) await store.close?.();
        }
      });
      return closing;
    },
  };
}
