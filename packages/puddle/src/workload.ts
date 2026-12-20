import type { DeferredWriteOptions } from "./core.js";

/** Options for deferred writes and the writer lease. */
export type SingleWriterOptions = DeferredWriteOptions;
/** Freshness settings for cached reads. */
export interface CachedReadsOptions {
  /** Time in milliseconds before a read checks for a newer snapshot. */
  maxStalenessMs?: number;
  /** Whether stale reads wait for revalidation or return immediately. */
  readMode?: "revalidate" | "swr";
}
/** Optional freshness settings for a read-only client. */
export type ReadOnlyOptions = CachedReadsOptions;
/** Configuration returned by {@link singleWriter}. */
export type SingleWriterConfig = { maxStalenessMs: number; deferredWrites: DeferredWriteOptions };
/** Configuration returned by {@link cachedReads}. */
export type CachedReadsConfig = { maxStalenessMs: number; readMode: "revalidate" | "swr" };
/** Configuration returned by {@link readOnly}. */
export type ReadOnlyConfig = { readOnly: true } & ReadOnlyOptions;

/** Configure deferred writes with a lease and disable automatic freshness checks. */
export function singleWriter(options: SingleWriterOptions = {}): SingleWriterConfig {
  const lease =
    options.lease === false
      ? false
      : {
          ttlMs: options.lease?.ttlMs ?? 30_000,
          acquireTimeoutMs: options.lease?.acquireTimeoutMs ?? 10_000,
          safetyFactor: options.lease?.safetyFactor ?? 0.8,
        };
  return {
    maxStalenessMs: Infinity,
    deferredWrites: {
      flushIntervalMs: options.flushIntervalMs === undefined ? 1_000 : options.flushIntervalMs,
      lease,
      ...(options.onConflict === undefined ? {} : { onConflict: options.onConflict }),
    },
  };
}
/** Configure reads to revalidate snapshots after 15 seconds by default. */
export function cachedReads(options: CachedReadsOptions = {}): CachedReadsConfig {
  return {
    maxStalenessMs: options.maxStalenessMs ?? 15_000,
    readMode: options.readMode ?? "revalidate",
  };
}
/** Configure a client to reject writes, with optional freshness settings. */
export function readOnly(options: ReadOnlyOptions = {}): ReadOnlyConfig {
  return {
    readOnly: true,
    ...(options.maxStalenessMs === undefined ? {} : { maxStalenessMs: options.maxStalenessMs }),
    ...(options.readMode === undefined ? {} : { readMode: options.readMode }),
  };
}
