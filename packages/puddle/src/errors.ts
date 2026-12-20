/** Base class for all errors thrown by Puddle, carrying a stable machine-readable `code`. */
export class PuddleError extends Error {
  constructor(
    public readonly code: string,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Thrown when client, bucket, or runtime configuration is invalid. */
export class ConfigurationError extends PuddleError {
  constructor(message: string) {
    super("CONFIGURATION", message);
  }
}

/** Thrown when the backing object store does not enforce required conditional write semantics. */
export class ConditionalWriteUnsupportedError extends PuddleError {
  constructor(message: string) {
    super("CONDITIONAL_WRITE_UNSUPPORTED", message);
  }
}

/** Thrown when conditional PUT preconditions (`412`/`409`) fail and retries are exhausted. */
export class ConflictError extends PuddleError {
  readonly attempts?: number;
  readonly lastEtag?: string | null;

  constructor(
    message = "The object changed during a conditional write",
    options?: ErrorOptions & {
      attempts?: number;
      lastEtag?: string | null;
    },
  ) {
    super("CONFLICT", message, options);
    this.attempts = options?.attempts;
    this.lastEtag = options?.lastEtag;
  }
}

/**
 * Thrown when the backing object store rejects a request due to rate limiting (`429` or `503 SlowDown`)
 * and retries are disabled or exhausted.
 */
export class RateLimitError extends PuddleError {
  readonly attempts?: number;
  readonly retryAfterMs?: number;

  constructor(
    message = "The object store rate-limited the request",
    options?: ErrorOptions & {
      attempts?: number;
      retryAfterMs?: number;
    },
  ) {
    super("RATE_LIMIT", message, options);
    this.attempts = options?.attempts;
    this.retryAfterMs = options?.retryAfterMs;
  }
}

/**
 * Thrown when the backing object store fails temporarily (`500`/`502`/`503`/`504` or a recognized
 * network/timeout error) and retries are disabled or exhausted.
 */
export class TransientStoreError extends PuddleError {
  readonly attempts?: number;
  readonly retryAfterMs?: number;

  constructor(
    message = "The object store request failed temporarily",
    options?: ErrorOptions & {
      attempts?: number;
      retryAfterMs?: number;
    },
  ) {
    super("TRANSIENT_STORE", message, options);
    this.attempts = options?.attempts;
    this.retryAfterMs = options?.retryAfterMs;
  }
}

/** Thrown when a downloaded or serialized SQLite snapshot exceeds `maxDatabaseBytes`. */
export class DatabaseTooLargeError extends PuddleError {
  constructor(
    public readonly byteLength: number,
    public readonly maxDatabaseBytes: number,
  ) {
    super(
      "DATABASE_TOO_LARGE",
      `SQLite snapshot is ${byteLength} bytes (limit ${maxDatabaseBytes})`,
    );
  }
}

/** Thrown when an operation is invoked after {@link PuddleClient.close} has started. */
export class DatabaseClosedError extends PuddleError {
  constructor() {
    super("DATABASE_CLOSED", "The Puddle client is closing or closed");
  }
}

/** Thrown when bytes loaded from object storage are not a valid SQLite 3 database file. */
export class InvalidDatabaseError extends PuddleError {
  constructor(options?: ErrorOptions) {
    super("INVALID_DATABASE", "The stored object is not a valid SQLite database", options);
  }
}

/**
 * Thrown when an upload failed with a transport/server error and follow-up reconciliation could
 * not determine whether the remote object committed the snapshot. Callers must not assume the
 * write was discarded before refreshing and inspecting remote state.
 */
export class AmbiguousWriteError extends PuddleError {
  constructor(
    message = "The remote write outcome could not be confirmed; refresh before retrying non-idempotent work",
    options?: ErrorOptions,
  ) {
    super("AMBIGUOUS_WRITE", message, options);
  }
}

/** The database remained leased by another writer through the acquisition timeout. */
export class LeaseHeldError extends PuddleError {
  constructor(
    public readonly holderId: string,
    public readonly waitMs: number,
  ) {
    super(
      "LEASE_HELD",
      `Writer ${holderId} still holds the database lease after ${Math.round(waitMs)} ms. Verify single-writer ownership and call client.close() on SIGTERM. If graceful drain takes longer than the acquisition timeout, raise acquireTimeoutMs.`,
    );
  }
}

export type LeaseLossCause = "selfFence" | "remoteConflict";

/** The client can no longer safely persist its buffered writes. */
export class LeaseLostError extends PuddleError {
  constructor(
    public readonly cause: LeaseLossCause,
    options?: ErrorOptions,
  ) {
    const reason =
      cause === "selfFence"
        ? "The client exceeded its local monotonic lease safety window."
        : "The object store rejected the conditional write with a 412/409 conflict. Another writer may have taken over.";
    super(
      "LEASE_LOST",
      `${reason} This client is permanently poisoned. Reopen the database and reconcile any unflushed writes before retrying.`,
      options,
    );
  }
}
