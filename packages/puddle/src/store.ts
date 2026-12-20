import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import {
  ConfigurationError,
  ConditionalWriteUnsupportedError,
  ConflictError,
  DatabaseTooLargeError,
  RateLimitError,
  TransientStoreError,
} from "./errors.js";
import { parseRetryAfterMs } from "./retry-after.js";
import { isTransientStatus, rethrowTransientTransportError } from "./transient-errors.js";

/** Object payload and opaque ETag returned by {@link ObjectStore.get}. */
export interface ObjectVersion {
  etag: string;
  serverDate?: Date;
  lastModified?: Date;
  metadata?: Record<string, string>;
}

export interface StoredObject extends ObjectVersion {
  body: Uint8Array;
}

export function parseObjectDate(value: string | null | undefined): Date | undefined {
  if (!value) return undefined;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/** Optional constraints passed to {@link ObjectStore.get}. */
export interface GetObjectOptions {
  /** Reject objects larger than this byte limit. Omit it or use `Infinity` for an uncapped read. */
  maxBytes?: number;
  /** Set to false to skip a separate metadata lookup on stores that require one. */
  includeMetadata?: boolean;
}

/** Conditional write precondition enforced atomically by {@link ObjectStore.put}. */
export type PutCondition = ({ ifMatch: string } | { ifNoneMatch: "*" }) & {
  metadata?: Record<string, string>;
};

/**
 * Minimal object storage interface for conditional writes.
 * Return `null` for missing objects on `head` and `get`; throw `ConflictError` on conditional
 * `put` mismatches, `RateLimitError` on throttling, and `TransientStoreError` on temporary
 * server or network failures to opt into Puddle's retry and replay policies.
 */
export interface ObjectStore {
  /** True if every replacement yields a new version even when its bytes are identical. */
  readonly versionsEveryPut?: boolean;
  head(key: string): Promise<(ObjectVersion & { size?: number }) | null>;
  get(key: string, options?: GetObjectOptions): Promise<StoredObject | null>;
  put(key: string, body: Uint8Array, condition: PutCondition): Promise<{ etag: string }>;
  delete?(key: string): Promise<void>;
  close?(): void | Promise<void>;
}

/** Configuration for {@link createS3ObjectStore}. */
export interface S3ObjectStoreConfig {
  /** Target S3 bucket name. */
  bucket: string;
  /** AWS region (for example `"us-east-1"`). */
  region?: string;
  /** Optional custom endpoint URL for S3-compatible stores such as Cloudflare R2. */
  endpoint?: string;
  /** Optional key prefix prepended to object keys. */
  prefix?: string;
  accessKeyId?: string;
  secretAccessKey?: string;
  sessionToken?: string;
  /** Enable path-style URLs for S3-compatible endpoints that require them. */
  forcePathStyle?: boolean;
  /** Bypass endpoint safety checks (for example GCS S3-interop rejection). */
  allowUnsupportedEndpoints?: boolean;
  /**
   * Optional pre-configured AWS SDK `S3Client`. Configure it with `maxAttempts: 1` so the SDK
   * cannot retry a `PutObject` whose response was lost.
   */
  client?: S3Client;
}

function requireEtag(etag: string | undefined): string {
  if (!etag?.trim())
    throw new ConditionalWriteUnsupportedError("The object store response omitted its ETag");
  return etag;
}

function matchesError(error: unknown, statuses: number[], names: string[]): boolean {
  const response = error as { name?: string; $metadata?: { httpStatusCode?: number } } | null;
  return (
    statuses.includes(response?.$metadata?.httpStatusCode ?? 0) ||
    names.includes(response?.name ?? "")
  );
}

function readRetryAfter(error: unknown): number | undefined {
  const headers = (error as { $response?: { headers?: Record<string, unknown> } } | null)?.$response
    ?.headers;
  if (!headers) return undefined;
  for (const [name, value] of Object.entries(headers)) {
    if (name.toLowerCase() === "retry-after" && typeof value === "string") {
      return parseRetryAfterMs(value);
    }
  }
  return undefined;
}

async function readObject<T>(read: () => Promise<T>): Promise<T | null> {
  try {
    return await read();
  } catch (error) {
    if (matchesError(error, [404], ["NoSuchKey", "NotFound"])) return null;
    if (matchesError(error, [429], ["TooManyRequests", "SlowDown"])) {
      throw new RateLimitError(undefined, { cause: error, retryAfterMs: readRetryAfter(error) });
    }
    const status = (error as { $metadata?: { httpStatusCode?: number } } | null)?.$metadata
      ?.httpStatusCode;
    if (status !== undefined && isTransientStatus(status)) {
      throw new TransientStoreError(undefined, {
        cause: error,
        retryAfterMs: readRetryAfter(error),
      });
    }
    return rethrowTransientTransportError(error);
  }
}

async function readBoundedBody(
  body: {
    transformToByteArray(): Promise<Uint8Array>;
    destroy?: () => void;
    [Symbol.asyncIterator]?: () => AsyncIterator<unknown>;
  },
  contentLength: number | undefined,
  maxBytes: number | undefined,
): Promise<Uint8Array> {
  if (maxBytes === undefined || maxBytes === Infinity) return body.transformToByteArray();
  if (contentLength !== undefined && contentLength > maxBytes) {
    body.destroy?.();
    throw new DatabaseTooLargeError(contentLength, maxBytes);
  }
  if (typeof body[Symbol.asyncIterator] === "function") {
    const chunks: Uint8Array[] = [];
    let total = 0;
    for await (const raw of body as AsyncIterable<unknown>) {
      const chunk =
        raw instanceof Uint8Array
          ? raw
          : typeof raw === "string"
            ? Buffer.from(raw)
            : Buffer.from(raw as ArrayBufferView as Uint8Array);
      total += chunk.byteLength;
      if (total > maxBytes) {
        body.destroy?.();
        throw new DatabaseTooLargeError(total, maxBytes);
      }
      chunks.push(chunk);
    }
    return Buffer.concat(chunks, total);
  }
  const bytes = await body.transformToByteArray();
  if (bytes.byteLength > maxBytes) {
    throw new DatabaseTooLargeError(bytes.byteLength, maxBytes);
  }
  return bytes;
}

/** Create an {@link ObjectStore} backed by `@aws-sdk/client-s3` with `maxAttempts: 1`. */
export function createS3ObjectStore(config: S3ObjectStoreConfig): ObjectStore {
  const {
    bucket,
    region,
    endpoint,
    prefix,
    accessKeyId,
    secretAccessKey,
    sessionToken,
    forcePathStyle,
  } = config;
  if (!bucket?.trim()) throw new ConfigurationError("An S3 bucket is required");
  if (Boolean(accessKeyId) !== Boolean(secretAccessKey) || (sessionToken && !accessKeyId)) {
    throw new ConfigurationError(
      "S3 access key ID and secret access key must be supplied together",
    );
  }
  if (endpoint) {
    let url: URL;
    try {
      url = new URL(endpoint);
    } catch {
      throw new ConfigurationError("The S3 endpoint must be a URL");
    }
    if (
      /(^|\.)storage\.googleapis\.com\.?$/.test(url.hostname) &&
      !config.allowUnsupportedEndpoints
    ) {
      throw new ConditionalWriteUnsupportedError(
        "Google Cloud Storage S3 interoperability does not support S3 conditional replacement. Use the native gcs option or createGcsObjectStore.",
      );
    }
  }
  const client =
    config.client ??
    new S3Client({
      region,
      endpoint,
      forcePathStyle,
      // A transport retry can turn a successful PUT with a lost response into a conflict.
      maxAttempts: 1,
      credentials:
        accessKeyId && secretAccessKey ? { accessKeyId, secretAccessKey, sessionToken } : undefined,
    });
  const location = (key: string) => ({
    Bucket: bucket,
    Key: prefix ? `${prefix.replace(/\/+$/, "")}/${key}` : key,
  });

  async function readVersion(command: HeadObjectCommand | GetObjectCommand) {
    let serverDate: Date | undefined;
    const captureDate =
      <Args, Result extends { response: unknown }>(next: (args: Args) => Promise<Result>) =>
      async (args: Args) => {
        const result = await next(args);
        const response = result.response as { headers?: Record<string, string> };
        serverDate = parseObjectDate(response?.headers?.date);
        return result;
      };
    const middleware = { step: "deserialize", name: "puddleServerDate" } as const;
    const send = async () => {
      if (command instanceof GetObjectCommand) {
        command.middlewareStack.add(captureDate, middleware);
        return client.send(command);
      }
      command.middlewareStack.add(captureDate, middleware);
      return client.send(command);
    };
    const result = await send();
    if (!result.ETag?.trim() && "Body" in result) {
      (result.Body as Parameters<typeof readBoundedBody>[0] | undefined)?.destroy?.();
    }
    return {
      result,
      version: {
        etag: requireEtag(result.ETag),
        serverDate,
        lastModified: result.LastModified,
        metadata: result.Metadata,
      },
    };
  }

  return {
    head: (key) =>
      readObject(async () => {
        const { result, version } = await readVersion(new HeadObjectCommand(location(key)));
        return { ...version, size: result.ContentLength };
      }),
    get: (key, options) =>
      readObject(async () => {
        const { result, version } = await readVersion(new GetObjectCommand(location(key)));
        if (!("Body" in result) || !result.Body)
          throw new Error("The S3 response omitted its body");
        const body = await readBoundedBody(
          result.Body as Parameters<typeof readBoundedBody>[0],
          result.ContentLength,
          options?.maxBytes,
        );
        return { body, ...version };
      }),
    async put(key, body, condition) {
      try {
        const result = await client.send(
          new PutObjectCommand({
            ...location(key),
            Body: body,
            Metadata: condition.metadata,
            IfMatch: "ifMatch" in condition ? condition.ifMatch : undefined,
            IfNoneMatch: "ifNoneMatch" in condition ? condition.ifNoneMatch : undefined,
          }),
        );
        return { etag: requireEtag(result.ETag) };
      } catch (error) {
        const attempts =
          (error as { $metadata?: { attempts?: number } } | null)?.$metadata?.attempts ?? 1;
        if (attempts === 1) {
          if (
            matchesError(error, [412, 409], ["PreconditionFailed", "ConditionalRequestConflict"])
          ) {
            throw new ConflictError(undefined, { cause: error });
          }
          if (matchesError(error, [429], ["TooManyRequests", "SlowDown"])) {
            throw new RateLimitError(undefined, {
              cause: error,
              retryAfterMs: readRetryAfter(error),
            });
          }
          const status = (error as { $metadata?: { httpStatusCode?: number } } | null)?.$metadata
            ?.httpStatusCode;
          if (status !== undefined && isTransientStatus(status)) {
            throw new TransientStoreError(undefined, {
              cause: error,
              retryAfterMs: readRetryAfter(error),
            });
          }
          return rethrowTransientTransportError(error);
        }
        throw error;
      }
    },
    async delete(key) {
      await client.send(new DeleteObjectCommand(location(key)));
    },
    close: () => {
      if (!config.client) client.destroy();
    },
  };
}

/**
 * Actively verify that `store` enforces both `If-None-Match: *` and `If-Match` preconditions
 * by writing, contesting, and deleting a temporary probe object at `probeKey`.
 */
export async function verifyStoreConditionalWrites(
  store: ObjectStore,
  probeKey: string,
): Promise<void> {
  const body = Uint8Array.of(1);
  let mayOwnProbe = true;
  let etag: string;
  try {
    try {
      ({ etag } = await store.put(probeKey, body, { ifNoneMatch: "*" }));
    } catch (error) {
      if (error instanceof ConflictError) mayOwnProbe = false;
      throw error;
    }
    for (const condition of [
      { ifMatch: /^\d+$/.test(etag) ? (etag === "1" ? "2" : "1") : '"puddle-cas-invalid-etag"' },
      { ifNoneMatch: "*" },
    ] as const) {
      try {
        await store.put(probeKey, body, condition);
      } catch (error) {
        if (error instanceof ConflictError) continue;
        throw error;
      }
      throw new ConditionalWriteUnsupportedError(
        "The object store accepted a write with a false precondition",
      );
    }
  } finally {
    if (mayOwnProbe) await store.delete?.(probeKey);
  }
}
