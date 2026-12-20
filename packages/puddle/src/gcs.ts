import { randomUUID, sign } from "node:crypto";
import { readFile } from "node:fs/promises";
import {
  ConditionalWriteUnsupportedError,
  ConfigurationError,
  ConflictError,
  DatabaseTooLargeError,
  RateLimitError,
  TransientStoreError,
} from "./errors.js";
import { parseRetryAfterMs } from "./retry-after.js";
import { parseObjectDate, type ObjectStore } from "./store.js";
import { isTransientStatus, rethrowTransientTransportError } from "./transient-errors.js";

const storageEndpoint = "https://storage.googleapis.com";
const tokenEndpoint = "https://oauth2.googleapis.com/token";
const metadataEndpoint =
  "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
const jwtGrant = "urn:ietf:params:oauth:grant-type:jwt-bearer";

/** Service account credentials for an OAuth 2.0 JWT exchange. */
export interface GcsServiceAccount {
  /** Service account email used as the JWT issuer. */
  client_email: string;
  /** PEM-encoded RSA private key used to sign the JWT. */
  private_key: string;
  /** OAuth token URL. Defaults to `https://oauth2.googleapis.com/token`. */
  token_uri?: string;
}

/** Configuration for {@link createGcsObjectStore}. */
export interface GcsObjectStoreConfig {
  /** Non-empty target bucket name. */
  bucket: string;
  /** Optional prefix prepended to each object key with a single separator. */
  prefix?: string;
  /** HTTP(S) API base URL. Defaults to `https://storage.googleapis.com`. */
  endpoint?: string;
  /** Static bearer token. Takes precedence over other credentials. */
  accessToken?: string;
  /** Called per request if no static token is configured. */
  getAccessToken?: () => string | Promise<string>;
  /** Service account object or JSON string used to obtain a bearer token. */
  serviceAccount?: GcsServiceAccount | string;
  /** Service account JSON file. At the default endpoint, falls back to GOOGLE_APPLICATION_CREDENTIALS. */
  credentialsFile?: string;
  /** Metadata token URL. With no other credentials, the default endpoint uses the GCP metadata server. */
  metadataUrl?: string;
  /** Fetch implementation for storage requests and token acquisition. Defaults to global fetch. */
  fetch?: typeof fetch;
  /** Clock returning Unix time in milliseconds. Defaults to Date.now. */
  now?: () => number;
}

function httpUrl(value: string, name: string): URL {
  const url = URL.canParse(value) ? new URL(value) : null;
  if (!url || (url.protocol !== "https:" && url.protocol !== "http:")) {
    throw new ConfigurationError(`${name} must be an HTTP(S) URL`);
  }
  return url;
}

function parseAccount(value: GcsServiceAccount | string): GcsServiceAccount {
  let account: Partial<GcsServiceAccount> | null;
  try {
    account = typeof value === "string" ? JSON.parse(value) : value;
  } catch {
    throw new ConfigurationError("GCS service account credentials must be valid JSON");
  }
  if (
    typeof account?.client_email !== "string" ||
    !account.client_email.trim() ||
    typeof account.private_key !== "string" ||
    !account.private_key.trim() ||
    (account.token_uri !== undefined && typeof account.token_uri !== "string")
  ) {
    throw new ConfigurationError(
      "GCS service account credentials require client_email and private_key and accept an optional token_uri",
    );
  }
  return { ...account, client_email: account.client_email, private_key: account.private_key };
}

function encodeJwtPart(value: object): string {
  return Buffer.from(JSON.stringify(value)).toString("base64url");
}

function exchangeAccount(
  account: GcsServiceAccount,
  fetchRequest: typeof fetch,
  now: () => number,
) {
  const url = httpUrl(account.token_uri ?? tokenEndpoint, "The GCS OAuth token endpoint").href;
  const iat = Math.floor(now() / 1000);
  const claims = encodeJwtPart({
    iss: account.client_email,
    scope: "https://www.googleapis.com/auth/devstorage.read_write",
    aud: url,
    iat,
    exp: iat + 3600,
  });
  const signedData = `${encodeJwtPart({ alg: "RS256", typ: "JWT" })}.${claims}`;
  const signature = sign("RSA-SHA256", Buffer.from(signedData), account.private_key);
  return fetchRequest(url, {
    method: "POST",
    redirect: "error",
    body: new URLSearchParams({
      grant_type: jwtGrant,
      assertion: `${signedData}.${signature.toString("base64url")}`,
    }),
  });
}

async function discardBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => {});
}

function createTokenSupplier(
  config: GcsObjectStoreConfig,
  fetchRequest: typeof fetch,
  useDefaultCredentials: boolean,
): () => string | undefined | Promise<string> {
  if (config.accessToken !== undefined) return () => config.accessToken;
  if (config.getAccessToken) return config.getAccessToken;
  const account =
    config.serviceAccount === undefined ? undefined : parseAccount(config.serviceAccount);
  const credentialsFile =
    config.credentialsFile ??
    (useDefaultCredentials ? process.env.GOOGLE_APPLICATION_CREDENTIALS || undefined : undefined);
  const metadataUrl = config.metadataUrl ?? (useDefaultCredentials ? metadataEndpoint : undefined);
  if (!account && credentialsFile === undefined && metadataUrl === undefined)
    return () => undefined;

  const now = config.now ?? Date.now;
  let cached: { token: string; refreshAt: number } | undefined;
  let pending: Promise<string> | undefined;

  async function refreshToken(): Promise<string> {
    const started = now();
    let response: Response;
    if (account || credentialsFile !== undefined) {
      const credentials = account ?? parseAccount(await readFile(credentialsFile!, "utf8"));
      response = await exchangeAccount(credentials, fetchRequest, now);
    } else {
      const url = httpUrl(metadataUrl!, "The GCS metadata token endpoint");
      response = await fetchRequest(url.href, {
        headers: { "Metadata-Flavor": "Google" },
        redirect: "error",
      });
    }
    if (!response.ok) {
      await discardBody(response);
      throw new Error(`GCS token request failed with HTTP ${response.status}`);
    }
    const { access_token, expires_in } = (await response.json()) as {
      access_token?: unknown;
      expires_in?: unknown;
    };
    if (
      typeof access_token !== "string" ||
      !access_token.trim() ||
      typeof expires_in !== "number" ||
      !Number.isFinite(expires_in) ||
      expires_in <= 0
    ) {
      throw new Error("The GCS token response requires an access token and positive expiry");
    }
    cached = { token: access_token, refreshAt: started + expires_in * 1000 - 60_000 };
    return cached.token;
  }

  return () => {
    if (cached && now() < cached.refreshAt) return cached.token;
    return (pending ??= refreshToken().finally(() => {
      pending = undefined;
    }));
  };
}

function requireGeneration(value: unknown): string {
  if (typeof value !== "string" || !value.trim()) {
    throw new ConditionalWriteUnsupportedError("The GCS response omitted its object generation");
  }
  return value;
}

async function readBody(response: Response, maxBytes: number | undefined): Promise<Uint8Array> {
  if (maxBytes === undefined || maxBytes === Infinity)
    return new Uint8Array(await response.arrayBuffer());
  const contentLength = Number(response.headers.get("content-length"));
  if (contentLength > maxBytes) {
    await discardBody(response);
    throw new DatabaseTooLargeError(contentLength, maxBytes);
  }
  if (!response.body) return new Uint8Array();
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new DatabaseTooLargeError(total, maxBytes);
      }
      chunks.push(value);
    }
    return Buffer.concat(chunks, total);
  } finally {
    reader.releaseLock();
  }
}

/**
 * Create an object store backed by the Google Cloud Storage JSON API v1.
 * The store exposes generations as ETags and applies `ifGenerationMatch` on every write.
 * Uploads are sent once so the caller can reconcile ambiguous write outcomes.
 */
export function createGcsObjectStore(config: GcsObjectStoreConfig): ObjectStore {
  if (!config.bucket?.trim()) throw new ConfigurationError("A GCS bucket is required");
  const endpoint = httpUrl(config.endpoint ?? storageEndpoint, "The GCS endpoint");
  if (endpoint.search || endpoint.hash) {
    throw new ConfigurationError("The GCS endpoint must not contain a query or fragment");
  }
  const base = endpoint.href.replace(/\/+$/, "");
  const prefix = config.prefix?.replace(/\/+$/, "");
  const fetchRequest = config.fetch ?? fetch;
  const now = config.now ?? Date.now;
  const getToken = createTokenSupplier(config, fetchRequest, base === storageEndpoint);
  const bucketPath = `/storage/v1/b/${encodeURIComponent(config.bucket)}/o`;
  const name = (key: string) => encodeURIComponent(prefix ? `${prefix}/${key}` : key);
  const objectUrl = (key: string) => `${base}${bucketPath}/${name(key)}`;

  async function request(url: string, init?: RequestInit): Promise<Response> {
    const headers = new Headers(init?.headers);
    const token = await getToken();
    if (token !== undefined) headers.set("Authorization", `Bearer ${token}`);
    return fetchRequest(url, { ...init, headers, redirect: "error" });
  }

  async function unexpected(response: Response, operation: string): Promise<never> {
    await discardBody(response);
    throw Object.assign(new Error(`GCS ${operation} failed with HTTP ${response.status}`), {
      status: response.status,
    });
  }

  async function readObject<T>(
    operation: string,
    url: string,
    decode: (response: Response) => Promise<T>,
    matchGeneration = false,
  ): Promise<T | null> {
    try {
      const response = await request(url);
      if (response.status === 200) return await decode(response);
      await discardBody(response);
      if (response.status === 404 || (matchGeneration && response.status === 412)) return null;
      const message = `GCS ${operation} failed with HTTP ${response.status}`;
      const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), now());
      if (response.status === 429) throw new RateLimitError(message, { retryAfterMs });
      if (isTransientStatus(response.status)) {
        throw new TransientStoreError(message, { retryAfterMs });
      }
      throw Object.assign(new Error(message), { status: response.status });
    } catch (error) {
      return rethrowTransientTransportError(error);
    }
  }

  async function lookup(key: string, generation?: string) {
    const match =
      generation === undefined ? "" : `&ifGenerationMatch=${encodeURIComponent(generation)}`;
    return readObject(
      "metadata lookup",
      `${objectUrl(key)}?fields=generation,size,updated,metadata${match}`,
      async (response) => {
        const object = (await response.json()) as {
          generation?: unknown;
          size?: string;
          updated?: string;
          metadata?: Record<string, string>;
        };
        return {
          etag: requireGeneration(object.generation),
          size: object.size === undefined ? undefined : Number(object.size),
          serverDate: parseObjectDate(response.headers.get("date")),
          lastModified: parseObjectDate(object.updated),
          metadata: object.metadata,
        };
      },
      generation !== undefined,
    );
  }

  return {
    versionsEveryPut: true,
    head: (key) => lookup(key),
    async get(key, options) {
      for (;;) {
        const downloaded = await readObject(
          "download",
          `${objectUrl(key)}?alt=media`,
          async (response) => {
            const generation = response.headers.get("x-goog-generation");
            if (!generation?.trim()) await discardBody(response);
            const etag = requireGeneration(generation);
            return {
              body: await readBody(response, options?.maxBytes),
              etag,
              serverDate: parseObjectDate(response.headers.get("date")),
              lastModified: parseObjectDate(response.headers.get("last-modified")),
            };
          },
        );
        if (!downloaded || options?.includeMetadata === false) return downloaded;
        const { body, etag } = downloaded;
        const version = await lookup(key, etag);
        if (version?.etag === etag) {
          return {
            body,
            etag,
            serverDate: version.serverDate,
            lastModified: version.lastModified,
            metadata: version.metadata,
          };
        }
      }
    },
    async put(key, body, condition) {
      const match = "ifNoneMatch" in condition ? "0" : condition.ifMatch;
      if (!match?.trim())
        throw new ConfigurationError("GCS conditional writes require a generation");
      const content = Buffer.from(body.buffer, body.byteOffset, body.byteLength);
      const boundary = condition.metadata === undefined ? undefined : randomUUID();
      const contentType = boundary
        ? `multipart/related; boundary=${boundary}`
        : "application/octet-stream";
      const payload = boundary
        ? Buffer.concat([
            Buffer.from(`--${boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n`),
            Buffer.from(JSON.stringify({ metadata: condition.metadata })),
            Buffer.from(`\r\n--${boundary}\r\nContent-Type: application/octet-stream\r\n\r\n`),
            content,
            Buffer.from(`\r\n--${boundary}--\r\n`),
          ])
        : content;
      const url = `${base}/upload${bucketPath}?uploadType=${boundary ? "multipart" : "media"}&name=${name(key)}&ifGenerationMatch=${encodeURIComponent(match)}`;
      try {
        const response = await request(url, {
          method: "POST",
          headers: { "Content-Type": contentType },
          body: payload as BodyInit,
        });
        if (response.status === 412 || response.status === 409) {
          await discardBody(response);
          throw new ConflictError();
        }
        if (response.status === 429) {
          const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), now());
          await discardBody(response);
          throw new RateLimitError(undefined, { retryAfterMs });
        }
        if (isTransientStatus(response.status)) {
          const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), now());
          await discardBody(response);
          throw new TransientStoreError(`GCS upload failed with HTTP ${response.status}`, {
            retryAfterMs,
          });
        }
        if (response.status !== 200) return unexpected(response, "upload");
        const { generation } = (await response.json()) as { generation?: unknown };
        return { etag: requireGeneration(generation) };
      } catch (error) {
        return rethrowTransientTransportError(error);
      }
    },
    async delete(key) {
      const response = await request(objectUrl(key), { method: "DELETE" });
      if (response.status !== 204 && response.status !== 404) return unexpected(response, "delete");
      await discardBody(response);
    },
  };
}
