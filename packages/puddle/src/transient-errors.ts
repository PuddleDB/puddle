import { PuddleError, TransientStoreError } from "./errors.js";

export function isTransientStatus(status: number): boolean {
  return status === 500 || status === 502 || status === 503 || status === 504;
}

const transientNetworkCodes = new Set([
  "EAI_AGAIN",
  "ECONNABORTED",
  "ECONNREFUSED",
  "ECONNRESET",
  "EHOSTUNREACH",
  "ENETDOWN",
  "ENETUNREACH",
  "EPIPE",
  "ETIMEDOUT",
  "UND_ERR_CONNECT_TIMEOUT",
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_BODY_TIMEOUT",
  "UND_ERR_SOCKET",
]);

export function rethrowTransientTransportError(error: unknown): never {
  if (!(error instanceof PuddleError)) {
    const failure = error as { name?: string; code?: string; cause?: { code?: string } } | null;
    if (
      failure?.name === "TimeoutError" ||
      transientNetworkCodes.has(failure?.code ?? "") ||
      transientNetworkCodes.has(failure?.cause?.code ?? "")
    ) {
      throw new TransientStoreError(undefined, { cause: error });
    }
  }
  throw error;
}
