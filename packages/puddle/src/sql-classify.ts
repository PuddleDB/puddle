import { ConfigurationError } from "./errors.js";

const mutatingPragmas = new Set([
  "incremental_vacuum",
  "optimize",
  "shrink_memory",
  "wal_checkpoint",
]);

export function isReadOnlySql(sql: string): boolean {
  const tokens = [
    ...sql.matchAll(
      /--[^\r\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]|[\w$]+|[^\s]/g,
    ),
  ]
    .map(([token]) => token.toUpperCase())
    .filter((token) => !token.startsWith("--") && !token.startsWith("/*"));
  const end = tokens.indexOf(";");
  if (end >= 0 && end < tokens.length - 1) return false;

  let command = tokens[0];
  if (command === "WITH") {
    let depth = 0;
    for (let i = 1; i < tokens.length; i++) {
      if (tokens[i] === "(") depth++;
      else if (tokens[i] === ")") depth--;
      else if (
        depth === 0 &&
        ["SELECT", "VALUES", "INSERT", "UPDATE", "DELETE", "REPLACE"].includes(tokens[i])
      ) {
        command = tokens[i];
        break;
      }
    }
  }
  if (command === "PRAGMA") {
    const name = (tokens[2] === "." ? tokens[3] : tokens[1]) ?? "";
    return (
      !tokens.includes("=") &&
      !tokens.includes("(") &&
      !mutatingPragmas.has(name.replace(/^[`"'[ ]|[`"'\]]$/g, "").toLowerCase())
    );
  }
  return ["SELECT", "EXPLAIN", "VALUES"].includes(command);
}

export function rejectReadOnly(): never {
  throw new ConfigurationError(
    "This client is read-only. Open a writable client to execute mutations.",
  );
}

export function assertReadOnlySql(sql: string): void {
  if (!isReadOnlySql(sql)) rejectReadOnly();
}
