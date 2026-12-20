import { copyFileSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { LocalSqliteConnection } from "./engine.js";
import { ConfigurationError, DatabaseTooLargeError } from "./errors.js";

export function diskParent(disk: boolean | { dir?: string } | undefined): string | undefined {
  if (disk === undefined || disk === false) return;
  if (disk === true) return tmpdir();
  if (disk && typeof disk === "object") {
    if (disk.dir === undefined) return tmpdir();
    if (typeof disk.dir === "string" && disk.dir.trim()) return resolve(disk.dir);
  }
  throw new ConfigurationError("disk requires a boolean or an object with a non-empty dir");
}

export class DiskSnapshot {
  private readonly directory: string;
  readonly path: string;
  private readonly image: string;

  constructor(workspace: string) {
    this.directory = mkdtempSync(join(workspace, "snapshot-"));
    this.path = join(this.directory, "local.db");
    this.image = join(this.directory, "confirmed.db");
  }

  seed(bytes: Uint8Array | null, source?: DiskSnapshot) {
    if (source) copyFileSync(source.image, this.image);
    else if (bytes) writeFileSync(this.image, bytes);
    else return;
    copyFileSync(this.image, this.path);
  }

  export(conn: LocalSqliteConnection, maxBytes: number): Uint8Array {
    const journal = (conn.get("PRAGMA journal_mode", [], true) as [string])[0];
    if (journal === "wal") {
      // Leaving WAL checkpoints the main file and makes it readable by in-memory SQLite.
      const mode = (conn.get("PRAGMA journal_mode = DELETE", [], true) as [string])[0];
      if (mode !== "delete") throw new Error("Could not checkpoint the SQLite WAL");
    }
    try {
      if (statSync(this.path).size === 0) conn.exec("PRAGMA user_version = 0");
      const { size } = statSync(this.path);
      if (size > maxBytes) throw new DatabaseTooLargeError(size, maxBytes);
      copyFileSync(this.path, this.image);
      return readFileSync(this.image);
    } finally {
      if (journal === "wal") conn.exec("PRAGMA journal_mode = WAL");
    }
  }

  readImage(): Uint8Array {
    return readFileSync(this.image);
  }

  remove() {
    rmSync(this.directory, { recursive: true, force: true });
  }
}
