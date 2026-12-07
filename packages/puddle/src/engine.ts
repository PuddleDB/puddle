/** Row mutation metadata returned by {@link LocalSqliteConnection.run}. */
export interface RunResult {
  changes: number;
  lastInsertRowid: number | bigint;
}

/** Synchronous SQLite connection passed to `read` and `transact` callbacks. */
export interface LocalSqliteConnection {
  exec(sql: string): void;
  run(sql: string, params?: unknown[]): RunResult;
  all(sql: string, params?: unknown[], arrayMode?: boolean): unknown[];
  get(sql: string, params?: unknown[], arrayMode?: boolean): unknown;
  serialize(): Uint8Array;
  isInTransaction(): boolean;
  close(): void;
}

/** Factory that opens an in-memory SQLite connection, optionally hydrated from snapshot bytes. */
export interface LocalSqliteEngine {
  open(bytes: Uint8Array | null): LocalSqliteConnection;
  /** Open a SQLite file at the supplied path, creating it if absent. */
  openFile?(path: string): LocalSqliteConnection;
}
