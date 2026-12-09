import type { MigrationConfig, MigrationMeta } from "drizzle-orm/migrator";
import { migrationTargets } from "./drizzle-internal.js";
import type { PuddleDatabase } from "./drizzle.js";
import { ConfigurationError } from "./errors.js";

/** Drizzle journal and SQL generated for bundled migrations. */
export interface BundledMigrationsConfig {
  journal: { entries: { idx: number; when: number; tag: string; breakpoints: boolean }[] };
  migrations: Record<string, string>;
  migrationsTable?: string;
}

export type PuddleMigrationConfig = MigrationConfig | BundledMigrationsConfig;

function readBundledMigrations(config: BundledMigrationsConfig): MigrationMeta[] {
  return config.journal.entries.map((entry) => {
    const key = `m${String(entry.idx).padStart(4, "0")}`;
    const query = config.migrations[key];
    if (!Object.hasOwn(config.migrations, key) || typeof query !== "string") {
      throw new Error(`Missing SQL for bundled migration "${entry.tag}" (key "${key}")`);
    }
    return {
      sql: query.split("--> statement-breakpoint"),
      bps: entry.breakpoints,
      folderMillis: entry.when,
      hash: "",
    };
  });
}

/** Apply pending migrations from a Drizzle folder or bundle to a Puddle database. */
export async function migrate<TSchema extends Record<string, unknown>>(
  db: PuddleDatabase<TSchema>,
  config: PuddleMigrationConfig,
): Promise<void> {
  const target = migrationTargets.get(db);
  if (!target) throw new ConfigurationError("migrate requires a Puddle-backed Drizzle database");

  const migrations =
    "migrationsFolder" in config
      ? (await import("drizzle-orm/migrator")).readMigrationFiles(config)
      : readBundledMigrations(config);
  if (migrations.length === 0) return;

  const table = config.migrationsTable ?? "__drizzle_migrations";
  const pending = await target.client.read((conn) => {
    const exists = conn.get(
      "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
      [table],
    );
    if (!exists) return true;

    const identifier = `"${table.replaceAll('"', '""')}"`;
    const latest = conn.get(
      `SELECT created_at FROM ${identifier} ORDER BY created_at DESC LIMIT 1`,
      [],
      true,
    ) as unknown[] | undefined;
    return !latest || migrations.some((migration) => Number(latest[0]) < migration.folderMillis);
  });

  if (pending) {
    await target.apply(migrations, {
      migrationsFolder: "migrationsFolder" in config ? config.migrationsFolder : "",
      migrationsTable: table,
    });
  }
}
