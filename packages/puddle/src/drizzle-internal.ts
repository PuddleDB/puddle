import type { MigrationConfig, MigrationMeta } from "drizzle-orm/migrator";
import type { PuddleClient } from "./core.js";

export const migrationTargets = new WeakMap<
  object,
  {
    client: PuddleClient;
    apply(migrations: MigrationMeta[], config: MigrationConfig): Promise<void>;
  }
>();
