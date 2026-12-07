import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const current = JSON.parse(readFileSync("package.json", "utf8"));
const temp = mkdtempSync(join(tmpdir(), "puddle-consumer-"));
const run = (cmd, args, cwd = temp) => execFileSync(cmd, args, { cwd, stdio: "inherit" });

try {
  const packagesDir = join(root, "packages");
  const pkgDirs = readdirSync(packagesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name)
    .sort();

  const dependencies = {};
  for (const dirName of pkgDirs) {
    const dir = join(packagesDir, dirName);
    const manifest = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    const before = new Set(readdirSync(temp));
    run("pnpm", ["pack", "--pack-destination", temp], dir);
    const created = readdirSync(temp).filter((file) => file.endsWith(".tgz") && !before.has(file));
    if (created.length !== 1) {
      throw new Error(`Expected 1 packed tarball for ${manifest.name}, found ${created.length}`);
    }
    const tarball = join(temp, created[0]);
    const packedManifest = execFileSync("tar", ["-xOf", tarball, "package/package.json"], {
      encoding: "utf8",
    });
    if (packedManifest.includes('"workspace:')) {
      throw new Error(`${manifest.name}: packed package.json still contains workspace: protocol`);
    }
    dependencies[manifest.name] = `file:${tarball}`;
  }

  const consumerDevDeps = {};
  for (const dep of ["drizzle-orm", "@types/node", "@types/bun"]) {
    if (current.devDependencies?.[dep]) {
      consumerDevDeps[dep] = current.devDependencies[dep];
    }
  }

  writeFileSync(
    join(temp, "package.json"),
    JSON.stringify({
      private: true,
      type: "module",
      pnpm: { overrides: dependencies },
      dependencies,
      devDependencies: consumerDevDeps,
    }),
  );
  writeFileSync(join(temp, "pnpm-workspace.yaml"), JSON.stringify({ overrides: dependencies }));
  run("pnpm", ["install", "--ignore-scripts", "--no-frozen-lockfile"]);

  const exportEntries = Object.entries(current.exports ?? {});
  const nodeRuntimeEntries = exportEntries
    .filter(([key]) => key !== "./bun" && key !== "./better-sqlite3")
    .map(([key]) => current.name + (key === "." ? "" : key.slice(1)));

  const mjsFile = join(temp, "consumer.mjs");
  writeFileSync(
    mjsFile,
    nodeRuntimeEntries
      .map((entry, i) => `import * as e${i} from ${JSON.stringify(entry)}; void e${i};`)
      .join("\n") + "\n",
  );
  run(process.execPath, [mjsFile]);

  const tsEntries = exportEntries
    .filter(([key]) => key !== "./better-sqlite3")
    .map(([key]) => current.name + (key === "." ? "" : key.slice(1)));
  const mtsFile = join(temp, "consumer.mts");
  writeFileSync(
    mtsFile,
    tsEntries
      .map((entry, i) => `import * as e${i} from ${JSON.stringify(entry)}; void e${i};`)
      .join("\n") + "\n",
  );
  run(
    "pnpm",
    [
      "exec",
      "tsc",
      "--noEmit",
      "--strict",
      "--skipLibCheck",
      "--target",
      "es2022",
      "--module",
      "nodenext",
      "--moduleResolution",
      "nodenext",
      mtsFile,
    ],
    root,
  );

  if (current.name === "@puddledb/puddle") {
    writeFileSync(
      join(temp, "smoke.mjs"),
      `import assert from "node:assert/strict";
import { sql } from "drizzle-orm";
import { ConflictError } from "@puddledb/puddle";
import { open, drizzle } from "@puddledb/puddle/node";

function createMemoryStore() {
  const objects = new Map();
  let seq = 0;
  return {
    async get(key) {
      const entry = objects.get(key);
      if (!entry) return null;
      return { body: new Uint8Array(entry.body), etag: entry.etag };
    },
    async head(key) {
      const entry = objects.get(key);
      return entry ? { etag: entry.etag, size: entry.body.byteLength } : null;
    },
    async put(key, body, condition) {
      const existing = objects.get(key);
      if ("ifNoneMatch" in condition) {
        if (existing) throw new ConflictError("Precondition failed", { attempts: 1, lastEtag: existing.etag });
      } else if (!existing || existing.etag !== condition.ifMatch) {
        throw new ConflictError("Precondition failed", { attempts: 1, lastEtag: existing?.etag ?? null });
      }
      const etag = \`"v\${++seq}"\`;
      objects.set(key, { body: new Uint8Array(body), etag });
      return { etag };
    },
    async delete(key) {
      objects.delete(key);
    },
  };
}

const store = createMemoryStore();
const client = await open({ store, key: "smoke.db" });
try {
  await client.transact((conn) => {
    conn.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
    conn.run("INSERT INTO items (name) VALUES (?)", ["hello"]);
  });
  const rows = await client.all("SELECT name FROM items");
  assert.equal((await client.get("SELECT name FROM items WHERE name = ?", ["hello"]))?.name, "hello");
  assert.deepEqual(rows.map((r) => r.name), ["hello"]);
} finally {
  await client.close();
}

const { db, close } = await drizzle({ store, key: "smoke.db" });
try {
  const rows = await db.all(sql\`SELECT name FROM items\`);
  assert.deepEqual(rows.map((r) => r.name), ["hello"]);
} finally {
  await close();
}
`,
    );
    run(process.execPath, ["smoke.mjs"]);
  }

  console.log(`Verified packed consumer: ${current.name}`);
} finally {
  rmSync(temp, { recursive: true, force: true });
}
