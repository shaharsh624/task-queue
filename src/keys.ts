import { Pool } from "pg";
import { generateApiKey } from "./api/auth";
import { API_ROLES, ApiRole } from "./job/types";
import { PostgresStore } from "./store/postgresStore";

// API key management from the command line (Phase 10). This is how the
// FIRST admin key is made: the API itself only lets an admin create keys.
//
// Usage:
//   npx ts-node src/keys.ts create --name=alice --role=admin
//   npx ts-node src/keys.ts list
//   npx ts-node src/keys.ts revoke --id=<uuid>
//
// In the compose stack: docker compose run --rm api node dist/keys.js create --name=me --role=admin
//
// The key is printed once by `create` and never stored: keep it.

const DB_URL = process.env.DATABASE_URL ?? "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

function arg(name: string): string | undefined {
  const prefix = `--${name}=`;
  return process.argv.find((a) => a.startsWith(prefix))?.slice(prefix.length);
}

async function main() {
  const command = process.argv[2];
  const pool = new Pool({ connectionString: DB_URL });
  const store = new PostgresStore(pool);
  try {
    switch (command) {
      case "create": {
        const name = arg("name");
        const role = arg("role") as ApiRole | undefined;
        if (!name || !role || !API_ROLES.includes(role)) {
          throw new Error(`usage: create --name=<name> --role=<${API_ROLES.join("|")}>`);
        }
        const { key, keyHash, keyPrefix } = generateApiKey();
        const created = await store.createApiKey({ name, role, keyHash, keyPrefix });
        console.log(`created ${created.role} key '${created.name}' (id ${created.id})`);
        console.log(`\n  ${key}\n`);
        console.log("This is the only time the key is shown. Store it somewhere safe.");
        break;
      }
      case "list": {
        const keys = await store.listApiKeys();
        if (keys.length === 0) console.log("no API keys");
        for (const k of keys) {
          const state = k.revokedAt ? `revoked ${k.revokedAt.toISOString()}` : "active";
          const used = k.lastUsedAt ? `last used ${k.lastUsedAt.toISOString()}` : "never used";
          console.log(`${k.id}  ${k.keyPrefix}…  ${k.role.padEnd(8)} ${k.name}  (${state}, ${used})`);
        }
        break;
      }
      case "revoke": {
        const id = arg("id");
        if (!id) throw new Error("usage: revoke --id=<uuid>");
        const key = await store.revokeApiKey(id);
        if (!key) throw new Error(`no key with id ${id}`);
        console.log(`revoked '${key.name}' (${key.role})`);
        break;
      }
      default:
        throw new Error("usage: keys.ts <create|list|revoke> [options]");
    }
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err.message ?? err);
  process.exitCode = 1;
});
