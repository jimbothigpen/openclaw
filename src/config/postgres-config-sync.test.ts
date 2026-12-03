import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { InMemoryRedisMock } from "../infra/redis/mock-client.js";
import {
  bootstrapPostgresRuntimeConfig,
  persistConfigToPostgresAndNotify,
  startClusterConfigSyncSubscriber,
  type RuntimeConfigStore,
  type RuntimeConfigSyncRecord,
} from "./postgres-config-sync.js";

function createInMemoryConfigStore(): RuntimeConfigStore {
  const rows = new Map<string, RuntimeConfigSyncRecord>();
  return {
    async ensureTable() {},
    async read(configKey) {
      return rows.get(configKey);
    },
    async upsert(params) {
      const prev = rows.get(params.configKey);
      const next: RuntimeConfigSyncRecord = {
        configKey: params.configKey,
        rawJson: params.rawJson,
        seedSha256: params.seedSha256 || prev?.seedSha256 || "",
        revision: (prev?.revision ?? 0) + 1,
        updatedAtMs: params.updatedAtMs,
      };
      rows.set(params.configKey, next);
      return next;
    },
    async withAdvisoryLock(_lockKey, fn) {
      return fn();
    },
    async close() {},
  };
}

describe("PostgreSQL + Redis writable runtime config sync", () => {
  const dirs: string[] = [];

  afterEach(() => {
    for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("seeds PostgreSQL on first boot, then prefers PG authoritative edits on subsequent boots", async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-pg-cfg-"));
    dirs.push(tmp);
    const seedPath = path.join(tmp, "seed.json");
    const configPath = path.join(tmp, "runtime", "openclaw.json");
    fs.writeFileSync(
      seedPath,
      JSON.stringify({ gateway: { port: 18789 }, version: "seed" }),
      "utf8",
    );

    const store = createInMemoryConfigStore();
    const env = {
      OPENCLAW_CONFIG_SEED_PATH: seedPath,
      OPENCLAW_CONFIG_PATH: configPath,
      OPENCLAW_POSTGRES_URL: "postgresql://user:pass@postgres.example.com:5432/openclaw",
    };

    const first = await bootstrapPostgresRuntimeConfig(env, { store });
    expect(first).toEqual({ bootstrapped: true, source: "seed", revision: 1 });
    expect(JSON.parse(fs.readFileSync(configPath, "utf8"))).toEqual({
      gateway: { port: 18789 },
      version: "seed",
    });

    // Simulate a Control UI save persisting a new model to the local mirror and PG.
    fs.writeFileSync(
      configPath,
      JSON.stringify({ gateway: { port: 18789 }, version: "ui-edited" }),
      "utf8",
    );
    const persisted = await persistConfigToPostgresAndNotify(configPath, env, {
      store,
      redis: null,
      replicaId: "replica-a",
    });
    expect(persisted).toEqual({ persisted: true, revision: 2 });

    // Simulate a fresh container boot with empty tmpfs: PG wins over seed file.
    fs.rmSync(configPath);
    const second = await bootstrapPostgresRuntimeConfig(env, { store });
    expect(second).toEqual({ bootstrapped: true, source: "postgres", revision: 2 });
    expect(JSON.parse(fs.readFileSync(configPath, "utf8"))).toEqual({
      gateway: { port: 18789 },
      version: "ui-edited",
    });

    // Force-seed overwrites PG when explicitly requested.
    const forced = await bootstrapPostgresRuntimeConfig(
      { ...env, OPENCLAW_CONFIG_SEED_FORCE: "1" },
      { store },
    );
    expect(forced).toEqual({ bootstrapped: true, source: "seed", revision: 3 });
    expect(JSON.parse(fs.readFileSync(configPath, "utf8"))).toEqual({
      gateway: { port: 18789 },
      version: "seed",
    });
  });

  it("propagates config writes to sibling replicas over Redis Pub/Sub without echo loops", async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-pg-sync-"));
    dirs.push(tmp);
    const configPathA = path.join(tmp, "a", "openclaw.json");
    const configPathB = path.join(tmp, "b", "openclaw.json");
    fs.mkdirSync(path.dirname(configPathA), { recursive: true });
    fs.mkdirSync(path.dirname(configPathB), { recursive: true });
    fs.writeFileSync(configPathA, '{"model":"initial"}', "utf8");
    fs.writeFileSync(configPathB, '{"model":"initial"}', "utf8");

    const store = createInMemoryConfigStore();
    const redis = new InMemoryRedisMock();

    const stopB = startClusterConfigSyncSubscriber({
      redis,
      replicaId: "replica-b",
      env: { OPENCLAW_CONFIG_PATH: configPathB },
      createStore: async () => store,
    });

    fs.writeFileSync(configPathA, '{"model":"updated-from-a"}', "utf8");
    await persistConfigToPostgresAndNotify(
      configPathA,
      { OPENCLAW_CONFIG_PATH: configPathA },
      { store, redis, replicaId: "replica-a" },
    );

    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(fs.readFileSync(configPathB, "utf8")).toBe('{"model":"updated-from-a"}');
    stopB();
  });
});
