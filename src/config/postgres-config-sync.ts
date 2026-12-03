import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { resolveClusterReplicaId } from "../gateway/cluster/replica-registry.js";
import { getEnvOrFile } from "../infra/env-secret-files.js";
import { isTruthyEnvValue } from "../infra/env.js";
import { getSharedRedisClient, type RedisClientLike } from "../infra/redis/client.js";

const CONFIG_SYNC_CHANNEL = "cluster:config-sync";
const DEFAULT_CONFIG_KEY = "default";
const DEFAULT_SCHEMA_PREFIX = "openclaw";
const PG_CONNECT_TIMEOUT_MS = 10_000;

export type RuntimeConfigSyncRecord = {
  configKey: string;
  rawJson: string;
  seedSha256: string;
  revision: number;
  updatedAtMs: number;
};

export type RuntimeConfigStore = {
  ensureTable(): Promise<void>;
  read(configKey: string): Promise<RuntimeConfigSyncRecord | undefined>;
  upsert(params: {
    configKey: string;
    rawJson: string;
    seedSha256: string;
    updatedAtMs: number;
  }): Promise<RuntimeConfigSyncRecord>;
  withAdvisoryLock<T>(lockKey: bigint, fn: () => Promise<T>): Promise<T>;
  close(): Promise<void>;
};

function quotePgIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function sha256Hex(content: string): string {
  return createHash("sha256").update(content, "utf8").digest("hex");
}

function configAdvisoryLockKey(schemaPrefix: string, configKey: string): bigint {
  return createHash("sha256")
    .update(`openclaw.runtime-config:${schemaPrefix}:${configKey}`)
    .digest()
    .readBigInt64BE(0);
}

export function resolveRuntimeConfigSchemaPrefix(env: NodeJS.ProcessEnv = process.env): string {
  const raw = env.OPENCLAW_DATABASE_SCHEMA_PREFIX?.trim();
  return raw && /^[a-zA-Z_][a-zA-Z0-9_]*$/.test(raw) ? raw : DEFAULT_SCHEMA_PREFIX;
}

export function isPostgresRuntimeConfigEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const hasDsn = Boolean(getEnvOrFile("OPENCLAW_POSTGRES_URL", env)?.trim());
  if (!hasDsn) {
    return false;
  }
  const hasConfigPath = Boolean(env.OPENCLAW_CONFIG_PATH?.trim());
  if (!hasConfigPath) {
    return false;
  }
  return (
    Boolean(env.OPENCLAW_CONFIG_SEED_PATH?.trim()) || isTruthyEnvValue(env.OPENCLAW_CONFIG_PG_SYNC)
  );
}

async function createPostgresRuntimeConfigStore(
  env: NodeJS.ProcessEnv = process.env,
): Promise<RuntimeConfigStore> {
  const connectionString = getEnvOrFile("OPENCLAW_POSTGRES_URL", env)?.trim();
  if (!connectionString) {
    throw new Error("OPENCLAW_POSTGRES_URL is required for PostgreSQL runtime config sync");
  }
  const schemaPrefix = resolveRuntimeConfigSchemaPrefix(env);
  const catalogSchema = `${schemaPrefix}_catalog`;
  const tableRef = `${quotePgIdentifier(catalogSchema)}.openclaw_runtime_config`;
  const { Client } = await import("pg");
  const client = new Client({
    connectionString,
    connectionTimeoutMillis: PG_CONNECT_TIMEOUT_MS,
    application_name: "openclaw-config-sync",
  });
  await client.connect();

  return {
    async ensureTable() {
      await client.query(`CREATE SCHEMA IF NOT EXISTS ${quotePgIdentifier(catalogSchema)}`);
      await client.query(`
        CREATE TABLE IF NOT EXISTS ${tableRef} (
          config_key TEXT PRIMARY KEY,
          raw_json TEXT NOT NULL,
          seed_sha256 TEXT NOT NULL DEFAULT '',
          revision BIGINT NOT NULL DEFAULT 1,
          updated_at_ms BIGINT NOT NULL
        )
      `);
    },
    async read(configKey: string) {
      const res = await client.query<{
        config_key: string;
        raw_json: string;
        seed_sha256: string;
        revision: string | number;
        updated_at_ms: string | number;
      }>(
        `SELECT config_key, raw_json, seed_sha256, revision, updated_at_ms FROM ${tableRef} WHERE config_key = $1`,
        [configKey],
      );
      const row = res.rows[0];
      if (!row) {
        return undefined;
      }
      return {
        configKey: row.config_key,
        rawJson: row.raw_json,
        seedSha256: row.seed_sha256,
        revision: Number(row.revision),
        updatedAtMs: Number(row.updated_at_ms),
      };
    },
    async upsert(params) {
      const res = await client.query<{
        config_key: string;
        raw_json: string;
        seed_sha256: string;
        revision: string | number;
        updated_at_ms: string | number;
      }>(
        `INSERT INTO ${tableRef} (config_key, raw_json, seed_sha256, revision, updated_at_ms)
         VALUES ($1, $2, $3, 1, $4)
         ON CONFLICT (config_key) DO UPDATE SET
           raw_json = EXCLUDED.raw_json,
           seed_sha256 = CASE WHEN EXCLUDED.seed_sha256 <> '' THEN EXCLUDED.seed_sha256 ELSE ${tableRef}.seed_sha256 END,
           revision = ${tableRef}.revision + 1,
           updated_at_ms = EXCLUDED.updated_at_ms
         RETURNING config_key, raw_json, seed_sha256, revision, updated_at_ms`,
        [params.configKey, params.rawJson, params.seedSha256, params.updatedAtMs],
      );
      const row = res.rows[0]!;
      return {
        configKey: row.config_key,
        rawJson: row.raw_json,
        seedSha256: row.seed_sha256,
        revision: Number(row.revision),
        updatedAtMs: Number(row.updated_at_ms),
      };
    },
    async withAdvisoryLock<T>(lockKey: bigint, fn: () => Promise<T>): Promise<T> {
      await client.query("BEGIN");
      try {
        await client.query("SELECT pg_advisory_xact_lock($1::bigint)", [lockKey.toString()]);
        const result = await fn();
        await client.query("COMMIT");
        return result;
      } catch (error) {
        await client.query("ROLLBACK").catch(() => undefined);
        throw error;
      }
    },
    async close() {
      await client.end().catch(() => undefined);
    },
  };
}

function writeFileAtomicallyIfChanged(targetPath: string, content: string): boolean {
  try {
    if (fs.existsSync(targetPath) && fs.readFileSync(targetPath, "utf8") === content) {
      return false;
    }
  } catch {
    // Proceed to materialize file.
  }
  const dir = path.dirname(targetPath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tmpPath = `${targetPath}.sync-${process.pid}-${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, content, { encoding: "utf8", mode: 0o600 });
  fs.renameSync(tmpPath, targetPath);
  return true;
}

/**
 * Hydrates OPENCLAW_CONFIG_PATH from PostgreSQL on startup (or seeds PostgreSQL from
 * OPENCLAW_CONFIG_SEED_PATH on first boot / when OPENCLAW_CONFIG_SEED_FORCE=1).
 * Inert when PostgreSQL runtime config sync is not enabled.
 */
export async function bootstrapPostgresRuntimeConfig(
  env: NodeJS.ProcessEnv = process.env,
  deps?: { store?: RuntimeConfigStore },
): Promise<{ bootstrapped: boolean; source?: "postgres" | "seed"; revision?: number }> {
  if (!deps?.store && !isPostgresRuntimeConfigEnabled(env)) {
    return { bootstrapped: false };
  }
  const configPath = env.OPENCLAW_CONFIG_PATH?.trim();
  if (!configPath) {
    return { bootstrapped: false };
  }
  const seedPath = env.OPENCLAW_CONFIG_SEED_PATH?.trim();
  const forceSeed = isTruthyEnvValue(env.OPENCLAW_CONFIG_SEED_FORCE);
  const configKey = env.OPENCLAW_CONFIG_PG_KEY?.trim() || DEFAULT_CONFIG_KEY;
  const schemaPrefix = resolveRuntimeConfigSchemaPrefix(env);
  const lockKey = configAdvisoryLockKey(schemaPrefix, configKey);

  const ownedStore = !deps?.store;
  const store = deps?.store ?? (await createPostgresRuntimeConfigStore(env));
  try {
    const resolved = await store.withAdvisoryLock(lockKey, async () => {
      await store.ensureTable();
      const existing = await store.read(configKey);
      const seedRaw =
        seedPath && fs.existsSync(seedPath) ? fs.readFileSync(seedPath, "utf8") : undefined;
      const seedSha = seedRaw !== undefined ? sha256Hex(seedRaw) : "";

      if (existing && !forceSeed) {
        return { source: "postgres" as const, record: existing };
      }
      if (seedRaw !== undefined) {
        const saved = await store.upsert({
          configKey,
          rawJson: seedRaw,
          seedSha256: seedSha,
          updatedAtMs: Date.now(),
        });
        return { source: "seed" as const, record: saved };
      }
      if (existing) {
        return { source: "postgres" as const, record: existing };
      }
      return undefined;
    });
    if (!resolved) {
      return { bootstrapped: false };
    }
    writeFileAtomicallyIfChanged(configPath, resolved.record.rawJson);
    return {
      bootstrapped: true,
      source: resolved.source,
      revision: resolved.record.revision,
    };
  } finally {
    if (ownedStore) {
      await store.close();
    }
  }
}

/**
 * Persists a freshly written local config mirror back to PostgreSQL and broadcasts
 * a Redis Pub/Sub invalidation so sibling active-active replicas mirror it immediately.
 */
export async function persistConfigToPostgresAndNotify(
  configPath: string,
  env: NodeJS.ProcessEnv = process.env,
  deps?: {
    store?: RuntimeConfigStore;
    redis?: RedisClientLike | null;
    replicaId?: string;
  },
): Promise<{ persisted: boolean; revision?: number }> {
  if (!deps?.store && !isPostgresRuntimeConfigEnabled(env)) {
    return { persisted: false };
  }
  const targetPath = env.OPENCLAW_CONFIG_PATH?.trim();
  if (!targetPath || path.resolve(configPath) !== path.resolve(targetPath)) {
    return { persisted: false };
  }
  if (!fs.existsSync(configPath)) {
    return { persisted: false };
  }
  const rawJson = fs.readFileSync(configPath, "utf8");
  const configKey = env.OPENCLAW_CONFIG_PG_KEY?.trim() || DEFAULT_CONFIG_KEY;
  const schemaPrefix = resolveRuntimeConfigSchemaPrefix(env);
  const lockKey = configAdvisoryLockKey(schemaPrefix, configKey);

  const ownedStore = !deps?.store;
  const store = deps?.store ?? (await createPostgresRuntimeConfigStore(env));
  let saved: RuntimeConfigSyncRecord;
  try {
    saved = await store.withAdvisoryLock(lockKey, async () => {
      await store.ensureTable();
      return store.upsert({
        configKey,
        rawJson,
        seedSha256: "",
        updatedAtMs: Date.now(),
      });
    });
  } finally {
    if (ownedStore) {
      await store.close();
    }
  }

  // Fail-open Redis fanout to sibling replicas.
  const redis = deps?.redis !== undefined ? deps.redis : getSharedRedisClient(env);
  if (redis) {
    await redis
      .publishJson(CONFIG_SYNC_CHANNEL, {
        replicaId: deps?.replicaId ?? resolveClusterReplicaId(env),
        configKey,
        revision: saved.revision,
        sha256: sha256Hex(rawJson),
        updatedAtMs: saved.updatedAtMs,
      })
      .catch(() => undefined);
  }
  return { persisted: true, revision: saved.revision };
}

/**
 * Subscribes a cluster replica to Redis Pub/Sub config updates so UI/CLI saves
 * made on another replica are materialized locally and hot-reloaded automatically.
 */
export function startClusterConfigSyncSubscriber(params: {
  redis: RedisClientLike;
  replicaId: string;
  env?: NodeJS.ProcessEnv;
  createStore?: () => Promise<RuntimeConfigStore>;
}): () => void {
  const env = params.env ?? process.env;
  if (!params.createStore && !isPostgresRuntimeConfigEnabled(env)) {
    return () => {};
  }
  const targetPath = env.OPENCLAW_CONFIG_PATH?.trim();
  if (!targetPath) {
    return () => {};
  }
  const expectedKey = env.OPENCLAW_CONFIG_PG_KEY?.trim() || DEFAULT_CONFIG_KEY;
  let closed = false;

  const unsubscribe = params.redis.subscribeJson(CONFIG_SYNC_CHANNEL, (payload) => {
    if (closed || typeof payload !== "object" || payload === null) {
      return;
    }
    const parsed = payload as { replicaId?: string; configKey?: string; sha256?: string };
    if (parsed.replicaId === params.replicaId) {
      return;
    }
    if (parsed.configKey && parsed.configKey !== expectedKey) {
      return;
    }
    void (async () => {
      const store = params.createStore
        ? await params.createStore()
        : await createPostgresRuntimeConfigStore(env);
      try {
        const record = await store.read(expectedKey);
        if (record && !closed) {
          writeFileAtomicallyIfChanged(targetPath, record.rawJson);
        }
      } catch {
        // Fail-open on transient sync failure; next change or restart reconciles.
      } finally {
        await store.close();
      }
    })();
  });

  return () => {
    closed = true;
    unsubscribe();
  };
}
