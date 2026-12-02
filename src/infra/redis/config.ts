import { getEnvBool, getEnvInt, getEnvOrFile } from "../env-secret-files.js";

export type RedisSentinelEndpoint = Readonly<{
  host: string;
  port: number;
}>;

export type RedisRuntimeConfig = Readonly<{
  mode: "sentinel" | "standalone";
  url?: string;
  sentinels?: readonly RedisSentinelEndpoint[];
  masterName?: string;
  sentinelUsername?: string;
  sentinelPassword?: string;
  username?: string;
  password?: string;
  db: number;
  keyPrefix: string;
  tls: boolean;
  commandTimeoutMs: number;
}>;

const DEFAULT_REDIS_PORT = 6379;
const DEFAULT_SENTINEL_PORT = 26379;
const DEFAULT_SENTINEL_MASTER = "mymaster";
const DEFAULT_KEY_PREFIX = "openclaw:";
const DEFAULT_COMMAND_TIMEOUT_MS = 1_500;

export function parseRedisSentinels(raw: string | undefined): RedisSentinelEndpoint[] {
  if (!raw?.trim()) {
    return [];
  }
  const endpoints: RedisSentinelEndpoint[] = [];
  for (const token of raw.split(/[\s,]+/u)) {
    const trimmed = token.trim();
    if (!trimmed) {
      continue;
    }
    const lastColon = trimmed.lastIndexOf(":");
    if (lastColon > 0 && !trimmed.endsWith("]")) {
      const host = trimmed
        .slice(0, lastColon)
        .replace(/^\[|\]$/gu, "")
        .trim();
      const port = Number.parseInt(trimmed.slice(lastColon + 1), 10);
      if (host && Number.isInteger(port) && port > 0 && port <= 65535) {
        endpoints.push({ host, port });
        continue;
      }
    }
    const host = trimmed.replace(/^\[|\]$/gu, "").trim();
    if (host) {
      endpoints.push({ host, port: DEFAULT_SENTINEL_PORT });
    }
  }
  return endpoints;
}

function normalizeKeyPrefix(raw: string | undefined): string {
  const trimmed = raw?.trim();
  if (!trimmed) {
    return DEFAULT_KEY_PREFIX;
  }
  return trimmed.endsWith(":") ? trimmed : `${trimmed}:`;
}

/**
 * Resolves Redis configuration from environment variables (supporting `<NAME>_FILE` secrets).
 * Returns `undefined` when neither `OPENCLAW_REDIS_SENTINELS` nor `OPENCLAW_REDIS_URL` is set.
 */
export function resolveRedisRuntimeConfig(
  env: NodeJS.ProcessEnv = process.env,
): RedisRuntimeConfig | undefined {
  const sentinelsRaw = getEnvOrFile("OPENCLAW_REDIS_SENTINELS", env);
  const sentinels = parseRedisSentinels(sentinelsRaw);
  const url = getEnvOrFile("OPENCLAW_REDIS_URL", env)?.trim();

  if (sentinels.length === 0 && !url) {
    return undefined;
  }

  const username = getEnvOrFile("OPENCLAW_REDIS_USERNAME", env)?.trim() || undefined;
  const password = getEnvOrFile("OPENCLAW_REDIS_PASSWORD", env)?.trim() || undefined;
  const db = getEnvInt("OPENCLAW_REDIS_DB", 0, env) ?? 0;
  const keyPrefix = normalizeKeyPrefix(getEnvOrFile("OPENCLAW_REDIS_KEY_PREFIX", env));
  const tls = getEnvBool("OPENCLAW_REDIS_TLS", false, env);
  const commandTimeoutMs = Math.max(
    100,
    getEnvInt("OPENCLAW_REDIS_COMMAND_TIMEOUT_MS", DEFAULT_COMMAND_TIMEOUT_MS, env) ??
      DEFAULT_COMMAND_TIMEOUT_MS,
  );

  if (sentinels.length > 0) {
    const masterName =
      getEnvOrFile("OPENCLAW_REDIS_SENTINEL_MASTER", env)?.trim() ||
      getEnvOrFile("OPENCLAW_REDIS_MASTER_NAME", env)?.trim() ||
      DEFAULT_SENTINEL_MASTER;
    const sentinelUsername =
      getEnvOrFile("OPENCLAW_REDIS_SENTINEL_USERNAME", env)?.trim() || undefined;
    const sentinelPassword =
      getEnvOrFile("OPENCLAW_REDIS_SENTINEL_PASSWORD", env)?.trim() || undefined;
    return Object.freeze({
      mode: "sentinel",
      sentinels: Object.freeze(sentinels),
      masterName,
      sentinelUsername,
      sentinelPassword,
      username,
      password,
      db,
      keyPrefix,
      tls,
      commandTimeoutMs,
    });
  }

  return Object.freeze({
    mode: "standalone",
    url,
    username,
    password,
    db,
    keyPrefix,
    tls,
    commandTimeoutMs,
  });
}

export function buildIoRedisOptions(config: RedisRuntimeConfig): Record<string, unknown> {
  const base: Record<string, unknown> = {
    db: config.db,
    enableReadyCheck: false,
    ...(config.username ? { username: config.username } : {}),
    ...(config.password ? { password: config.password } : {}),
    ...(config.tls ? { tls: {} } : {}),
    connectTimeout: Math.max(2_000, config.commandTimeoutMs),
    commandTimeout: config.commandTimeoutMs,
    maxRetriesPerRequest: 1,
    lazyConnect: false,
    retryStrategy: (times: number) => Math.min(times * 250, 5_000),
  };

  if (config.mode === "sentinel" && config.sentinels) {
    return {
      ...base,
      sentinels: config.sentinels.map((s) => ({ host: s.host, port: s.port })),
      name: config.masterName ?? DEFAULT_SENTINEL_MASTER,
      role: "master",
      ...(config.sentinelUsername ? { sentinelUsername: config.sentinelUsername } : {}),
      ...(config.sentinelPassword ? { sentinelPassword: config.sentinelPassword } : {}),
      ...(config.tls ? { sentinelTLS: {} } : {}),
      sentinelRetryStrategy: (times: number) => Math.min(times * 250, 5_000),
    };
  }

  return base;
}

export { DEFAULT_REDIS_PORT, DEFAULT_SENTINEL_PORT };
