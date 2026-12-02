import { createHash, randomUUID } from "node:crypto";
import { getEnvInt, getEnvOrFile } from "./env-secret-files.js";
import { GatewayStateOwnerContentionError } from "./gateway-state-owner.js";
import { getSharedRedisClient, type RedisClientLike } from "./redis/client.js";
import { acquireRedisLease, readRedisLeaseOwner, type RedisLeaseHandle } from "./redis/lease.js";

const DEFAULT_GATEWAY_REDIS_LEASE_TTL_MS = 12_000;
const DEFAULT_GATEWAY_REDIS_LEASE_RENEW_MS = 3_000;

export function isRedisActiveActiveClusterMode(env: NodeJS.ProcessEnv = process.env): boolean {
  return getEnvOrFile("OPENCLAW_CLUSTER_MODE", env)?.trim().toLowerCase() === "redis";
}

function gatewayOwnerLeaseKey(scopeId: string): string {
  const hash = createHash("sha256").update(scopeId).digest("hex").slice(0, 16);
  return `gateway:owner:${hash}`;
}

/**
 * Fast-expiring Redis Sentinel Gateway ownership custody (~10–15s failover vs 90s stale
 * foreign-namespace file lock). Automatically disabled in multi-replica active-active mode
 * (`OPENCLAW_CLUSTER_MODE=redis`), where per-replica registration replaces the singleton lock.
 */
export function createGatewayRedisCustody(params?: {
  scopeId?: string;
  ownerId?: string;
  env?: NodeJS.ProcessEnv;
  client?: RedisClientLike;
}) {
  const env = params?.env ?? process.env;
  let lease: RedisLeaseHandle | undefined;
  let custody: AbortController | undefined;

  return {
    signal(): AbortSignal | undefined {
      const client = params?.client ?? getSharedRedisClient(env);
      if (!client || isRedisActiveActiveClusterMode(env)) {
        return undefined;
      }
      custody = new AbortController();
      return custody.signal;
    },
    async acquire(onContention: (target: string) => void = () => undefined): Promise<void> {
      if (lease || !custody || isRedisActiveActiveClusterMode(env)) {
        return;
      }
      const client = params?.client ?? getSharedRedisClient(env);
      if (!client) {
        return;
      }
      const scopeId = params?.scopeId ?? env.OPENCLAW_DATABASE_SCHEMA_PREFIX ?? "default";
      const key = gatewayOwnerLeaseKey(scopeId);
      const ownerId = params?.ownerId ?? `${process.pid}-${randomUUID().slice(0, 8)}`;
      const ttlMs = getEnvInt(
        "OPENCLAW_REDIS_LEASE_TTL_MS",
        DEFAULT_GATEWAY_REDIS_LEASE_TTL_MS,
        env,
      );
      const renewIntervalMs = getEnvInt(
        "OPENCLAW_REDIS_LEASE_RENEW_MS",
        DEFAULT_GATEWAY_REDIS_LEASE_RENEW_MS,
        env,
      );
      const lost = custody;
      const acquired = await acquireRedisLease({
        client,
        key,
        ownerId,
        ttlMs,
        renewIntervalMs,
        onLost: (error) => lost.abort(error),
      });
      if (!acquired) {
        const holder = (await readRedisLeaseOwner(client, key).catch(() => undefined)) ?? "unknown";
        onContention(`redis:${key} (holder=${holder})`);
        throw new GatewayStateOwnerContentionError(
          `Gateway Redis ownership lease ${key} is currently held by ${holder}`,
        );
      }
      lease = acquired;
    },
    async release(): Promise<void> {
      const held = lease;
      lease = undefined;
      custody = undefined;
      await held?.release();
    },
  };
}
