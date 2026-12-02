import { getSharedRedisClient, type RedisClientLike } from "./client.js";

const FIXED_WINDOW_LUA = `
local count = redis.call("INCR", KEYS[1])
if count == 1 then
  redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
end
local ttl = redis.call("PTTL", KEYS[1])
if ttl < 0 then
  redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
  ttl = tonumber(ARGV[2])
end
if count > tonumber(ARGV[1]) then
  return {0, ttl}
end
return {1, 0}
`;

const AUTH_FAILURE_LUA = `
local attemptsKey = KEYS[1]
local lockKey = KEYS[2]
local maxAttempts = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local lockoutMs = tonumber(ARGV[3])
local count = redis.call("INCR", attemptsKey)
if count == 1 then
  redis.call("PEXPIRE", attemptsKey, windowMs)
end
if count >= maxAttempts then
  redis.call("SET", lockKey, "1", "PX", lockoutMs)
  return {count, lockoutMs}
end
return {count, 0}
`;

export async function consumeRedisFixedWindow(params: {
  key: string;
  maxRequests: number;
  windowMs: number;
  client?: RedisClientLike;
}): Promise<{ allowed: boolean; retryAfterMs: number } | undefined> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  return client.runFailOpen(
    "rate-limit:fixed-window",
    async () => {
      const result = (await client.eval(
        FIXED_WINDOW_LUA,
        1,
        `rl:cp:${params.key}`,
        params.maxRequests,
        params.windowMs,
      )) as [number, number];
      return {
        allowed: Number(result[0]) === 1,
        retryAfterMs: Math.max(0, Number(result[1] ?? 0)),
      };
    },
    () => undefined,
  );
}

export async function checkRedisAuthLockout(params: {
  key: string;
  maxAttempts: number;
  client?: RedisClientLike;
}): Promise<{ allowed: boolean; remaining: number; retryAfterMs: number } | undefined> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  return client.runFailOpen(
    "rate-limit:auth-check",
    async () => {
      const lockTtl = await client.pttl(`rl:auth:lock:${params.key}`);
      if (lockTtl > 0) {
        return { allowed: false, remaining: 0, retryAfterMs: lockTtl };
      }
      const rawCount = await client.get(`rl:auth:att:${params.key}`);
      const count = rawCount ? Number.parseInt(rawCount, 10) : 0;
      return {
        allowed: true,
        remaining: Math.max(0, params.maxAttempts - (Number.isFinite(count) ? count : 0)),
        retryAfterMs: 0,
      };
    },
    () => undefined,
  );
}

export async function recordRedisAuthFailure(params: {
  key: string;
  maxAttempts: number;
  windowMs: number;
  lockoutMs: number;
  client?: RedisClientLike;
}): Promise<boolean> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return false;
  }
  return client.runFailOpen(
    "rate-limit:auth-failure",
    async () => {
      await client.eval(
        AUTH_FAILURE_LUA,
        2,
        `rl:auth:att:${params.key}`,
        `rl:auth:lock:${params.key}`,
        params.maxAttempts,
        params.windowMs,
        params.lockoutMs,
      );
      return true;
    },
    () => false,
  );
}

export async function resetRedisAuthLockout(params: {
  key: string;
  client?: RedisClientLike;
}): Promise<boolean> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return false;
  }
  return client.runFailOpen(
    "rate-limit:auth-reset",
    async () => {
      await client.del(`rl:auth:att:${params.key}`, `rl:auth:lock:${params.key}`);
      return true;
    },
    () => false,
  );
}

export async function claimRedisDedupeKey(params: {
  key: string;
  ttlMs: number;
  client?: RedisClientLike;
}): Promise<"claimed" | "duplicate" | undefined> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  return client.runFailOpen(
    "dedupe:claim",
    async () => {
      const res = await client.set(`dedupe:${params.key}`, "1", "NX", "PX", params.ttlMs);
      return res === "OK" ? "claimed" : "duplicate";
    },
    () => undefined,
  );
}

export async function releaseRedisDedupeKey(params: {
  key: string;
  client?: RedisClientLike;
}): Promise<boolean> {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return false;
  }
  return client.runFailOpen(
    "dedupe:release",
    async () => {
      await client.del(`dedupe:${params.key}`);
      return true;
    },
    () => false,
  );
}
