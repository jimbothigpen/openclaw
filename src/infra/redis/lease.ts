import { randomUUID } from "node:crypto";
import type { RedisClientLike } from "./client.js";

const RENEW_LEASE_LUA = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
end
return 0
`;

const RELEASE_LEASE_LUA = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`;

export type RedisLeaseHandle = Readonly<{
  key: string;
  ownerId: string;
  token: string;
  release(): Promise<boolean>;
}>;

export type AcquireRedisLeaseParams = {
  client: RedisClientLike;
  key: string;
  ownerId: string;
  ttlMs?: number;
  renewIntervalMs?: number;
  onLost?: (error: Error) => void;
};

const DEFAULT_LEASE_TTL_MS = 12_000;
const DEFAULT_LEASE_RENEW_MS = 3_000;

export function formatRedisLeaseValue(ownerId: string, token: string): string {
  return `${ownerId}:${token}`;
}

export function parseRedisLeaseOwner(raw: string | null): string | undefined {
  if (!raw) {
    return undefined;
  }
  const sep = raw.lastIndexOf(":");
  return sep > 0 ? raw.slice(0, sep) : raw;
}

/** Reads the current ownerId holding a Redis lease key, or undefined if unheld. */
export async function readRedisLeaseOwner(
  client: RedisClientLike,
  key: string,
): Promise<string | undefined> {
  const raw = await client.get(key);
  return parseRedisLeaseOwner(raw);
}

/**
 * Atomically acquires a TTL-backed Redis lease (`SET key owner:token NX PX ttlMs`) and
 * maintains it with periodic Lua compare-and-expire renewals. Returns `undefined` when
 * another owner currently holds the lease.
 */
export async function acquireRedisLease(
  params: AcquireRedisLeaseParams,
): Promise<RedisLeaseHandle | undefined> {
  const ttlMs = Math.max(2_000, params.ttlMs ?? DEFAULT_LEASE_TTL_MS);
  const renewIntervalMs = Math.max(
    500,
    Math.min(params.renewIntervalMs ?? DEFAULT_LEASE_RENEW_MS, Math.floor(ttlMs / 2)),
  );
  const token = randomUUID();
  const leaseValue = formatRedisLeaseValue(params.ownerId, token);

  const acquired = await params.client.set(params.key, leaseValue, "NX", "PX", ttlMs);
  if (acquired !== "OK") {
    return undefined;
  }

  let released = false;
  let lost = false;
  let lastRenewedAt = Date.now();
  let timer: ReturnType<typeof setInterval> | undefined;

  const notifyLost = (reason: string) => {
    if (released || lost) {
      return;
    }
    lost = true;
    if (timer) {
      clearInterval(timer);
      timer = undefined;
    }
    params.onLost?.(new Error(reason));
  };

  timer = setInterval(() => {
    if (released || lost) {
      return;
    }
    void params.client
      .eval(RENEW_LEASE_LUA, 1, params.key, leaseValue, ttlMs)
      .then((res) => {
        if (released || lost) {
          return;
        }
        if (Number(res) !== 1) {
          notifyLost(`Redis lease "${params.key}" lost ownership`);
          return;
        }
        lastRenewedAt = Date.now();
      })
      .catch((error: unknown) => {
        if (released || lost) {
          return;
        }
        if (Date.now() - lastRenewedAt >= ttlMs) {
          notifyLost(
            `Redis lease "${params.key}" renewal expired: ${error instanceof Error ? error.message : String(error)}`,
          );
        }
      });
  }, renewIntervalMs);
  timer.unref?.();

  return {
    key: params.key,
    ownerId: params.ownerId,
    token,
    async release(): Promise<boolean> {
      if (released) {
        return false;
      }
      released = true;
      if (timer) {
        clearInterval(timer);
        timer = undefined;
      }
      try {
        const res = await params.client.eval(RELEASE_LEASE_LUA, 1, params.key, leaseValue);
        return Number(res) === 1;
      } catch {
        return false;
      }
    },
  };
}
