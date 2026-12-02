import {
  acquireConfiguredGatewayPostgresOwner,
  type GatewayPostgresOwner,
} from "./gateway-postgres-owner.js";
import { createGatewayRedisCustody } from "./gateway-redis-custody.js";

/**
 * Composes external Gateway ownership custody (PostgreSQL advisory lock and/or fast-expiring
 * Redis Sentinel lease). Each acquisition attempt takes a fresh loss signal; losing either
 * lease aborts the Gateway custody signal and releases both cleanly on shutdown.
 */
export function createGatewayPostgresCustody() {
  let owner: GatewayPostgresOwner | undefined;
  let custody: AbortController | undefined;
  const redis = createGatewayRedisCustody();
  return {
    signal(): AbortSignal {
      custody = new AbortController();
      const redisSignal = redis.signal();
      if (redisSignal) {
        redisSignal.addEventListener("abort", () => custody?.abort(redisSignal.reason), {
          once: true,
        });
      }
      return custody.signal;
    },
    async acquire(onContention: (target: string) => void = () => undefined): Promise<void> {
      const lost = custody;
      if (!lost) {
        return;
      }
      await redis.acquire(onContention);
      if (!owner) {
        try {
          owner = await acquireConfiguredGatewayPostgresOwner({
            onContention,
            onLost: (error) => lost.abort(error),
          });
        } catch (error) {
          await redis.release();
          throw error;
        }
      }
    },
    async release(): Promise<void> {
      const held = owner;
      owner = undefined;
      custody = undefined;
      await Promise.allSettled([held?.release(), redis.release()]);
    },
  };
}
