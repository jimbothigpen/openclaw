import { randomUUID } from "node:crypto";
import { getSharedRedisClient, type RedisClientLike } from "./client.js";

export const REDIS_CRON_INVALIDATION_CHANNEL = "cron:invalidation";

export type CronInvalidationMessage = Readonly<{
  origin: string;
  storeKey?: string;
  kind: "commit" | "mutation";
}>;

export type CronStoreInvalidationBridge = Readonly<{
  publish(event: { storeKey?: string; kind: "commit" | "mutation" }): void;
  close(): void;
}>;

/**
 * Bridges cron store commit/mutation invalidations over Redis Pub/Sub so peer Gateway
 * replicas refresh revisions and reload provisioned cron jobs immediately.
 */
export function createRedisCronInvalidationBridge(params: {
  onRemoteInvalidation: (event: { storeKey?: string; kind: "commit" | "mutation" }) => void;
  client?: RedisClientLike;
  originId?: string;
}): CronStoreInvalidationBridge | undefined {
  const client = params.client ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  const origin = params.originId ?? randomUUID();
  const unsubscribe = client.subscribeJson(REDIS_CRON_INVALIDATION_CHANNEL, (payload) => {
    if (!payload || typeof payload !== "object") {
      return;
    }
    const msg = payload as Partial<CronInvalidationMessage>;
    if (msg.origin === origin || (msg.kind !== "commit" && msg.kind !== "mutation")) {
      return;
    }
    params.onRemoteInvalidation({
      storeKey: typeof msg.storeKey === "string" ? msg.storeKey : undefined,
      kind: msg.kind,
    });
  });

  return {
    publish(event) {
      void client.publishJson(REDIS_CRON_INVALIDATION_CHANNEL, {
        origin,
        storeKey: event.storeKey,
        kind: event.kind,
      } satisfies CronInvalidationMessage);
    },
    close() {
      unsubscribe();
    },
  };
}
