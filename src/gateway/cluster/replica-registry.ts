import { randomUUID } from "node:crypto";
import os from "node:os";
import { isRedisActiveActiveClusterMode } from "../../infra/gateway-redis-custody.js";
import { getSharedRedisClient, type RedisClientLike } from "../../infra/redis/client.js";

const DEFAULT_REPLICA_TTL_MS = 15_000;
const DEFAULT_REPLICA_HEARTBEAT_MS = 5_000;
const DEFAULT_RPC_TIMEOUT_MS = 15_000;

export type ClusterReplicaRecord = Readonly<{
  replicaId: string;
  hostname: string;
  pid: number;
  startedAt: number;
  updatedAt: number;
  ownedChannels: string[];
  cronLeader: boolean;
}>;

export type ClusterRpcRequest = Readonly<{
  requestId: string;
  originReplicaId: string;
  method: string;
  params: unknown;
}>;

export type ClusterRpcResponse = Readonly<{
  requestId: string;
  ok: boolean;
  result?: unknown;
  error?: string;
}>;

export type ClusterRpcHandler = (params: unknown) => Promise<unknown> | unknown;

let cachedReplicaId: string | undefined;

export function resolveClusterReplicaId(env: NodeJS.ProcessEnv = process.env): string {
  const configured = env.OPENCLAW_REPLICA_ID?.trim();
  if (configured) {
    return configured;
  }
  if (!cachedReplicaId) {
    const host = (env.HOSTNAME?.trim() || os.hostname() || "replica")
      .replace(/[^a-zA-Z0-9._-]/gu, "-")
      .slice(0, 32);
    cachedReplicaId = `${host}-${process.pid}-${randomUUID().slice(0, 8)}`;
  }
  return cachedReplicaId;
}

export function isRedisClusterEnabled(
  env: NodeJS.ProcessEnv = process.env,
  redis?: RedisClientLike,
): boolean {
  return isRedisActiveActiveClusterMode(env) && Boolean(redis ?? getSharedRedisClient(env));
}

export class ClusterReplicaRegistry {
  readonly replicaId: string;
  private readonly redis: RedisClientLike;
  private readonly ttlMs: number;
  private readonly heartbeatMs: number;
  private readonly startedAt = Date.now();
  private readonly rpcHandlers = new Map<string, ClusterRpcHandler>();
  private readonly pendingRpc = new Map<
    string,
    {
      resolve: (value: unknown) => void;
      reject: (error: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private unsubRpcReq?: () => void;
  private unsubRpcRes?: () => void;
  private ownedChannels = new Set<string>();
  private cronLeader = false;
  private stopped = false;

  constructor(params: {
    redis: RedisClientLike;
    replicaId?: string;
    ttlMs?: number;
    heartbeatMs?: number;
  }) {
    this.redis = params.redis;
    this.replicaId = params.replicaId ?? resolveClusterReplicaId();
    this.ttlMs = Math.max(3_000, params.ttlMs ?? DEFAULT_REPLICA_TTL_MS);
    this.heartbeatMs = Math.max(
      1_000,
      Math.min(params.heartbeatMs ?? DEFAULT_REPLICA_HEARTBEAT_MS, Math.floor(this.ttlMs / 2)),
    );
  }

  get client(): RedisClientLike {
    return this.redis;
  }

  setOwnedChannel(channelKey: string, owned: boolean): void {
    if (owned) {
      this.ownedChannels.add(channelKey);
    } else {
      this.ownedChannels.delete(channelKey);
    }
  }

  setCronLeader(isLeader: boolean): void {
    this.cronLeader = isLeader;
  }

  getLocalRecord(): ClusterReplicaRecord {
    return {
      replicaId: this.replicaId,
      hostname: os.hostname(),
      pid: process.pid,
      startedAt: this.startedAt,
      updatedAt: Date.now(),
      ownedChannels: [...this.ownedChannels].toSorted(),
      cronLeader: this.cronLeader,
    };
  }

  registerRpcHandler(method: string, handler: ClusterRpcHandler): () => void {
    this.rpcHandlers.set(method, handler);
    return () => {
      if (this.rpcHandlers.get(method) === handler) {
        this.rpcHandlers.delete(method);
      }
    };
  }

  async start(): Promise<void> {
    this.stopped = false;
    this.unsubRpcReq = this.redis.subscribeJson(
      `cluster:rpc:${this.replicaId}`,
      (payload: unknown) => {
        void this.handleIncomingRpc(payload);
      },
    );
    this.unsubRpcRes = this.redis.subscribeJson(
      `cluster:rpc:reply:${this.replicaId}`,
      (payload: unknown) => {
        this.handleIncomingRpcReply(payload);
      },
    );
    await this.publishHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      if (!this.stopped) {
        void this.publishHeartbeat();
      }
    }, this.heartbeatMs);
    this.heartbeatTimer.unref?.();
  }

  async publishHeartbeat(): Promise<boolean> {
    return this.redis.runFailOpen(
      "cluster:replica:heartbeat",
      async () => {
        await this.redis.set(
          `cluster:replica:${this.replicaId}`,
          JSON.stringify(this.getLocalRecord()),
          "PX",
          this.ttlMs,
        );
        return true;
      },
      () => false,
    );
  }

  async listActiveReplicas(): Promise<ClusterReplicaRecord[]> {
    return this.redis.runFailOpen(
      "cluster:replica:list",
      async () => {
        const keys = await this.redis.keys("cluster:replica:*");
        const records: ClusterReplicaRecord[] = [];
        for (const key of keys) {
          const raw = await this.redis.get(key);
          if (!raw) {
            continue;
          }
          try {
            const parsed = JSON.parse(raw) as ClusterReplicaRecord;
            if (parsed && typeof parsed.replicaId === "string") {
              records.push(parsed);
            }
          } catch {
            // Skip malformed records.
          }
        }
        return records;
      },
      () => [this.getLocalRecord()],
    );
  }

  async callReplicaRpc<T = unknown>(
    targetReplicaId: string,
    method: string,
    params: unknown,
    timeoutMs = DEFAULT_RPC_TIMEOUT_MS,
  ): Promise<T> {
    if (targetReplicaId === this.replicaId) {
      const localHandler = this.rpcHandlers.get(method);
      if (!localHandler) {
        throw new Error(`Cluster RPC method not registered: ${method}`);
      }
      return (await localHandler(params)) as T;
    }

    const requestId = randomUUID();
    return await new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRpc.delete(requestId);
        reject(new Error(`Cluster RPC "${method}" to "${targetReplicaId}" timed out`));
      }, timeoutMs);
      timer.unref?.();
      this.pendingRpc.set(requestId, {
        resolve: (value) => resolve(value as T),
        reject,
        timer,
      });

      const request: ClusterRpcRequest = {
        requestId,
        originReplicaId: this.replicaId,
        method,
        params,
      };
      void this.redis.publishJson(`cluster:rpc:${targetReplicaId}`, request).then((sent) => {
        if (!sent) {
          const pending = this.pendingRpc.get(requestId);
          if (pending) {
            clearTimeout(pending.timer);
            this.pendingRpc.delete(requestId);
            pending.reject(new Error(`Cluster RPC "${method}" publish failed (Redis unavailable)`));
          }
        }
      });
    });
  }

  private async handleIncomingRpc(payload: unknown): Promise<void> {
    const req = payload as Partial<ClusterRpcRequest> | null;
    if (!req || typeof req.requestId !== "string" || typeof req.originReplicaId !== "string") {
      return;
    }
    const handler = typeof req.method === "string" ? this.rpcHandlers.get(req.method) : undefined;
    let response: ClusterRpcResponse;
    if (!handler) {
      response = {
        requestId: req.requestId,
        ok: false,
        error: `Cluster RPC method not found: ${String(req.method)}`,
      };
    } else {
      try {
        const result = await handler(req.params);
        response = { requestId: req.requestId, ok: true, result };
      } catch (error) {
        response = {
          requestId: req.requestId,
          ok: false,
          error: error instanceof Error ? error.message : String(error),
        };
      }
    }
    await this.redis.publishJson(`cluster:rpc:reply:${req.originReplicaId}`, response);
  }

  private handleIncomingRpcReply(payload: unknown): void {
    const res = payload as Partial<ClusterRpcResponse> | null;
    if (!res || typeof res.requestId !== "string") {
      return;
    }
    const pending = this.pendingRpc.get(res.requestId);
    if (!pending) {
      return;
    }
    clearTimeout(pending.timer);
    this.pendingRpc.delete(res.requestId);
    if (res.ok) {
      pending.resolve(res.result);
    } else {
      pending.reject(new Error(res.error || "Cluster RPC failed"));
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    this.unsubRpcReq?.();
    this.unsubRpcReq = undefined;
    this.unsubRpcRes?.();
    this.unsubRpcRes = undefined;
    for (const [id, pending] of this.pendingRpc) {
      clearTimeout(pending.timer);
      pending.reject(new Error("Cluster replica registry stopped"));
      this.pendingRpc.delete(id);
    }
    await this.redis.runFailOpen(
      "cluster:replica:unregister",
      async () => {
        await this.redis.del(`cluster:replica:${this.replicaId}`);
        return true;
      },
      () => false,
    );
  }
}
