import type { RedisClientLike } from "../../infra/redis/client.js";
import type { GatewayBroadcastOpts } from "../server-broadcast-types.js";
import type { createGatewayBroadcaster } from "../server-broadcast.js";
import type { ClusterReplicaRegistry } from "./replica-registry.js";

export type GatewayBroadcaster = ReturnType<typeof createGatewayBroadcaster>;

const CLUSTER_EVENTS_CHANNEL = "cluster:events";
const CLUSTER_APPROVALS_CHANNEL = "cluster:approvals:resolved";
const CLUSTER_RUN_EVENTS_CHANNEL = "cluster:runs:events";
const RUN_INDEX_TTL_MS = 60 * 60_000;
const RUN_DONE_TTL_MS = 5 * 60_000;

type ClusterBroadcastEnvelope = Readonly<{
  originReplicaId: string;
  kind: "event" | "plugin";
  event: string;
  payload: unknown;
  scope?: Parameters<GatewayBroadcaster["broadcastPluginEvent"]>[2];
  opts?: {
    dropIfSlow?: boolean;
    stateVersion?: GatewayBroadcastOpts["stateVersion"];
  };
}>;

type ClusterApprovalEnvelope = Readonly<{
  originReplicaId: string;
  approvalKind: string;
  recordId: string;
  decision: string;
  resolvedBy?: string | null;
}>;

export type ClusterRunCompletion = Readonly<{
  runId: string;
  sessionKey?: string;
  status: "ok" | "error" | "aborted";
  error?: string;
  completedAt: number;
}>;

function sanitizeBroadcastOpts(
  opts?: GatewayBroadcastOpts,
): ClusterBroadcastEnvelope["opts"] | undefined {
  if (!opts) {
    return undefined;
  }
  const clean: NonNullable<ClusterBroadcastEnvelope["opts"]> = {};
  if (opts.dropIfSlow !== undefined) {
    clean.dropIfSlow = opts.dropIfSlow;
  }
  if (opts.stateVersion !== undefined) {
    clean.stateVersion = opts.stateVersion;
  }
  return Object.keys(clean).length > 0 ? clean : undefined;
}

/**
 * Mirrors local Gateway broadcasts across all Swarm replicas via Redis Pub/Sub without
 * echo loops. Each replica assigns its own per-WebSocket sequence numbers locally.
 */
export function wrapBroadcasterWithClusterBus(
  broadcaster: GatewayBroadcaster,
  params: {
    redis: RedisClientLike;
    replicaId: string;
  },
): { broadcaster: GatewayBroadcaster; stop: () => void } {
  const { redis, replicaId } = params;
  const unsub = redis.subscribeJson(CLUSTER_EVENTS_CHANNEL, (raw: unknown) => {
    const msg = raw as Partial<ClusterBroadcastEnvelope> | null;
    if (!msg || typeof msg.event !== "string" || msg.originReplicaId === replicaId) {
      return;
    }
    if (msg.kind === "plugin" && msg.scope !== undefined) {
      broadcaster.broadcastPluginEvent(msg.event, msg.payload, msg.scope);
    } else {
      broadcaster.broadcast(msg.event, msg.payload, msg.opts);
    }
  });

  const publishMirror = (
    kind: "event" | "plugin",
    event: string,
    payload: unknown,
    opts?: GatewayBroadcastOpts,
    scope?: Parameters<GatewayBroadcaster["broadcastPluginEvent"]>[2],
  ): void => {
    const envelope: ClusterBroadcastEnvelope = {
      originReplicaId: replicaId,
      kind,
      event,
      payload,
      ...(scope !== undefined ? { scope } : {}),
      ...(opts ? { opts: sanitizeBroadcastOpts(opts) } : {}),
    };
    void redis.publishJson(CLUSTER_EVENTS_CHANNEL, envelope);
  };

  const wrapped: GatewayBroadcaster = {
    ...broadcaster,
    broadcast(event, payload, opts) {
      broadcaster.broadcast(event, payload, opts);
      publishMirror("event", event, payload, opts);
    },
    broadcastPluginEvent(event, payload, scope) {
      broadcaster.broadcastPluginEvent(event, payload, scope);
      publishMirror("plugin", event, payload, undefined, scope);
    },
  };

  return {
    broadcaster: wrapped,
    stop: () => unsub(),
  };
}

/**
 * Broadcasts terminal operator approval decisions across replicas so parked approval
 * waiters on the replica owning the agent turn resolve immediately.
 */
export class ClusterApprovalBridge {
  private readonly redis: RedisClientLike;
  private readonly replicaId: string;
  private readonly listeners = new Set<
    (msg: Omit<ClusterApprovalEnvelope, "originReplicaId">) => Promise<void> | void
  >();
  private unsub?: () => void;

  constructor(params: { redis: RedisClientLike; replicaId: string }) {
    this.redis = params.redis;
    this.replicaId = params.replicaId;
  }

  start(): void {
    if (this.unsub) {
      return;
    }
    this.unsub = this.redis.subscribeJson(CLUSTER_APPROVALS_CHANNEL, (raw: unknown) => {
      const msg = raw as Partial<ClusterApprovalEnvelope> | null;
      if (
        !msg ||
        msg.originReplicaId === this.replicaId ||
        typeof msg.recordId !== "string" ||
        typeof msg.decision !== "string"
      ) {
        return;
      }
      const event = {
        approvalKind: typeof msg.approvalKind === "string" ? msg.approvalKind : "exec",
        recordId: msg.recordId,
        decision: msg.decision,
        resolvedBy: msg.resolvedBy ?? null,
      };
      for (const listener of this.listeners) {
        void Promise.resolve(listener(event)).catch(() => {});
      }
    });
  }

  onRemoteResolved(
    listener: (msg: Omit<ClusterApprovalEnvelope, "originReplicaId">) => Promise<void> | void,
  ): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  async publishResolved(params: {
    approvalKind: string;
    recordId: string;
    decision: string;
    resolvedBy?: string | null;
  }): Promise<boolean> {
    const envelope: ClusterApprovalEnvelope = {
      originReplicaId: this.replicaId,
      approvalKind: params.approvalKind,
      recordId: params.recordId,
      decision: params.decision,
      resolvedBy: params.resolvedBy ?? null,
    };
    return this.redis.publishJson(CLUSTER_APPROVALS_CHANNEL, envelope);
  }

  stop(): void {
    this.unsub?.();
    this.unsub = undefined;
    this.listeners.clear();
  }
}

/**
 * Coordinates cross-replica `chat.abort` routing and `agent.wait` completion wakeup.
 */
export class ClusterRunCoordinator {
  private readonly registry: ClusterReplicaRegistry;
  private readonly localAbortHandlers = new Map<string, () => Promise<boolean> | boolean>();
  private readonly completionWaiters = new Map<
    string,
    Set<(completion: ClusterRunCompletion) => void>
  >();
  private unsubRpc?: () => void;
  private unsubEvents?: () => void;

  constructor(registry: ClusterReplicaRegistry) {
    this.registry = registry;
  }

  start(): void {
    this.unsubRpc = this.registry.registerRpcHandler("runs.abort", async (params) => {
      const req = params as { runId?: string } | null;
      if (!req?.runId) {
        return { aborted: false };
      }
      const handler = this.localAbortHandlers.get(req.runId);
      if (!handler) {
        return { aborted: false };
      }
      const aborted = await handler();
      return { aborted: Boolean(aborted) };
    });

    this.unsubEvents = this.registry.client.subscribeJson(
      CLUSTER_RUN_EVENTS_CHANNEL,
      (raw: unknown) => {
        const msg = raw as Partial<ClusterRunCompletion> | null;
        if (!msg || typeof msg.runId !== "string" || typeof msg.status !== "string") {
          return;
        }
        const completion: ClusterRunCompletion = {
          runId: msg.runId,
          ...(typeof msg.sessionKey === "string" ? { sessionKey: msg.sessionKey } : {}),
          status: msg.status as ClusterRunCompletion["status"],
          ...(typeof msg.error === "string" ? { error: msg.error } : {}),
          completedAt: typeof msg.completedAt === "number" ? msg.completedAt : Date.now(),
        };
        const waiters = this.completionWaiters.get(completion.runId);
        if (waiters) {
          this.completionWaiters.delete(completion.runId);
          for (const resolve of waiters) {
            resolve(completion);
          }
        }
      },
    );
  }

  async registerActiveRun(params: {
    runId: string;
    sessionKey?: string;
    onAbort: () => Promise<boolean> | boolean;
  }): Promise<void> {
    this.localAbortHandlers.set(params.runId, params.onAbort);
    const redis = this.registry.client;
    await redis.runFailOpen(
      "cluster:runs:register",
      async () => {
        await redis.set(
          `cluster:runs:${params.runId}`,
          JSON.stringify({
            replicaId: this.registry.replicaId,
            sessionKey: params.sessionKey,
            startedAt: Date.now(),
          }),
          "PX",
          RUN_INDEX_TTL_MS,
        );
        if (params.sessionKey) {
          await redis.sadd(`cluster:session-runs:${params.sessionKey}`, params.runId);
          await redis.pexpire(`cluster:session-runs:${params.sessionKey}`, RUN_INDEX_TTL_MS);
        }
        return true;
      },
      () => false,
    );
  }

  async completeRun(params: {
    runId: string;
    sessionKey?: string;
    status: "ok" | "error" | "aborted";
    error?: string;
  }): Promise<void> {
    this.localAbortHandlers.delete(params.runId);
    const completion: ClusterRunCompletion = {
      runId: params.runId,
      ...(params.sessionKey ? { sessionKey: params.sessionKey } : {}),
      status: params.status,
      ...(params.error ? { error: params.error } : {}),
      completedAt: Date.now(),
    };
    const redis = this.registry.client;
    await redis.runFailOpen(
      "cluster:runs:complete",
      async () => {
        await redis.set(
          `cluster:runs:done:${params.runId}`,
          JSON.stringify(completion),
          "PX",
          RUN_DONE_TTL_MS,
        );
        await redis.del(`cluster:runs:${params.runId}`);
        if (params.sessionKey) {
          await redis.srem(`cluster:session-runs:${params.sessionKey}`, params.runId);
        }
        return true;
      },
      () => false,
    );
    await redis.publishJson(CLUSTER_RUN_EVENTS_CHANNEL, completion);
  }

  async abortRun(runId: string): Promise<boolean> {
    const localHandler = this.localAbortHandlers.get(runId);
    if (localHandler) {
      return Boolean(await localHandler());
    }
    const raw = await this.registry.client.runFailOpen(
      "cluster:runs:lookup",
      () => this.registry.client.get(`cluster:runs:${runId}`),
      () => null,
    );
    if (!raw) {
      return false;
    }
    try {
      const parsed = JSON.parse(raw) as { replicaId?: string };
      if (!parsed.replicaId) {
        return false;
      }
      const res = await this.registry.callReplicaRpc<{ aborted?: boolean }>(
        parsed.replicaId,
        "runs.abort",
        { runId },
      );
      return Boolean(res?.aborted);
    } catch {
      return false;
    }
  }

  async waitForRunCompletion(
    runId: string,
    timeoutMs: number,
  ): Promise<ClusterRunCompletion | undefined> {
    const existingRaw = await this.registry.client.runFailOpen(
      "cluster:runs:done:get",
      () => this.registry.client.get(`cluster:runs:done:${runId}`),
      () => null,
    );
    if (existingRaw) {
      try {
        return JSON.parse(existingRaw) as ClusterRunCompletion;
      } catch {
        // Ignore malformed snapshot.
      }
    }

    return await new Promise<ClusterRunCompletion | undefined>((resolve) => {
      let waiters = this.completionWaiters.get(runId);
      if (!waiters) {
        waiters = new Set();
        this.completionWaiters.set(runId, waiters);
      }
      const onDone = (completion: ClusterRunCompletion) => {
        clearTimeout(timer);
        resolve(completion);
      };
      const timer = setTimeout(() => {
        const current = this.completionWaiters.get(runId);
        current?.delete(onDone);
        if (current && current.size === 0) {
          this.completionWaiters.delete(runId);
        }
        resolve(undefined);
      }, timeoutMs);
      timer.unref?.();
      waiters.add(onDone);
    });
  }

  stop(): void {
    this.unsubRpc?.();
    this.unsubRpc = undefined;
    this.unsubEvents?.();
    this.unsubEvents = undefined;
    this.localAbortHandlers.clear();
    this.completionWaiters.clear();
  }
}
