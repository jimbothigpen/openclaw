import { randomUUID } from "node:crypto";
import type { RedisClientLike } from "../../infra/redis/client.js";
import type { NodeInvokeResult, NodeRegistry, NodeSession } from "../node-registry.js";

type NodeInvokeParams = Parameters<NodeRegistry["invoke"]>[0];

const NODE_PRESENCE_TTL_MS = 30_000;
const NODE_PRESENCE_REFRESH_MS = 10_000;
const NODE_EVENTS_CHANNEL = "cluster:nodes:events";
const STREAM_MAX_LEN = 2000;

const CAS_DELETE_NODE_LUA = `
local cur = redis.call("GET", KEYS[1])
if cur and string.find(cur, ARGV[1], 1, true) then
  return redis.call("DEL", KEYS[1])
end
return 0
`;

export type RemoteNodePresence = Readonly<{
  nodeId: string;
  replicaId: string;
  displayName?: string;
  platform?: string;
  version?: string;
  caps: string[];
  commands: string[];
  connectedAtMs: number;
}>;

type NodeInvokeRequestFrame = Readonly<{
  invokeId: string;
  originReplicaId: string;
  nodeId: string;
  command: string;
  params?: unknown;
  timeoutMs?: number;
  idempotencyKey?: string;
}>;

type NodeInvokeResponseFrame =
  | Readonly<{
      invokeId: string;
      kind: "progress";
      payload: unknown;
    }>
  | Readonly<{
      invokeId: string;
      kind: "result";
      result: NodeInvokeResult;
    }>;

export type LocalNodeInvokeExecutor = (
  params: NodeInvokeParams & { onProgress?: (payload: unknown) => void },
) => Promise<NodeInvokeResult>;

/**
 * Mirrors connected Node WebSocket presence across replicas and relays cross-replica
 * `node.invoke` requests + streaming progress/results over Redis Streams.
 */
export class ClusterNodeRelay {
  readonly replicaId: string;
  private readonly redis: RedisClientLike;
  private readonly localExecutor: LocalNodeInvokeExecutor;
  private readonly localNodes = new Map<string, RemoteNodePresence>();
  private readonly remoteNodes = new Map<string, RemoteNodePresence>();
  private readonly pendingRemoteInvokes = new Map<
    string,
    {
      resolve: (res: NodeInvokeResult) => void;
      onProgress?: (payload: unknown) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  private reqStreamCursor = "0-0";
  private resStreamCursor = "0-0";
  private unsubEvents?: () => void;
  private unsubReqWake?: () => void;
  private unsubResWake?: () => void;
  private refreshTimer?: ReturnType<typeof setInterval>;
  private drainingReq = false;
  private drainReqPending = false;
  private drainingRes = false;
  private drainResPending = false;
  private stopped = false;

  constructor(params: {
    redis: RedisClientLike;
    replicaId: string;
    localExecutor: LocalNodeInvokeExecutor;
  }) {
    this.redis = params.redis;
    this.replicaId = params.replicaId;
    this.localExecutor = params.localExecutor;
  }

  private get reqStreamKey(): string {
    return `cluster:node-invoke:req:${this.replicaId}`;
  }

  private get resStreamKey(): string {
    return `cluster:node-invoke:res:${this.replicaId}`;
  }

  async start(): Promise<void> {
    this.stopped = false;
    this.unsubEvents = this.redis.subscribeJson(NODE_EVENTS_CHANNEL, (raw: unknown) => {
      const msg = raw as {
        type?: "connected" | "disconnected";
        node?: RemoteNodePresence;
        nodeId?: string;
        replicaId?: string;
      } | null;
      if (!msg || msg.replicaId === this.replicaId) {
        return;
      }
      if (msg.type === "connected" && msg.node && msg.node.replicaId !== this.replicaId) {
        this.remoteNodes.set(msg.node.nodeId, msg.node);
      } else if (msg.type === "disconnected" && typeof msg.nodeId === "string") {
        const current = this.remoteNodes.get(msg.nodeId);
        if (!current || current.replicaId === msg.replicaId) {
          this.remoteNodes.delete(msg.nodeId);
        }
      }
    });

    this.unsubReqWake = this.redis.subscribeJson(
      `cluster:node-invoke:wake:req:${this.replicaId}`,
      () => {
        void this.drainIncomingRequests();
      },
    );
    this.unsubResWake = this.redis.subscribeJson(
      `cluster:node-invoke:wake:res:${this.replicaId}`,
      () => {
        void this.drainIncomingResponses();
      },
    );

    await this.hydrateRemotePresence();
    this.refreshTimer = setInterval(() => {
      if (!this.stopped) {
        void this.refreshLocalPresence();
        void this.drainIncomingRequests();
        void this.drainIncomingResponses();
      }
    }, NODE_PRESENCE_REFRESH_MS);
    this.refreshTimer.unref?.();
  }

  async hydrateRemotePresence(): Promise<void> {
    await this.redis.runFailOpen(
      "cluster:nodes:hydrate",
      async () => {
        const keys = await this.redis.keys("cluster:nodes:*");
        for (const key of keys) {
          const raw = await this.redis.get(key);
          if (!raw) {
            continue;
          }
          try {
            const parsed = JSON.parse(raw) as RemoteNodePresence;
            if (parsed.nodeId && parsed.replicaId && parsed.replicaId !== this.replicaId) {
              this.remoteNodes.set(parsed.nodeId, parsed);
            }
          } catch {
            // Skip invalid presence payloads.
          }
        }
        return true;
      },
      () => false,
    );
  }

  async registerLocalNode(
    node: Pick<
      NodeSession,
      "nodeId" | "displayName" | "platform" | "version" | "caps" | "commands" | "connectedAtMs"
    >,
  ): Promise<void> {
    const presence: RemoteNodePresence = {
      nodeId: node.nodeId,
      replicaId: this.replicaId,
      ...(node.displayName ? { displayName: node.displayName } : {}),
      ...(node.platform ? { platform: node.platform } : {}),
      ...(node.version ? { version: node.version } : {}),
      caps: [...(node.caps ?? [])],
      commands: [...(node.commands ?? [])],
      connectedAtMs: node.connectedAtMs,
    };
    this.localNodes.set(node.nodeId, presence);
    this.remoteNodes.delete(node.nodeId);
    await this.redis.runFailOpen(
      "cluster:nodes:register",
      async () => {
        await this.redis.set(
          `cluster:nodes:${node.nodeId}`,
          JSON.stringify(presence),
          "PX",
          NODE_PRESENCE_TTL_MS,
        );
        return true;
      },
      () => false,
    );
    await this.redis.publishJson(NODE_EVENTS_CHANNEL, {
      type: "connected",
      replicaId: this.replicaId,
      node: presence,
    });
  }

  async unregisterLocalNode(nodeId: string): Promise<void> {
    this.localNodes.delete(nodeId);
    await this.redis.runFailOpen(
      "cluster:nodes:unregister",
      async () => {
        await this.redis.eval(
          CAS_DELETE_NODE_LUA,
          1,
          `cluster:nodes:${nodeId}`,
          `"replicaId":"${this.replicaId}"`,
        );
        return true;
      },
      () => false,
    );
    await this.redis.publishJson(NODE_EVENTS_CHANNEL, {
      type: "disconnected",
      replicaId: this.replicaId,
      nodeId,
    });
  }

  listRemoteNodes(): RemoteNodePresence[] {
    return [...this.remoteNodes.values()];
  }

  getRemoteNode(nodeId: string): RemoteNodePresence | undefined {
    return this.remoteNodes.get(nodeId);
  }

  async lookupNodeOwnerReplica(nodeId: string): Promise<string | undefined> {
    const cached = this.remoteNodes.get(nodeId);
    if (cached) {
      return cached.replicaId;
    }
    const raw = await this.redis.runFailOpen(
      "cluster:nodes:lookup",
      () => this.redis.get(`cluster:nodes:${nodeId}`),
      () => null,
    );
    if (!raw) {
      return undefined;
    }
    try {
      const parsed = JSON.parse(raw) as RemoteNodePresence;
      if (parsed.replicaId && parsed.replicaId !== this.replicaId) {
        this.remoteNodes.set(nodeId, parsed);
        return parsed.replicaId;
      }
      return parsed.replicaId;
    } catch {
      return undefined;
    }
  }

  async invokeRemoteNode(
    params: NodeInvokeParams & { onProgress?: (payload: unknown) => void },
  ): Promise<NodeInvokeResult> {
    const ownerReplicaId = await this.lookupNodeOwnerReplica(params.nodeId);
    if (!ownerReplicaId || ownerReplicaId === this.replicaId) {
      return {
        ok: false,
        error: { code: "NOT_CONNECTED", message: `node not connected: ${params.nodeId}` },
      };
    }

    const invokeId = randomUUID();
    const timeoutMs = Math.max(1_000, params.timeoutMs ?? 30_000);
    const frame: NodeInvokeRequestFrame = {
      invokeId,
      originReplicaId: this.replicaId,
      nodeId: params.nodeId,
      command: params.command,
      ...(params.params !== undefined ? { params: params.params } : {}),
      timeoutMs,
      ...(params.idempotencyKey ? { idempotencyKey: params.idempotencyKey } : {}),
    };

    return await new Promise<NodeInvokeResult>((resolve) => {
      const timer = setTimeout(() => {
        this.pendingRemoteInvokes.delete(invokeId);
        resolve({
          ok: false,
          error: { code: "TIMEOUT", message: `remote node invoke timed out (${params.nodeId})` },
        });
      }, timeoutMs);
      timer.unref?.();
      this.pendingRemoteInvokes.set(invokeId, {
        resolve,
        onProgress: params.onProgress,
        timer,
      });

      void this.redis
        .runFailOpen(
          "cluster:nodes:invoke:send",
          async () => {
            await this.redis.xadd(`cluster:node-invoke:req:${ownerReplicaId}`, STREAM_MAX_LEN, {
              frame: JSON.stringify(frame),
            });
            await this.redis.publishJson(`cluster:node-invoke:wake:req:${ownerReplicaId}`, {
              invokeId,
            });
            return true;
          },
          () => false,
        )
        .then((sent) => {
          if (!sent) {
            const pending = this.pendingRemoteInvokes.get(invokeId);
            if (pending) {
              clearTimeout(pending.timer);
              this.pendingRemoteInvokes.delete(invokeId);
              pending.resolve({
                ok: false,
                error: { code: "UNAVAILABLE", message: "Redis relay unavailable" },
              });
            }
          }
        });
    });
  }

  private async refreshLocalPresence(): Promise<void> {
    for (const presence of this.localNodes.values()) {
      await this.redis.runFailOpen(
        "cluster:nodes:refresh",
        async () => {
          await this.redis.set(
            `cluster:nodes:${presence.nodeId}`,
            JSON.stringify(presence),
            "PX",
            NODE_PRESENCE_TTL_MS,
          );
          return true;
        },
        () => false,
      );
    }
  }

  private async drainIncomingRequests(): Promise<void> {
    if (this.stopped) {
      return;
    }
    if (this.drainingReq) {
      this.drainReqPending = true;
      return;
    }
    this.drainingReq = true;
    try {
      do {
        this.drainReqPending = false;
        const entries = await this.redis.runFailOpen(
          "cluster:nodes:xread:req",
          () => this.redis.xread(this.reqStreamKey, this.reqStreamCursor, { count: 50 }),
          () => [],
        );
        for (const entry of entries) {
          this.reqStreamCursor = entry.id;
          const rawFrame = entry.fields.frame;
          if (!rawFrame) {
            continue;
          }
          let frame: NodeInvokeRequestFrame;
          try {
            frame = JSON.parse(rawFrame) as NodeInvokeRequestFrame;
          } catch {
            continue;
          }
          void this.executeRelayedRequest(frame);
        }
      } while (this.drainReqPending && !this.stopped);
    } finally {
      this.drainingReq = false;
    }
  }

  private async executeRelayedRequest(frame: NodeInvokeRequestFrame): Promise<void> {
    const sendResponse = async (resFrame: NodeInvokeResponseFrame) => {
      await this.redis.runFailOpen(
        "cluster:nodes:xadd:res",
        async () => {
          await this.redis.xadd(
            `cluster:node-invoke:res:${frame.originReplicaId}`,
            STREAM_MAX_LEN,
            {
              frame: JSON.stringify(resFrame),
            },
          );
          await this.redis.publishJson(`cluster:node-invoke:wake:res:${frame.originReplicaId}`, {
            invokeId: frame.invokeId,
          });
          return true;
        },
        () => false,
      );
    };

    try {
      const result = await this.localExecutor({
        nodeId: frame.nodeId,
        command: frame.command,
        params: frame.params,
        timeoutMs: frame.timeoutMs,
        idempotencyKey: frame.idempotencyKey,
        onProgress: (payload: unknown) => {
          void sendResponse({ invokeId: frame.invokeId, kind: "progress", payload });
        },
      });
      await sendResponse({ invokeId: frame.invokeId, kind: "result", result });
    } catch (error) {
      await sendResponse({
        invokeId: frame.invokeId,
        kind: "result",
        result: {
          ok: false,
          error: {
            code: "INTERNAL",
            message: error instanceof Error ? error.message : String(error),
          },
        },
      });
    }
  }

  private async drainIncomingResponses(): Promise<void> {
    if (this.stopped) {
      return;
    }
    if (this.drainingRes) {
      this.drainResPending = true;
      return;
    }
    this.drainingRes = true;
    try {
      do {
        this.drainResPending = false;
        const entries = await this.redis.runFailOpen(
          "cluster:nodes:xread:res",
          () => this.redis.xread(this.resStreamKey, this.resStreamCursor, { count: 100 }),
          () => [],
        );
        for (const entry of entries) {
          this.resStreamCursor = entry.id;
          const rawFrame = entry.fields.frame;
          if (!rawFrame) {
            continue;
          }
          let frame: NodeInvokeResponseFrame;
          try {
            frame = JSON.parse(rawFrame) as NodeInvokeResponseFrame;
          } catch {
            continue;
          }
          const pending = this.pendingRemoteInvokes.get(frame.invokeId);
          if (!pending) {
            continue;
          }
          if (frame.kind === "progress") {
            pending.onProgress?.(frame.payload);
          } else {
            clearTimeout(pending.timer);
            this.pendingRemoteInvokes.delete(frame.invokeId);
            pending.resolve(frame.result);
          }
        }
      } while (this.drainResPending && !this.stopped);
    } finally {
      this.drainingRes = false;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.refreshTimer) {
      clearInterval(this.refreshTimer);
      this.refreshTimer = undefined;
    }
    this.unsubEvents?.();
    this.unsubReqWake?.();
    this.unsubResWake?.();
    for (const [id, pending] of this.pendingRemoteInvokes) {
      clearTimeout(pending.timer);
      pending.resolve({
        ok: false,
        error: { code: "UNAVAILABLE", message: "Cluster node relay stopped" },
      });
      this.pendingRemoteInvokes.delete(id);
    }
    for (const nodeId of [...this.localNodes.keys()]) {
      await this.unregisterLocalNode(nodeId);
    }
  }
}
