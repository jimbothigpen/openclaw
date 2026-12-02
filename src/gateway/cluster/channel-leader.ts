import type { ChannelId } from "../../channels/plugins/types.public.js";
import {
  acquireRedisLease,
  readRedisLeaseOwner,
  type RedisLeaseHandle,
} from "../../infra/redis/lease.js";
import type {
  ChannelAccountStartOutcome,
  StartChannelOptions,
  StopChannelOptions,
} from "../server-channel-runtime.types.js";
import type { ClusterReplicaRegistry } from "./replica-registry.js";

const DEFAULT_CHANNEL_LEASE_TTL_MS = 15_000;
const DEFAULT_CHANNEL_LEASE_RENEW_MS = 5_000;
const DEFAULT_CHANNEL_WATCH_INTERVAL_MS = 3_000;
const CHANNEL_RELEASED_TOPIC = "cluster:channel:released";

export type ChannelLeaseTarget = Readonly<{
  channelId: ChannelId;
  accountId: string;
}>;

export type ChannelOutboundRelayHandler = (payload: {
  channelId: string;
  accountId: string;
  request: unknown;
}) => Promise<unknown>;

function channelLeaseKey(channelId: string, accountId: string): string {
  return `lease:channel:${channelId}:${accountId}`;
}

function channelTargetId(channelId: string, accountId: string): string {
  return `${channelId}:${accountId}`;
}

/**
 * Coordinates single-active ownership of stateful channel connections
 * (e.g. Telegram polling, Discord Gateway WS, WhatsApp Baileys) across replicas
 * via per-`(channelId, accountId)` Redis leases, automatic standby failover, and
 * cross-replica outbound send relay.
 */
export class ClusterChannelCoordinator {
  private readonly registry: ClusterReplicaRegistry;
  private readonly ttlMs: number;
  private readonly renewMs: number;
  private readonly watchIntervalMs: number;
  private readonly ownedLeases = new Map<string, RedisLeaseHandle>();
  private readonly watchedTargets = new Map<
    string,
    {
      channelId: ChannelId;
      accountId: string;
      onAcquire: () => Promise<void>;
      onLost: () => Promise<void>;
    }
  >();
  private outboundHandler?: ChannelOutboundRelayHandler;
  private unsubReleased?: () => void;
  private unsubOutboundRpc?: () => void;
  private watchTimer?: ReturnType<typeof setInterval>;
  private stopped = false;

  constructor(params: {
    registry: ClusterReplicaRegistry;
    ttlMs?: number;
    renewMs?: number;
    watchIntervalMs?: number;
  }) {
    this.registry = params.registry;
    this.ttlMs = Math.max(2_000, params.ttlMs ?? DEFAULT_CHANNEL_LEASE_TTL_MS);
    this.renewMs = Math.max(
      500,
      Math.min(params.renewMs ?? DEFAULT_CHANNEL_LEASE_RENEW_MS, Math.floor(this.ttlMs / 2)),
    );
    this.watchIntervalMs = Math.max(
      500,
      params.watchIntervalMs ?? DEFAULT_CHANNEL_WATCH_INTERVAL_MS,
    );
  }

  start(): void {
    this.stopped = false;
    this.unsubReleased = this.registry.client.subscribeJson(
      CHANNEL_RELEASED_TOPIC,
      (raw: unknown) => {
        const msg = raw as { targetId?: string } | null;
        if (msg?.targetId) {
          void this.tryClaimWatchedTarget(msg.targetId);
        }
      },
    );
    this.unsubOutboundRpc = this.registry.registerRpcHandler("channel.outbound", async (params) => {
      if (!this.outboundHandler) {
        throw new Error("Local channel outbound handler not registered");
      }
      const req = params as { channelId: string; accountId: string; request: unknown };
      return await this.outboundHandler(req);
    });
    this.watchTimer = setInterval(() => {
      if (!this.stopped) {
        void this.pollStandbyTargets();
      }
    }, this.watchIntervalMs);
    this.watchTimer.unref?.();
  }

  setLocalOutboundHandler(handler: ChannelOutboundRelayHandler): void {
    this.outboundHandler = handler;
  }

  isLocalOwner(channelId: string, accountId: string): boolean {
    return this.ownedLeases.has(channelTargetId(channelId, accountId));
  }

  listOwnedChannels(): string[] {
    return [...this.ownedLeases.keys()].toSorted();
  }

  async lookupOwnerReplica(channelId: string, accountId: string): Promise<string | undefined> {
    if (this.isLocalOwner(channelId, accountId)) {
      return this.registry.replicaId;
    }
    return await this.registry.client.runFailOpen(
      "cluster:channel:owner",
      () => readRedisLeaseOwner(this.registry.client, channelLeaseKey(channelId, accountId)),
      () => undefined,
    );
  }

  /**
   * Registers a channel account for active-standby lease coordination.
   * Immediately attempts acquisition; if held by another replica, stays on standby
   * and automatically promotes when the peer lease expires or releases.
   */
  async claimOrStandby(params: {
    channelId: ChannelId;
    accountId: string;
    onAcquire: () => Promise<void>;
    onLost: () => Promise<void>;
  }): Promise<boolean> {
    const targetId = channelTargetId(params.channelId, params.accountId);
    this.watchedTargets.set(targetId, params);
    return await this.tryClaimWatchedTarget(targetId);
  }

  async releaseChannel(channelId: ChannelId, accountId: string): Promise<void> {
    const targetId = channelTargetId(channelId, accountId);
    this.watchedTargets.delete(targetId);
    const lease = this.ownedLeases.get(targetId);
    if (!lease) {
      return;
    }
    this.ownedLeases.delete(targetId);
    this.registry.setOwnedChannel(targetId, false);
    await lease.release();
    await this.registry.client.publishJson(CHANNEL_RELEASED_TOPIC, {
      targetId,
      channelId,
      accountId,
      previousOwner: this.registry.replicaId,
    });
  }

  async relayOutbound<T = unknown>(params: {
    channelId: string;
    accountId: string;
    request: unknown;
    timeoutMs?: number;
  }): Promise<T> {
    if (this.isLocalOwner(params.channelId, params.accountId)) {
      if (!this.outboundHandler) {
        throw new Error("Local channel outbound handler not registered");
      }
      return (await this.outboundHandler({
        channelId: params.channelId,
        accountId: params.accountId,
        request: params.request,
      })) as T;
    }
    const owner = await this.lookupOwnerReplica(params.channelId, params.accountId);
    if (!owner) {
      throw new Error(
        `No active cluster owner for channel ${params.channelId}:${params.accountId}`,
      );
    }
    return await this.registry.callReplicaRpc<T>(
      owner,
      "channel.outbound",
      {
        channelId: params.channelId,
        accountId: params.accountId,
        request: params.request,
      },
      params.timeoutMs,
    );
  }

  async pollStandbyTargets(): Promise<void> {
    for (const targetId of this.watchedTargets.keys()) {
      if (!this.ownedLeases.has(targetId)) {
        await this.tryClaimWatchedTarget(targetId);
      }
    }
  }

  private async tryClaimWatchedTarget(targetId: string): Promise<boolean> {
    if (this.stopped || this.ownedLeases.has(targetId)) {
      return this.ownedLeases.has(targetId);
    }
    const target = this.watchedTargets.get(targetId);
    if (!target) {
      return false;
    }
    const lease = await this.registry.client.runFailOpen(
      "cluster:channel:acquire",
      () =>
        acquireRedisLease({
          client: this.registry.client,
          key: channelLeaseKey(target.channelId, target.accountId),
          ownerId: this.registry.replicaId,
          ttlMs: this.ttlMs,
          renewIntervalMs: this.renewMs,
          onLost: () => {
            this.ownedLeases.delete(targetId);
            this.registry.setOwnedChannel(targetId, false);
            void target.onLost().catch(() => {});
          },
        }),
      () => undefined,
    );
    if (!lease) {
      return false;
    }
    this.ownedLeases.set(targetId, lease);
    this.registry.setOwnedChannel(targetId, true);
    try {
      await target.onAcquire();
      return true;
    } catch (error) {
      this.ownedLeases.delete(targetId);
      this.registry.setOwnedChannel(targetId, false);
      await lease.release();
      throw error;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.watchTimer) {
      clearInterval(this.watchTimer);
      this.watchTimer = undefined;
    }
    this.unsubReleased?.();
    this.unsubReleased = undefined;
    this.unsubOutboundRpc?.();
    this.unsubOutboundRpc = undefined;
    const targets = [...this.ownedLeases.entries()];
    this.ownedLeases.clear();
    this.watchedTargets.clear();
    for (const [targetId, lease] of targets) {
      this.registry.setOwnedChannel(targetId, false);
      await lease.release();
      await this.registry.client.publishJson(CHANNEL_RELEASED_TOPIC, {
        targetId,
        previousOwner: this.registry.replicaId,
      });
    }
  }
}

type ChannelManagerLike = {
  startChannel: (
    channel: ChannelId,
    accountId?: string,
    opts?: StartChannelOptions,
  ) => Promise<ReadonlyMap<string, ChannelAccountStartOutcome>>;
  stopChannel: (
    channel: ChannelId,
    accountId?: string,
    opts?: StopChannelOptions,
  ) => Promise<unknown>;
};

/**
 * Wraps a `ChannelManager` so `startChannel`/`stopChannel` enforce per-`(channel, account)`
 * Redis lease ownership in active-active Swarm deployments.
 */
export function wrapChannelManagerWithClusterLeases<T extends ChannelManagerLike>(
  manager: T,
  coordinator: ClusterChannelCoordinator,
): T {
  const baseStartChannel = manager.startChannel.bind(manager);
  const baseStopChannel = manager.stopChannel.bind(manager);

  return {
    ...manager,
    async startChannel(
      channel: ChannelId,
      accountId?: string,
      opts?: StartChannelOptions,
    ): Promise<ReadonlyMap<string, ChannelAccountStartOutcome>> {
      const normalizedAccountId = accountId?.trim() || "default";
      let startOutcomes: ReadonlyMap<string, ChannelAccountStartOutcome> = new Map([
        [normalizedAccountId, { status: "skipped", reason: "autostart-suppressed" }],
      ]);
      await coordinator.claimOrStandby({
        channelId: channel,
        accountId: normalizedAccountId,
        onAcquire: async () => {
          startOutcomes = await baseStartChannel(channel, accountId, opts);
        },
        onLost: async () => {
          await baseStopChannel(channel, accountId, { manual: false });
        },
      });
      return startOutcomes;
    },
    stopChannel: (async (channel: ChannelId, accountId?: string, opts?: StopChannelOptions) => {
      const normalizedAccountId = accountId?.trim() || "default";
      await coordinator.releaseChannel(channel, normalizedAccountId);
      return await baseStopChannel(channel, accountId, opts);
    }) as T["stopChannel"],
  };
}
