import { acquireRedisLease, type RedisLeaseHandle } from "../../infra/redis/lease.js";
import type { ClusterReplicaRegistry } from "./replica-registry.js";

const CRON_LEADER_LEASE_KEY = "lease:cron-leader";
const CRON_RELEASED_TOPIC = "cluster:cron:released";
const DEFAULT_CRON_LEASE_TTL_MS = 15_000;
const DEFAULT_CRON_LEASE_RENEW_MS = 5_000;
const DEFAULT_CRON_WATCH_MS = 3_000;

export type CronLeaderCallbacks = Readonly<{
  onElected: () => Promise<void>;
  onDemoted: () => Promise<void>;
}>;

/**
 * Coordinates single-leader Cron execution across multi-replica Gateway instances while
 * allowing per-replica `GatewayScheduler` timers to run locally on every replica.
 */
export class CronLeaderElector {
  private readonly registry: ClusterReplicaRegistry;
  private readonly ttlMs: number;
  private readonly renewMs: number;
  private readonly watchIntervalMs: number;
  private lease?: RedisLeaseHandle;
  private callbacks?: CronLeaderCallbacks;
  private unsubReleased?: () => void;
  private watchTimer?: ReturnType<typeof setInterval>;
  private stopped = false;

  constructor(params: {
    registry: ClusterReplicaRegistry;
    ttlMs?: number;
    renewMs?: number;
    watchIntervalMs?: number;
  }) {
    this.registry = params.registry;
    this.ttlMs = Math.max(2_000, params.ttlMs ?? DEFAULT_CRON_LEASE_TTL_MS);
    this.renewMs = Math.max(
      500,
      Math.min(params.renewMs ?? DEFAULT_CRON_LEASE_RENEW_MS, Math.floor(this.ttlMs / 2)),
    );
    this.watchIntervalMs = Math.max(500, params.watchIntervalMs ?? DEFAULT_CRON_WATCH_MS);
  }

  get isLeader(): boolean {
    return Boolean(this.lease);
  }

  async start(callbacks: CronLeaderCallbacks): Promise<boolean> {
    this.stopped = false;
    this.callbacks = callbacks;
    this.unsubReleased?.();
    this.unsubReleased = this.registry.client.subscribeJson(CRON_RELEASED_TOPIC, () => {
      void this.tryElect();
    });
    if (this.watchTimer) {
      clearInterval(this.watchTimer);
    }
    this.watchTimer = setInterval(() => {
      if (!this.stopped && !this.lease) {
        void this.tryElect();
      }
    }, this.watchIntervalMs);
    this.watchTimer.unref?.();
    return await this.tryElect();
  }

  async tryElect(): Promise<boolean> {
    if (this.stopped || this.lease || !this.callbacks) {
      return Boolean(this.lease);
    }
    const callbacks = this.callbacks;
    const lease = await this.registry.client.runFailOpen(
      "cluster:cron:acquire",
      () =>
        acquireRedisLease({
          client: this.registry.client,
          key: CRON_LEADER_LEASE_KEY,
          ownerId: this.registry.replicaId,
          ttlMs: this.ttlMs,
          renewIntervalMs: this.renewMs,
          onLost: () => {
            this.lease = undefined;
            this.registry.setCronLeader(false);
            void callbacks.onDemoted().catch(() => {});
          },
        }),
      () => undefined,
    );
    if (!lease) {
      return false;
    }
    this.lease = lease;
    this.registry.setCronLeader(true);
    try {
      await callbacks.onElected();
      return true;
    } catch (error) {
      this.lease = undefined;
      this.registry.setCronLeader(false);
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
    const activeLease = this.lease;
    this.lease = undefined;
    this.registry.setCronLeader(false);
    if (activeLease) {
      await this.callbacks?.onDemoted().catch(() => {});
      await activeLease.release();
      await this.registry.client.publishJson(CRON_RELEASED_TOPIC, {
        previousLeader: this.registry.replicaId,
      });
    }
  }
}
