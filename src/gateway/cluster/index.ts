import { startClusterConfigSyncSubscriber } from "../../config/postgres-config-sync.js";
import { getSharedRedisClient, type RedisClientLike } from "../../infra/redis/client.js";
import { resolveGlobalSingleton } from "../../shared/global-singleton.js";
import { ClusterChannelCoordinator } from "./channel-leader.js";
import { CronLeaderElector } from "./cron-leader.js";
import { ClusterApprovalBridge, ClusterRunCoordinator } from "./event-bus.js";
import { ClusterNodeRelay, type LocalNodeInvokeExecutor } from "./node-relay.js";
import {
  ClusterReplicaRegistry,
  isRedisClusterEnabled,
  resolveClusterReplicaId,
} from "./replica-registry.js";

export type GatewayClusterHealthSnapshot = Readonly<{
  enabled: boolean;
  replicaId: string;
  redisHealthy: boolean;
  cronLeader: boolean;
  ownedChannels: string[];
}>;

export type GatewayClusterRuntime = Readonly<{
  replicaId: string;
  redis: RedisClientLike;
  registry: ClusterReplicaRegistry;
  approvals: ClusterApprovalBridge;
  runs: ClusterRunCoordinator;
  channels: ClusterChannelCoordinator;
  cron: CronLeaderElector;
  attachNodeRelay: (localExecutor: LocalNodeInvokeExecutor) => ClusterNodeRelay;
  getNodeRelay: () => ClusterNodeRelay | undefined;
  stop: () => Promise<void>;
}>;

type ClusterSingletonState = {
  runtime?: GatewayClusterRuntime;
};

const clusterState = resolveGlobalSingleton(
  Symbol.for("openclaw.gatewayClusterRuntime"),
  (): ClusterSingletonState => ({}),
);

export function createGatewayClusterRuntime(params: {
  redis: RedisClientLike;
  replicaId?: string;
  ttlMs?: number;
  renewMs?: number;
  watchIntervalMs?: number;
}): GatewayClusterRuntime {
  const replicaId = params.replicaId ?? resolveClusterReplicaId();
  const registry = new ClusterReplicaRegistry({
    redis: params.redis,
    replicaId,
    ttlMs: params.ttlMs,
    heartbeatMs: params.renewMs,
  });
  const approvals = new ClusterApprovalBridge({ redis: params.redis, replicaId });
  const runs = new ClusterRunCoordinator(registry);
  const channels = new ClusterChannelCoordinator({
    registry,
    ttlMs: params.ttlMs,
    renewMs: params.renewMs,
    watchIntervalMs: params.watchIntervalMs,
  });
  const cron = new CronLeaderElector({
    registry,
    ttlMs: params.ttlMs,
    renewMs: params.renewMs,
    watchIntervalMs: params.watchIntervalMs,
  });
  let nodeRelay: ClusterNodeRelay | undefined;

  void registry.start();
  approvals.start();
  runs.start();
  channels.start();
  const stopConfigSync = startClusterConfigSyncSubscriber({
    redis: params.redis,
    replicaId,
  });

  return {
    replicaId,
    redis: params.redis,
    registry,
    approvals,
    runs,
    channels,
    cron,
    attachNodeRelay(localExecutor) {
      if (nodeRelay) {
        return nodeRelay;
      }
      nodeRelay = new ClusterNodeRelay({
        redis: params.redis,
        replicaId,
        localExecutor,
      });
      void nodeRelay.start();
      return nodeRelay;
    },
    getNodeRelay: () => nodeRelay,
    async stop() {
      stopConfigSync();
      await Promise.allSettled([cron.stop(), channels.stop(), nodeRelay?.stop(), registry.stop()]);
      approvals.stop();
      runs.stop();
    },
  };
}

export function getOrStartGatewayClusterRuntime(
  env: NodeJS.ProcessEnv = process.env,
): GatewayClusterRuntime | undefined {
  if (!isRedisClusterEnabled(env)) {
    return undefined;
  }
  if (clusterState.runtime) {
    return clusterState.runtime;
  }
  const redis = getSharedRedisClient(env);
  if (!redis) {
    return undefined;
  }
  clusterState.runtime = createGatewayClusterRuntime({
    redis,
    replicaId: resolveClusterReplicaId(env),
  });
  return clusterState.runtime;
}

export function getGatewayClusterHealthSnapshot(
  env: NodeJS.ProcessEnv = process.env,
): GatewayClusterHealthSnapshot {
  const runtime = clusterState.runtime;
  if (!runtime) {
    return {
      enabled: isRedisClusterEnabled(env),
      replicaId: resolveClusterReplicaId(env),
      redisHealthy: Boolean(getSharedRedisClient(env)?.isHealthy),
      cronLeader: false,
      ownedChannels: [],
    };
  }
  return {
    enabled: true,
    replicaId: runtime.replicaId,
    redisHealthy: runtime.redis.isHealthy,
    cronLeader: runtime.cron.isLeader,
    ownedChannels: runtime.channels.listOwnedChannels(),
  };
}

export async function resetGatewayClusterRuntimeForTest(): Promise<void> {
  const active = clusterState.runtime;
  clusterState.runtime = undefined;
  if (active) {
    await active.stop();
  }
}

export {
  ClusterChannelCoordinator,
  wrapChannelManagerWithClusterLeases,
} from "./channel-leader.js";
export { CronLeaderElector } from "./cron-leader.js";
export {
  ClusterApprovalBridge,
  ClusterRunCoordinator,
  wrapBroadcasterWithClusterBus,
  type GatewayBroadcaster,
} from "./event-bus.js";
export { ClusterNodeRelay, type RemoteNodePresence } from "./node-relay.js";
export {
  ClusterReplicaRegistry,
  isRedisClusterEnabled,
  resolveClusterReplicaId,
} from "./replica-registry.js";
