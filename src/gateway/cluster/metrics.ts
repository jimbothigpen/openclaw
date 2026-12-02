import { getGatewayClusterHealthSnapshot } from "./index.js";

function escapePromLabel(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll('"', '\\"');
}

/**
 * Renders OpenClaw cluster replica, Redis health, Cron leadership, and owned channel lease
 * metrics in Prometheus text exposition format (0.0.4).
 */
export function renderGatewayClusterPrometheusMetrics(
  env: NodeJS.ProcessEnv = process.env,
): string {
  const snapshot = getGatewayClusterHealthSnapshot(env);
  const replica = escapePromLabel(snapshot.replicaId);
  const lines = [
    "# HELP openclaw_cluster_enabled Whether Tier 2 Redis active-active clustering is enabled (1=yes, 0=no).",
    "# TYPE openclaw_cluster_enabled gauge",
    `openclaw_cluster_enabled{replica_id="${replica}"} ${snapshot.enabled ? 1 : 0}`,
    "# HELP openclaw_cluster_redis_healthy Whether the shared Redis client is currently healthy (1=yes, 0=no).",
    "# TYPE openclaw_cluster_redis_healthy gauge",
    `openclaw_cluster_redis_healthy{replica_id="${replica}"} ${snapshot.redisHealthy ? 1 : 0}`,
    "# HELP openclaw_cluster_cron_leader Whether this replica currently holds the cluster Cron leader lease (1=yes, 0=no).",
    "# TYPE openclaw_cluster_cron_leader gauge",
    `openclaw_cluster_cron_leader{replica_id="${replica}"} ${snapshot.cronLeader ? 1 : 0}`,
    "# HELP openclaw_cluster_owned_channels Number of stateful channel account leases owned by this replica.",
    "# TYPE openclaw_cluster_owned_channels gauge",
    `openclaw_cluster_owned_channels{replica_id="${replica}"} ${snapshot.ownedChannels.length}`,
  ];
  return `${lines.join("\n")}\n`;
}
