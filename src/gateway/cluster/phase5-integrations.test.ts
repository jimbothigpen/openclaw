import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { resolveHttpMcpServerLaunchConfig } from "../../agents/mcp-http.js";
import { hydrateEnvSecretsFromFiles } from "../../infra/env-secret-files.js";
import { setSharedRedisClientForTest } from "../../infra/redis/client.js";
import { InMemoryRedisMock } from "../../infra/redis/mock-client.js";
import { getOrStartGatewayClusterRuntime, resetGatewayClusterRuntimeForTest } from "./index.js";
import { renderGatewayClusterPrometheusMetrics } from "./metrics.js";

const tempDirs: string[] = [];

function makeSecretFile(name: string, content: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-p5-"));
  tempDirs.push(dir);
  const filePath = path.join(dir, name);
  fs.writeFileSync(filePath, content, "utf8");
  return filePath;
}

afterEach(async () => {
  await resetGatewayClusterRuntimeForTest();
  setSharedRedisClientForTest(undefined);
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }
});

describe("Phase 5 Core Observability, Cluster Metrics & MCP Secret Files", () => {
  it("auto-hydrates OTEL_EXPORTER_OTLP_HEADERS_FILE via env-secret-files", () => {
    const headersFile = makeSecretFile(
      "otel-headers",
      "Authorization=Basic%20dXNlcjpwYXNz,x-org=acme\n",
    );
    const env: NodeJS.ProcessEnv = { OTEL_EXPORTER_OTLP_HEADERS_FILE: headersFile };
    const hydrated = hydrateEnvSecretsFromFiles(env);
    expect(hydrated).toContain("OTEL_EXPORTER_OTLP_HEADERS");
    expect(env.OTEL_EXPORTER_OTLP_HEADERS).toBe("Authorization=Basic%20dXNlcjpwYXNz,x-org=acme");
  });

  it("renders Prometheus cluster replica, Redis health, cron leader, and channel lease gauges", async () => {
    const redis = new InMemoryRedisMock();
    setSharedRedisClientForTest(redis);
    const runtime = getOrStartGatewayClusterRuntime({
      OPENCLAW_CLUSTER_MODE: "redis",
      OPENCLAW_REPLICA_ID: "gw-rep-1",
    });
    expect(runtime).toBeDefined();
    await runtime!.cron.start({ onElected: async () => {}, onDemoted: async () => {} });
    await runtime!.channels.claimOrStandby({
      channelId: "telegram",
      accountId: "default",
      onAcquire: async () => {},
      onLost: async () => {},
    });

    const prom = renderGatewayClusterPrometheusMetrics({
      OPENCLAW_CLUSTER_MODE: "redis",
      OPENCLAW_REPLICA_ID: "gw-rep-1",
    });
    expect(prom).toContain('openclaw_cluster_enabled{replica_id="gw-rep-1"} 1');
    expect(prom).toContain('openclaw_cluster_redis_healthy{replica_id="gw-rep-1"} 1');
    expect(prom).toContain('openclaw_cluster_cron_leader{replica_id="gw-rep-1"} 1');
    expect(prom).toContain('openclaw_cluster_owned_channels{replica_id="gw-rep-1"} 1');
  });

  it("resolves Streamable HTTP MCP bearerTokenFile and headersFile for external search/memory servers", () => {
    const bearerFile = makeSecretFile("mcp-bearer", "mcp-secret-bearer\n");
    const headersFile = makeSecretFile("mcp-headers", '{"X-Tenant":"lab"}\n');
    const result = resolveHttpMcpServerLaunchConfig(
      {
        url: "https://search.example.com/api/mcp",
        headersFile,
        bearerTokenFile: bearerFile,
        headers: { "X-Client": "openclaw" },
      },
      { transportType: "streamable-http" },
    );
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.config.headers).toEqual({
        "X-Tenant": "lab",
        "X-Client": "openclaw",
        Authorization: "Bearer mcp-secret-bearer",
      });
    }
  });
});
