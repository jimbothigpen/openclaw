import { describe, expect, it, vi } from "vitest";
import { InMemoryRedisMock } from "../../infra/redis/mock-client.js";
import {
  createGatewayClusterRuntime,
  wrapBroadcasterWithClusterBus,
  type GatewayBroadcaster,
} from "./index.js";

function createFakeBroadcaster(): {
  broadcaster: GatewayBroadcaster;
  received: Array<{ kind: string; event: string; payload: unknown }>;
} {
  const received: Array<{ kind: string; event: string; payload: unknown }> = [];
  const broadcaster = {
    broadcast(event: string, payload: unknown) {
      received.push({ kind: "event", event, payload });
    },
    broadcastPluginEvent(event: string, payload: unknown) {
      received.push({ kind: "plugin", event, payload });
    },
    broadcastToConnIds() {},
    getBufferedAmount: () => 0,
  } as unknown as GatewayBroadcaster;
  return { broadcaster, received };
}

describe("Phase 4 Active-Active Multi-Replica Gateway Cluster (Tier 2 Redis)", () => {
  it("registers replicas, exchanges RPCs, and mirrors events across replicas without echo loops", async () => {
    const redis = new InMemoryRedisMock();
    const replicaA = createGatewayClusterRuntime({
      redis,
      replicaId: "replica-a",
      ttlMs: 5_000,
      renewMs: 1_000,
      watchIntervalMs: 500,
    });
    const replicaB = createGatewayClusterRuntime({
      redis,
      replicaId: "replica-b",
      ttlMs: 5_000,
      renewMs: 1_000,
      watchIntervalMs: 500,
    });

    try {
      await replicaA.registry.publishHeartbeat();
      await replicaB.registry.publishHeartbeat();
      const active = await replicaA.registry.listActiveReplicas();
      expect(active.map((r) => r.replicaId).toSorted()).toEqual(["replica-a", "replica-b"]);

      // Cross-replica RPC
      replicaB.registry.registerRpcHandler("ping", (params) => ({ pong: params }));
      const rpcRes = await replicaA.registry.callReplicaRpc("replica-b", "ping", { n: 42 });
      expect(rpcRes).toEqual({ pong: { n: 42 } });

      // Cross-replica event bus without echo loops
      const fakeA = createFakeBroadcaster();
      const fakeB = createFakeBroadcaster();
      const busA = wrapBroadcasterWithClusterBus(fakeA.broadcaster, {
        redis,
        replicaId: replicaA.replicaId,
      });
      const busB = wrapBroadcasterWithClusterBus(fakeB.broadcaster, {
        redis,
        replicaId: replicaB.replicaId,
      });

      busA.broadcaster.broadcast("session.updated", { sessionKey: "s1" }, { dropIfSlow: true });
      busB.broadcaster.broadcastPluginEvent("custom.ping", { ok: true }, "operator.read");

      expect(fakeA.received).toEqual([
        { kind: "event", event: "session.updated", payload: { sessionKey: "s1" } },
        { kind: "plugin", event: "custom.ping", payload: { ok: true } },
      ]);
      expect(fakeB.received).toEqual([
        { kind: "event", event: "session.updated", payload: { sessionKey: "s1" } },
        { kind: "plugin", event: "custom.ping", payload: { ok: true } },
      ]);

      busA.stop();
      busB.stop();
    } finally {
      await replicaA.stop();
      await replicaB.stop();
    }
  });

  it("coordinates cross-replica approvals, chat.abort routing, and agent.wait wakeup", async () => {
    const redis = new InMemoryRedisMock();
    const replicaA = createGatewayClusterRuntime({ redis, replicaId: "replica-a" });
    const replicaB = createGatewayClusterRuntime({ redis, replicaId: "replica-b" });

    try {
      const receivedApprovals: Array<{ recordId: string; decision: string }> = [];
      replicaA.approvals.onRemoteResolved((msg) => {
        receivedApprovals.push({ recordId: msg.recordId, decision: msg.decision });
      });

      await replicaB.approvals.publishResolved({
        approvalKind: "exec",
        recordId: "appr-1",
        decision: "allow-once",
        resolvedBy: "operator@example.com",
      });
      expect(receivedApprovals).toEqual([{ recordId: "appr-1", decision: "allow-once" }]);

      // Cross-replica chat.abort + agent.wait
      let abortedOnA = false;
      await replicaA.runs.registerActiveRun({
        runId: "run-99",
        sessionKey: "main",
        onAbort: () => {
          abortedOnA = true;
          return true;
        },
      });
      const waitPromise = replicaB.runs.waitForRunCompletion("run-99", 5_000);
      const aborted = await replicaB.runs.abortRun("run-99");
      expect(aborted).toBe(true);
      expect(abortedOnA).toBe(true);

      await replicaA.runs.completeRun({
        runId: "run-99",
        sessionKey: "main",
        status: "aborted",
      });
      const done = await waitPromise;
      expect(done?.runId).toBe("run-99");
      expect(done?.status).toBe("aborted");
    } finally {
      await replicaA.stop();
      await replicaB.stop();
    }
  });

  it("relays cross-replica Node WS invoke with live progress chunks over Redis Streams", async () => {
    const redis = new InMemoryRedisMock();
    const replicaA = createGatewayClusterRuntime({ redis, replicaId: "replica-a" });
    const replicaB = createGatewayClusterRuntime({ redis, replicaId: "replica-b" });

    try {
      const relayA = replicaA.attachNodeRelay(async (params) => {
        params.onProgress?.({ chunk: "line-1" });
        params.onProgress?.({ chunk: "line-2" });
        return { ok: true, payload: { ran: params.command, args: params.params } };
      });
      const relayB = replicaB.attachNodeRelay(async () => ({
        ok: false,
        error: { code: "NOT_CONNECTED", message: "not local" },
      }));

      await relayA.registerLocalNode({
        nodeId: "node-host-01",
        displayName: "Worker Host 01",
        platform: "linux",
        version: "1.0.0",
        caps: ["exec"],
        commands: ["system.run"],
        connectedAtMs: Date.now(),
      });

      expect(relayB.getRemoteNode("node-host-01")?.replicaId).toBe("replica-a");

      const progressChunks: unknown[] = [];
      const invokeRes = await relayB.invokeRemoteNode({
        nodeId: "node-host-01",
        command: "system.run",
        params: { cmd: "uname -a" },
        timeoutMs: 5_000,
        onProgress: (chunk) => progressChunks.push(chunk),
      });

      expect(invokeRes).toEqual({
        ok: true,
        payload: { ran: "system.run", args: { cmd: "uname -a" } },
      });
      expect(progressChunks).toEqual([{ chunk: "line-1" }, { chunk: "line-2" }]);

      await relayA.unregisterLocalNode("node-host-01");
      expect(relayB.getRemoteNode("node-host-01")).toBeUndefined();
    } finally {
      await replicaA.stop();
      await replicaB.stop();
    }
  });

  it("enforces single-active channel leases with automatic standby takeover, outbound relay, and cron leader failover", async () => {
    const redis = new InMemoryRedisMock();
    const replicaA = createGatewayClusterRuntime({
      redis,
      replicaId: "replica-a",
      ttlMs: 4_000,
      renewMs: 1_000,
      watchIntervalMs: 500,
    });
    const replicaB = createGatewayClusterRuntime({
      redis,
      replicaId: "replica-b",
      ttlMs: 4_000,
      renewMs: 1_000,
      watchIntervalMs: 500,
    });

    try {
      const startsA = vi.fn(async () => {});
      const stopsA = vi.fn(async () => {});
      const startsB = vi.fn(async () => {});
      const stopsB = vi.fn(async () => {});

      const claimedA = await replicaA.channels.claimOrStandby({
        channelId: "telegram",
        accountId: "bot-main",
        onAcquire: startsA,
        onLost: stopsA,
      });
      const claimedB = await replicaB.channels.claimOrStandby({
        channelId: "telegram",
        accountId: "bot-main",
        onAcquire: startsB,
        onLost: stopsB,
      });
      expect(claimedA).toBe(true);
      expect(claimedB).toBe(false);
      expect(startsA).toHaveBeenCalledTimes(1);
      expect(startsB).toHaveBeenCalledTimes(0);

      // Outbound send from non-owning Replica B relays to owning Replica A
      replicaA.channels.setLocalOutboundHandler(async (req) => ({
        sentBy: "replica-a",
        channelId: req.channelId,
        request: req.request,
      }));
      const outboundRes = await replicaB.channels.relayOutbound({
        channelId: "telegram",
        accountId: "bot-main",
        request: { text: "hello swarm" },
      });
      expect(outboundRes).toEqual({
        sentBy: "replica-a",
        channelId: "telegram",
        request: { text: "hello swarm" },
      });

      // Replica A releases channel -> Replica B automatically promotes on release event!
      await replicaA.channels.releaseChannel("telegram", "bot-main");
      await new Promise((r) => setTimeout(r, 50));
      expect(replicaB.channels.isLocalOwner("telegram", "bot-main")).toBe(true);
      expect(startsB).toHaveBeenCalledTimes(1);

      // Cron leader election & failover promotion
      const cronStartA = vi.fn(async () => {});
      const cronStopA = vi.fn(async () => {});
      const cronStartB = vi.fn(async () => {});
      const cronStopB = vi.fn(async () => {});

      const leaderA = await replicaA.cron.start({ onElected: cronStartA, onDemoted: cronStopA });
      const leaderB = await replicaB.cron.start({ onElected: cronStartB, onDemoted: cronStopB });
      expect(leaderA).toBe(true);
      expect(leaderB).toBe(false);
      expect(cronStartA).toHaveBeenCalledTimes(1);
      expect(cronStartB).toHaveBeenCalledTimes(0);

      await replicaA.cron.stop();
      await new Promise((r) => setTimeout(r, 50));
      expect(replicaB.cron.isLeader).toBe(true);
      expect(cronStartB).toHaveBeenCalledTimes(1);
      expect(cronStopA).toHaveBeenCalledTimes(1);
    } finally {
      await replicaA.stop();
      await replicaB.stop();
    }
  });
});
