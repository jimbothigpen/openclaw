import { afterEach, describe, expect, it } from "vitest";
import {
  getCronJobsStoreRevision,
  publishCronJobsStoreMutation,
  startRedisCronStoreInvalidationBridge,
  subscribeCronJobsStoreMutations,
} from "../../cron/store.js";
import { consumeControlPlaneWriteBudgetAsync } from "../../gateway/control-plane-rate-limit.js";
import { createGatewayRedisCustody } from "../gateway-redis-custody.js";
import { setSharedRedisClientForTest } from "./client.js";
import { buildIoRedisOptions, parseRedisSentinels, resolveRedisRuntimeConfig } from "./config.js";
import { acquireRedisLease, readRedisLeaseOwner } from "./lease.js";
import { InMemoryRedisMock } from "./mock-client.js";
import {
  checkRedisAuthLockout,
  claimRedisDedupeKey,
  recordRedisAuthFailure,
  releaseRedisDedupeKey,
  resetRedisAuthLockout,
} from "./rate-limit.js";

afterEach(() => {
  setSharedRedisClientForTest(undefined);
});

describe("Phase 2 Redis Sentinel Tier 1", () => {
  it("parses Sentinel endpoints and builds Sentinel ioredis options", () => {
    expect(parseRedisSentinels("r0.example.com:26379,r1.example.com:26379,r2.example.com")).toEqual(
      [
        { host: "r0.example.com", port: 26379 },
        { host: "r1.example.com", port: 26379 },
        { host: "r2.example.com", port: 26379 },
      ],
    );

    const cfg = resolveRedisRuntimeConfig({
      OPENCLAW_REDIS_SENTINELS: "r0.example.com:26379,r1.example.com:26379",
      OPENCLAW_REDIS_SENTINEL_MASTER: "mymaster",
      OPENCLAW_REDIS_SENTINEL_USERNAME: "sentinel-reader",
      OPENCLAW_REDIS_SENTINEL_PASSWORD: "s-pass",
      OPENCLAW_REDIS_USERNAME: "openclaw",
      OPENCLAW_REDIS_PASSWORD: "d-pass",
      OPENCLAW_REDIS_KEY_PREFIX: "openclaw",
    });
    expect(cfg?.mode).toBe("sentinel");
    expect(cfg?.keyPrefix).toBe("openclaw:");

    const opts = buildIoRedisOptions(cfg!);
    expect(opts.name).toBe("mymaster");
    expect(opts.sentinelUsername).toBe("sentinel-reader");
    expect(opts.username).toBe("openclaw");
    expect(opts.tls).toBeUndefined();
  });

  it("enforces atomic Redis leases, contention detection, and clean release", async () => {
    const mock = new InMemoryRedisMock();
    const first = await acquireRedisLease({
      client: mock,
      key: "lease:test",
      ownerId: "replica-a",
      ttlMs: 5_000,
    });
    expect(first).toBeDefined();
    expect(await readRedisLeaseOwner(mock, "lease:test")).toBe("replica-a");

    const second = await acquireRedisLease({
      client: mock,
      key: "lease:test",
      ownerId: "replica-b",
      ttlMs: 5_000,
    });
    expect(second).toBeUndefined();

    expect(await first!.release()).toBe(true);
    expect(await readRedisLeaseOwner(mock, "lease:test")).toBeUndefined();

    const third = await acquireRedisLease({
      client: mock,
      key: "lease:test",
      ownerId: "replica-b",
      ttlMs: 5_000,
    });
    expect(third?.ownerId).toBe("replica-b");
    await third?.release();
  });

  it("handles Gateway Redis custody acquisition, contention, and active-active bypass", async () => {
    const mock = new InMemoryRedisMock();
    const custodyA = createGatewayRedisCustody({
      scopeId: "test-scope",
      ownerId: "gw-a",
      client: mock,
      env: {},
    });
    const custodyB = createGatewayRedisCustody({
      scopeId: "test-scope",
      ownerId: "gw-b",
      client: mock,
      env: {},
    });

    expect(custodyA.signal()).toBeDefined();
    await custodyA.acquire();

    expect(custodyB.signal()).toBeDefined();
    let contendedTarget = "";
    await expect(
      custodyB.acquire((target) => {
        contendedTarget = target;
      }),
    ).rejects.toThrow(/currently held/);
    expect(contendedTarget).toContain("gw-a");

    await custodyA.release();
    await custodyB.acquire();
    await custodyB.release();

    // Active-active cluster mode skips the singleton gateway lease.
    const clusterCustody = createGatewayRedisCustody({
      scopeId: "test-scope",
      client: mock,
      env: { OPENCLAW_CLUSTER_MODE: "redis" },
    });
    expect(clusterCustody.signal()).toBeUndefined();
  });

  it("backs rate limiters and dedupe with Redis and fails open when Redis is down", async () => {
    const mock = new InMemoryRedisMock();
    setSharedRedisClientForTest(mock);

    // Control-plane write budget
    const ok = await consumeControlPlaneWriteBudgetAsync({ client: null, method: "config.set" });
    expect(ok.allowed).toBe(true);

    // Auth lockout across replicas
    expect(
      await recordRedisAuthFailure({
        key: "ip-1",
        maxAttempts: 2,
        windowMs: 60_000,
        lockoutMs: 30_000,
      }),
    ).toBe(true);
    expect((await checkRedisAuthLockout({ key: "ip-1", maxAttempts: 2 }))?.allowed).toBe(true);
    expect(
      await recordRedisAuthFailure({
        key: "ip-1",
        maxAttempts: 2,
        windowMs: 60_000,
        lockoutMs: 30_000,
      }),
    ).toBe(true);
    expect((await checkRedisAuthLockout({ key: "ip-1", maxAttempts: 2 }))?.allowed).toBe(false);
    await resetRedisAuthLockout({ key: "ip-1" });
    expect((await checkRedisAuthLockout({ key: "ip-1", maxAttempts: 2 }))?.allowed).toBe(true);

    // Inbound dedupe
    expect(await claimRedisDedupeKey({ key: "msg-1", ttlMs: 60_000 })).toBe("claimed");
    expect(await claimRedisDedupeKey({ key: "msg-1", ttlMs: 60_000 })).toBe("duplicate");
    await releaseRedisDedupeKey({ key: "msg-1" });
    expect(await claimRedisDedupeKey({ key: "msg-1", ttlMs: 60_000 })).toBe("claimed");

    // Fail-open when Redis errors
    mock.failCommands = true;
    expect(await checkRedisAuthLockout({ key: "ip-1", maxAttempts: 2 })).toBeUndefined();
    expect(await claimRedisDedupeKey({ key: "msg-2", ttlMs: 60_000 })).toBeUndefined();
    const fallbackBudget = await consumeControlPlaneWriteBudgetAsync({
      client: null,
      method: "config.patch",
    });
    expect(fallbackBudget.allowed).toBe(true);
  });

  it("propagates cron store invalidations over Redis Pub/Sub without echo loops", async () => {
    const mock = new InMemoryRedisMock();
    setSharedRedisClientForTest(mock);

    const stopBridge = startRedisCronStoreInvalidationBridge();
    let notifications = 0;
    const unsub = subscribeCronJobsStoreMutations("/virtual/cron-store", () => {
      notifications += 1;
    });
    try {
      const before = getCronJobsStoreRevision("/virtual/cron-store");
      // Simulate remote replica publishing a mutation event
      await mock.publishJson("cron:invalidation", {
        origin: "remote-replica",
        storeKey: "/virtual/cron-store",
        kind: "mutation",
      });
      expect(getCronJobsStoreRevision("/virtual/cron-store")).toBeGreaterThan(before);
      expect(notifications).toBe(1);

      // Local publish should fire once locally (no duplicate echo from Redis).
      publishCronJobsStoreMutation("/virtual/cron-store");
      expect(notifications).toBe(2);
    } finally {
      unsub();
      stopBridge();
    }
  });
});
