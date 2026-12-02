import { Redis, type RedisOptions } from "ioredis";
import { createSubsystemLogger } from "../../logging/subsystem.js";
import { resolveGlobalSingleton } from "../../shared/global-singleton.js";
import {
  buildIoRedisOptions,
  resolveRedisRuntimeConfig,
  type RedisRuntimeConfig,
} from "./config.js";

const log = createSubsystemLogger("infra/redis");

const CIRCUIT_FAILURE_THRESHOLD = 2;
const CIRCUIT_OPEN_MS = 10_000;

export type RedisPubSubMessageHandler = (payload: unknown, rawChannel: string) => void;

export interface RedisClientLike {
  readonly keyPrefix: string;
  readonly isHealthy: boolean;
  prefixKey(key: string): string;
  prefixChannel(channel: string): string;
  get(key: string): Promise<string | null>;
  set(key: string, value: string, ...args: (string | number)[]): Promise<string | null>;
  del(...keys: string[]): Promise<number>;
  hset(key: string, field: string, value: string): Promise<number>;
  hgetall(key: string): Promise<Record<string, string>>;
  hdel(key: string, ...fields: string[]): Promise<number>;
  sadd(key: string, ...members: string[]): Promise<number>;
  srem(key: string, ...members: string[]): Promise<number>;
  smembers(key: string): Promise<string[]>;
  pexpire(key: string, ms: number): Promise<number>;
  pttl(key: string): Promise<number>;
  keys(pattern: string): Promise<string[]>;
  eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
  xadd(stream: string, maxLen: number, fields: Record<string, string>): Promise<string | null>;
  xread(
    stream: string,
    lastId: string,
    options?: { count?: number; blockMs?: number },
  ): Promise<Array<{ id: string; fields: Record<string, string> }>>;
  publishJson(channel: string, payload: unknown): Promise<boolean>;
  subscribeJson(channel: string, handler: RedisPubSubMessageHandler): () => void;
  runFailOpen<T>(opName: string, fn: () => Promise<T>, fallback: () => T): Promise<T>;
  close(): Promise<void>;
}

function createIoRedisConnection(
  config: RedisRuntimeConfig,
  overrides?: Partial<RedisOptions>,
): Redis {
  const options = {
    ...buildIoRedisOptions(config),
    ...overrides,
  } as RedisOptions;
  if (config.mode === "standalone" && config.url) {
    return new Redis(config.url, options);
  }
  return new Redis(options);
}

export class RedisClientManager implements RedisClientLike {
  readonly keyPrefix: string;
  private readonly config: RedisRuntimeConfig;
  private readonly cmd: Redis;
  private sub?: Redis;
  private readonly listeners = new Map<string, Set<RedisPubSubMessageHandler>>();
  private consecutiveFailures = 0;
  private circuitOpenUntil = 0;
  private closed = false;

  constructor(config: RedisRuntimeConfig) {
    this.config = config;
    this.keyPrefix = config.keyPrefix;
    this.cmd = createIoRedisConnection(config);
    this.cmd.on("error", (err) => {
      this.recordFailure("command", err);
    });
    this.cmd.on("ready", () => {
      this.consecutiveFailures = 0;
      this.circuitOpenUntil = 0;
    });
  }

  get isHealthy(): boolean {
    if (this.closed) {
      return false;
    }
    if (Date.now() < this.circuitOpenUntil) {
      return false;
    }
    return (
      this.cmd.status === "ready" ||
      this.cmd.status === "connect" ||
      this.cmd.status === "connecting"
    );
  }

  prefixKey(key: string): string {
    return key.startsWith(this.keyPrefix) ? key : `${this.keyPrefix}${key}`;
  }

  prefixChannel(channel: string): string {
    return channel.startsWith(this.keyPrefix) ? channel : `${this.keyPrefix}${channel}`;
  }

  private recordFailure(opName: string, error: unknown): void {
    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= CIRCUIT_FAILURE_THRESHOLD) {
      this.circuitOpenUntil = Date.now() + CIRCUIT_OPEN_MS;
    }
    log.warn("Redis operation failed", {
      op: opName,
      failures: this.consecutiveFailures,
      error: error instanceof Error ? error.message : String(error),
    });
  }

  private recordSuccess(): void {
    this.consecutiveFailures = 0;
    this.circuitOpenUntil = 0;
  }

  private assertCircuitClosed(): void {
    if (this.closed) {
      throw new Error("Redis client is closed");
    }
    if (Date.now() < this.circuitOpenUntil) {
      throw new Error("Redis circuit breaker is open");
    }
  }

  async runFailOpen<T>(opName: string, fn: () => Promise<T>, fallback: () => T): Promise<T> {
    if (this.closed || Date.now() < this.circuitOpenUntil) {
      return fallback();
    }
    try {
      const result = await fn();
      this.recordSuccess();
      return result;
    } catch (error) {
      this.recordFailure(opName, error);
      return fallback();
    }
  }

  async get(key: string): Promise<string | null> {
    this.assertCircuitClosed();
    return this.cmd.get(this.prefixKey(key));
  }

  async set(key: string, value: string, ...args: (string | number)[]): Promise<string | null> {
    this.assertCircuitClosed();
    const res = await (this.cmd.call("SET", this.prefixKey(key), value, ...args) as Promise<
      string | null
    >);
    return res;
  }

  async del(...keys: string[]): Promise<number> {
    if (keys.length === 0) {
      return 0;
    }
    this.assertCircuitClosed();
    return this.cmd.del(...keys.map((k) => this.prefixKey(k)));
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    this.assertCircuitClosed();
    return this.cmd.hset(this.prefixKey(key), field, value);
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    this.assertCircuitClosed();
    return this.cmd.hgetall(this.prefixKey(key));
  }

  async hdel(key: string, ...fields: string[]): Promise<number> {
    if (fields.length === 0) {
      return 0;
    }
    this.assertCircuitClosed();
    return this.cmd.hdel(this.prefixKey(key), ...fields);
  }

  async sadd(key: string, ...members: string[]): Promise<number> {
    if (members.length === 0) {
      return 0;
    }
    this.assertCircuitClosed();
    return this.cmd.sadd(this.prefixKey(key), ...members);
  }

  async srem(key: string, ...members: string[]): Promise<number> {
    if (members.length === 0) {
      return 0;
    }
    this.assertCircuitClosed();
    return this.cmd.srem(this.prefixKey(key), ...members);
  }

  async smembers(key: string): Promise<string[]> {
    this.assertCircuitClosed();
    return this.cmd.smembers(this.prefixKey(key));
  }

  async pexpire(key: string, ms: number): Promise<number> {
    this.assertCircuitClosed();
    return this.cmd.pexpire(this.prefixKey(key), ms);
  }

  async pttl(key: string): Promise<number> {
    this.assertCircuitClosed();
    return this.cmd.pttl(this.prefixKey(key));
  }

  async keys(pattern: string): Promise<string[]> {
    this.assertCircuitClosed();
    const matched = await this.cmd.keys(this.prefixKey(pattern));
    return matched.map((key) =>
      key.startsWith(this.keyPrefix) ? key.slice(this.keyPrefix.length) : key,
    );
  }

  async eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown> {
    this.assertCircuitClosed();
    const prefixedArgs = args.map((arg, index) =>
      index < numKeys ? this.prefixKey(String(arg)) : arg,
    );
    return this.cmd.eval(script, numKeys, ...prefixedArgs);
  }

  async xadd(
    stream: string,
    maxLen: number,
    fields: Record<string, string>,
  ): Promise<string | null> {
    this.assertCircuitClosed();
    const flat: string[] = [];
    for (const [k, v] of Object.entries(fields)) {
      flat.push(k, v);
    }
    return (await this.cmd.call(
      "XADD",
      this.prefixKey(stream),
      "MAXLEN",
      "~",
      String(maxLen),
      "*",
      ...flat,
    )) as string | null;
  }

  async xread(
    stream: string,
    lastId: string,
    options: { count?: number; blockMs?: number } = {},
  ): Promise<Array<{ id: string; fields: Record<string, string> }>> {
    this.assertCircuitClosed();
    const args: string[] = [];
    if (options.count !== undefined) {
      args.push("COUNT", String(options.count));
    }
    if (options.blockMs !== undefined) {
      args.push("BLOCK", String(options.blockMs));
    }
    args.push("STREAMS", this.prefixKey(stream), lastId);
    const raw = (await this.cmd.call("XREAD", ...args)) as Array<
      [string, Array<[string, string[]]>]
    > | null;
    if (!raw || raw.length === 0) {
      return [];
    }
    const entries = raw[0]?.[1] ?? [];
    return entries.map(([id, flat]) => {
      const fields: Record<string, string> = {};
      for (let i = 0; i + 1 < flat.length; i += 2) {
        fields[flat[i]!] = flat[i + 1]!;
      }
      return { id, fields };
    });
  }

  async publishJson(channel: string, payload: unknown): Promise<boolean> {
    return this.runFailOpen(
      "publish",
      async () => {
        await this.cmd.publish(this.prefixChannel(channel), JSON.stringify(payload));
        return true;
      },
      () => false,
    );
  }

  private ensureSubscriber(): Redis {
    if (this.sub) {
      return this.sub;
    }
    const sub = createIoRedisConnection(this.config, {
      commandTimeout: undefined,
      maxRetriesPerRequest: null,
    });
    sub.on("error", (err) => {
      log.warn("Redis subscriber error", {
        error: err instanceof Error ? err.message : String(err),
      });
    });
    sub.on("message", (channel: string, message: string) => {
      const handlers = this.listeners.get(channel);
      if (!handlers || handlers.size === 0) {
        return;
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(message);
      } catch {
        return;
      }
      for (const handler of handlers) {
        try {
          handler(parsed, channel);
        } catch (err) {
          log.warn("Redis subscriber handler threw", {
            channel,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }
    });
    this.sub = sub;
    return sub;
  }

  subscribeJson(channel: string, handler: RedisPubSubMessageHandler): () => void {
    const fullChannel = this.prefixChannel(channel);
    let handlers = this.listeners.get(fullChannel);
    const isFirst = !handlers;
    if (!handlers) {
      handlers = new Set();
      this.listeners.set(fullChannel, handlers);
    }
    handlers.add(handler);
    if (isFirst && !this.closed) {
      const sub = this.ensureSubscriber();
      void sub.subscribe(fullChannel).catch((err) => {
        log.warn("Redis subscribe failed", {
          channel: fullChannel,
          error: err instanceof Error ? err.message : String(err),
        });
      });
    }
    return () => {
      const current = this.listeners.get(fullChannel);
      if (!current) {
        return;
      }
      current.delete(handler);
      if (current.size === 0) {
        this.listeners.delete(fullChannel);
        if (this.sub && !this.closed) {
          void this.sub.unsubscribe(fullChannel).catch(() => {});
        }
      }
    };
  }

  async close(): Promise<void> {
    this.closed = true;
    this.listeners.clear();
    const closers: Promise<unknown>[] = [this.cmd.quit().catch(() => this.cmd.disconnect())];
    if (this.sub) {
      const sub = this.sub;
      this.sub = undefined;
      closers.push(sub.quit().catch(() => sub.disconnect()));
    }
    await Promise.allSettled(closers);
  }
}

type SharedRedisState = {
  client?: RedisClientLike;
  testOverride?: RedisClientLike | null;
  signature?: string;
};

const sharedState = resolveGlobalSingleton(
  Symbol.for("openclaw.sharedRedisClient"),
  (): SharedRedisState => ({}),
);

export function getSharedRedisClient(
  env: NodeJS.ProcessEnv = process.env,
): RedisClientLike | undefined {
  if (sharedState.testOverride !== undefined) {
    return sharedState.testOverride ?? undefined;
  }
  const config = resolveRedisRuntimeConfig(env);
  if (!config) {
    return undefined;
  }
  const signature = JSON.stringify({
    mode: config.mode,
    url: config.url,
    sentinels: config.sentinels,
    masterName: config.masterName,
    db: config.db,
    keyPrefix: config.keyPrefix,
    tls: config.tls,
  });
  if (sharedState.client && sharedState.signature === signature) {
    return sharedState.client;
  }
  sharedState.client = new RedisClientManager(config);
  sharedState.signature = signature;
  return sharedState.client;
}

export function setSharedRedisClientForTest(client: RedisClientLike | null | undefined): void {
  sharedState.testOverride = client;
}

export async function closeSharedRedisClient(): Promise<void> {
  const active = sharedState.client;
  sharedState.client = undefined;
  sharedState.signature = undefined;
  if (active) {
    await active.close();
  }
}
