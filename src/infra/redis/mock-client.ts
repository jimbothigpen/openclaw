import type { RedisClientLike, RedisPubSubMessageHandler } from "./client.js";

type StoredValue = {
  value: string;
  expiresAt?: number;
};

/**
 * Deterministic in-memory Redis mock implementing {@link RedisClientLike} for unit and
 * multi-replica integration tests without requiring a live Redis server.
 */
export class InMemoryRedisMock implements RedisClientLike {
  readonly keyPrefix: string;
  private readonly kv = new Map<string, StoredValue>();
  private readonly hashes = new Map<string, Map<string, string>>();
  private readonly sets = new Map<string, Set<string>>();
  private readonly streams = new Map<
    string,
    Array<{ id: string; fields: Record<string, string> }>
  >();
  private readonly subscribers = new Map<string, Set<RedisPubSubMessageHandler>>();
  private streamSeq = 0;
  public failCommands = false;

  constructor(keyPrefix = "openclaw:") {
    this.keyPrefix = keyPrefix;
  }

  get isHealthy(): boolean {
    return !this.failCommands;
  }

  prefixKey(key: string): string {
    return key.startsWith(this.keyPrefix) ? key : `${this.keyPrefix}${key}`;
  }

  prefixChannel(channel: string): string {
    return channel.startsWith(this.keyPrefix) ? channel : `${this.keyPrefix}${channel}`;
  }

  private assertAvailable(): void {
    if (this.failCommands) {
      throw new Error("Simulated Redis failure");
    }
  }

  private readValid(fullKey: string): StoredValue | undefined {
    const entry = this.kv.get(fullKey);
    if (!entry) {
      return undefined;
    }
    if (entry.expiresAt !== undefined && Date.now() >= entry.expiresAt) {
      this.kv.delete(fullKey);
      return undefined;
    }
    return entry;
  }

  async get(key: string): Promise<string | null> {
    this.assertAvailable();
    return this.readValid(this.prefixKey(key))?.value ?? null;
  }

  async set(key: string, value: string, ...args: (string | number)[]): Promise<string | null> {
    this.assertAvailable();
    const fullKey = this.prefixKey(key);
    let nx = false;
    let px: number | undefined;
    for (let i = 0; i < args.length; i += 1) {
      const token = String(args[i]).toUpperCase();
      if (token === "NX") {
        nx = true;
      } else if (token === "PX" && i + 1 < args.length) {
        px = Number(args[++i]);
      }
    }
    if (nx && this.readValid(fullKey) !== undefined) {
      return null;
    }
    this.kv.set(fullKey, {
      value,
      ...(px !== undefined ? { expiresAt: Date.now() + px } : {}),
    });
    return "OK";
  }

  async del(...keys: string[]): Promise<number> {
    this.assertAvailable();
    let count = 0;
    for (const key of keys) {
      const fullKey = this.prefixKey(key);
      if (this.kv.delete(fullKey)) count += 1;
      if (this.hashes.delete(fullKey)) count += 1;
      if (this.sets.delete(fullKey)) count += 1;
    }
    return count;
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    this.assertAvailable();
    const fullKey = this.prefixKey(key);
    let map = this.hashes.get(fullKey);
    if (!map) {
      map = new Map();
      this.hashes.set(fullKey, map);
    }
    const existed = map.has(field);
    map.set(field, value);
    return existed ? 0 : 1;
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    this.assertAvailable();
    const map = this.hashes.get(this.prefixKey(key));
    return map ? Object.fromEntries(map.entries()) : {};
  }

  async hdel(key: string, ...fields: string[]): Promise<number> {
    this.assertAvailable();
    const map = this.hashes.get(this.prefixKey(key));
    if (!map) return 0;
    let removed = 0;
    for (const f of fields) {
      if (map.delete(f)) removed += 1;
    }
    return removed;
  }

  async sadd(key: string, ...members: string[]): Promise<number> {
    this.assertAvailable();
    const fullKey = this.prefixKey(key);
    let set = this.sets.get(fullKey);
    if (!set) {
      set = new Set();
      this.sets.set(fullKey, set);
    }
    let added = 0;
    for (const m of members) {
      if (!set.has(m)) {
        set.add(m);
        added += 1;
      }
    }
    return added;
  }

  async srem(key: string, ...members: string[]): Promise<number> {
    this.assertAvailable();
    const set = this.sets.get(this.prefixKey(key));
    if (!set) return 0;
    let removed = 0;
    for (const m of members) {
      if (set.delete(m)) removed += 1;
    }
    return removed;
  }

  async smembers(key: string): Promise<string[]> {
    this.assertAvailable();
    return [...(this.sets.get(this.prefixKey(key)) ?? [])];
  }

  async pexpire(key: string, ms: number): Promise<number> {
    this.assertAvailable();
    const entry = this.readValid(this.prefixKey(key));
    if (!entry) return 0;
    entry.expiresAt = Date.now() + ms;
    return 1;
  }

  async pttl(key: string): Promise<number> {
    this.assertAvailable();
    const entry = this.readValid(this.prefixKey(key));
    if (!entry) return -2;
    if (entry.expiresAt === undefined) return -1;
    return Math.max(0, entry.expiresAt - Date.now());
  }

  async keys(pattern: string): Promise<string[]> {
    this.assertAvailable();
    const regex = new RegExp(
      `^${this.prefixKey(pattern)
        .replace(/[.+?^${}()|[\]\\]/gu, "\\$&")
        .replaceAll("*", ".*")}$`,
    );
    const out: string[] = [];
    for (const fullKey of this.kv.keys()) {
      if (this.readValid(fullKey) && regex.test(fullKey)) {
        out.push(
          fullKey.startsWith(this.keyPrefix) ? fullKey.slice(this.keyPrefix.length) : fullKey,
        );
      }
    }
    return out;
  }

  async eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown> {
    this.assertAvailable();
    const keys = args.slice(0, numKeys).map((k) => this.prefixKey(String(k)));
    const argv = args.slice(numKeys);

    // Lease renew
    if (script.includes('redis.call("PEXPIRE"') && script.includes('redis.call("GET"')) {
      const current = this.readValid(keys[0]!);
      if (current?.value === String(argv[0])) {
        current.expiresAt = Date.now() + Number(argv[1]);
        return 1;
      }
      return 0;
    }
    // Substring CAS delete (e.g. node presence ownership)
    if (script.includes("string.find(cur, ARGV[1]") && script.includes('redis.call("DEL"')) {
      const current = this.readValid(keys[0]!);
      if (current?.value.includes(String(argv[0]))) {
        this.kv.delete(keys[0]!);
        return 1;
      }
      return 0;
    }
    // Lease release
    if (script.includes('redis.call("DEL"') && script.includes('redis.call("GET"')) {
      const current = this.readValid(keys[0]!);
      if (current?.value === String(argv[0])) {
        this.kv.delete(keys[0]!);
        return 1;
      }
      return 0;
    }
    // Fixed window rate limit
    if (script.includes('local count = redis.call("INCR", KEYS[1])')) {
      const existing = this.readValid(keys[0]!);
      const next = (existing ? Number.parseInt(existing.value, 10) : 0) + 1;
      const windowMs = Number(argv[1]);
      const expiresAt = existing?.expiresAt ?? Date.now() + windowMs;
      this.kv.set(keys[0]!, { value: String(next), expiresAt });
      const ttl = Math.max(0, expiresAt - Date.now());
      return next > Number(argv[0]) ? [0, ttl] : [1, 0];
    }
    // Auth failure lockout
    if (script.includes("local attemptsKey = KEYS[1]")) {
      const existing = this.readValid(keys[0]!);
      const next = (existing ? Number.parseInt(existing.value, 10) : 0) + 1;
      const maxAttempts = Number(argv[0]);
      const windowMs = Number(argv[1]);
      const lockoutMs = Number(argv[2]);
      const expiresAt = existing?.expiresAt ?? Date.now() + windowMs;
      this.kv.set(keys[0]!, { value: String(next), expiresAt });
      if (next >= maxAttempts) {
        this.kv.set(keys[1]!, { value: "1", expiresAt: Date.now() + lockoutMs });
        return [next, lockoutMs];
      }
      return [next, 0];
    }
    throw new Error(`Unsupported Lua script in InMemoryRedisMock`);
  }

  async xadd(
    stream: string,
    maxLen: number,
    fields: Record<string, string>,
  ): Promise<string | null> {
    this.assertAvailable();
    const fullKey = this.prefixKey(stream);
    let list = this.streams.get(fullKey);
    if (!list) {
      list = [];
      this.streams.set(fullKey, list);
    }
    const id = `${Date.now()}-${++this.streamSeq}`;
    list.push({ id, fields: { ...fields } });
    if (list.length > maxLen) {
      list.splice(0, list.length - maxLen);
    }
    return id;
  }

  async xread(
    stream: string,
    lastId: string,
    options: { count?: number; blockMs?: number } = {},
  ): Promise<Array<{ id: string; fields: Record<string, string> }>> {
    this.assertAvailable();
    const list = this.streams.get(this.prefixKey(stream)) ?? [];
    const index = lastId === "0" || lastId === "0-0" ? -1 : list.findIndex((e) => e.id === lastId);
    const slice = list.slice(index + 1);
    return options.count !== undefined ? slice.slice(0, options.count) : slice;
  }

  async publishJson(channel: string, payload: unknown): Promise<boolean> {
    if (this.failCommands) {
      return false;
    }
    const fullChannel = this.prefixChannel(channel);
    const clone = JSON.parse(JSON.stringify(payload));
    for (const handler of this.subscribers.get(fullChannel) ?? []) {
      handler(clone, fullChannel);
    }
    return true;
  }

  subscribeJson(channel: string, handler: RedisPubSubMessageHandler): () => void {
    const fullChannel = this.prefixChannel(channel);
    let set = this.subscribers.get(fullChannel);
    if (!set) {
      set = new Set();
      this.subscribers.set(fullChannel, set);
    }
    set.add(handler);
    return () => {
      set?.delete(handler);
    };
  }

  async runFailOpen<T>(_opName: string, fn: () => Promise<T>, fallback: () => T): Promise<T> {
    if (this.failCommands) {
      return fallback();
    }
    try {
      return await fn();
    } catch {
      return fallback();
    }
  }

  async close(): Promise<void> {
    this.subscribers.clear();
  }
}
