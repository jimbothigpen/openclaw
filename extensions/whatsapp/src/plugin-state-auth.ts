import { createHash } from "node:crypto";
import path from "node:path";
import type { AuthenticationCreds, AuthenticationState, SignalDataTypeMap } from "baileys";
import {
  createPluginStateKeyedStoreV2,
  getDatabaseEngineInput,
  isStatelessContainerMode,
} from "openclaw/plugin-sdk/plugin-state-store-runtime";
import { resolveUserPath } from "openclaw/plugin-sdk/text-utility-runtime";
import { BufferJSON, initAuthCreds, proto } from "./session.runtime.js";

const WHATSAPP_AUTH_PLUGIN_ID = "whatsapp";
const WHATSAPP_AUTH_MAX_ENTRIES = 50_000;
const CREDS_KEY = "creds";
const CREDS_BACKUP_KEY = "creds:backup";

export type WhatsAppAuthKvStore = {
  lookup(key: string): Promise<string | undefined>;
  lookupMany(keys: string[]): Promise<Map<string, string>>;
  register(key: string, value: string): Promise<void>;
  deleteKeys(keys: string[]): Promise<number>;
  clear(): Promise<number>;
};

/**
 * Returns true when WhatsApp Baileys auth state should persist in PostgreSQL / plugin_state_entries
 * rather than local filesystem JSON files (zero-disk-state container mode).
 */
export function shouldUsePluginStateWhatsAppAuth(env: NodeJS.ProcessEnv = process.env): boolean {
  const override = env.OPENCLAW_WHATSAPP_AUTH_STORE?.trim().toLowerCase();
  if (override === "file") {
    return false;
  }
  if (override === "database" || override === "postgres" || override === "plugin-state") {
    return true;
  }
  return getDatabaseEngineInput("state") !== undefined || isStatelessContainerMode(env);
}

export function resolveWhatsAppAuthStoreNamespace(authDir: string): string {
  const resolved = path.resolve(resolveUserPath(authDir));
  const base = path.basename(resolved).replace(/[^a-zA-Z0-9_-]/gu, "_") || "default";
  const digest = createHash("sha256").update(resolved).digest("hex").slice(0, 12);
  return `auth-${base.slice(0, 32)}-${digest}`;
}

export function openWhatsAppAuthKvStore(
  authDir: string,
  env: NodeJS.ProcessEnv = process.env,
): WhatsAppAuthKvStore {
  const namespace = resolveWhatsAppAuthStoreNamespace(authDir);
  const store = createPluginStateKeyedStoreV2<string>(
    WHATSAPP_AUTH_PLUGIN_ID,
    {
      namespace,
      maxEntries: WHATSAPP_AUTH_MAX_ENTRIES,
      overflowPolicy: "reject-new",
      env,
    },
    { assertCurrent: () => {} },
  );
  return {
    async lookup(key: string) {
      const result = await store.lookup(key);
      return result.ok ? result.value : undefined;
    },
    async lookupMany(keys: string[]) {
      const result = await store.lookupMany(keys);
      return result.ok ? result.value : new Map<string, string>();
    },
    async register(key: string, value: string) {
      const result = await store.register(key, value);
      if (!result.ok) {
        throw new Error(`Failed to persist WhatsApp auth key "${key}": ${result.error.message}`);
      }
    },
    async deleteKeys(keys: string[]) {
      if (keys.length === 0) {
        return 0;
      }
      const result = await store.deleteKeys(keys);
      if (!result.ok) {
        throw new Error(`Failed to delete WhatsApp auth keys: ${result.error.message}`);
      }
      return result.value;
    },
    async clear() {
      const result = await store.clear();
      if (!result.ok) {
        throw new Error(`Failed to clear WhatsApp auth store: ${result.error.message}`);
      }
      return result.value;
    },
  };
}

function parseCredsRaw(raw: string | undefined): AuthenticationCreds | undefined {
  if (!raw?.trim()) {
    return undefined;
  }
  try {
    return JSON.parse(raw, BufferJSON.reviver) as AuthenticationCreds;
  } catch {
    return undefined;
  }
}

function signalKeyName(type: keyof SignalDataTypeMap, id: string): string {
  return `sig:${type}:${id}`;
}

/**
 * Baileys AuthenticationState backed by OpenClaw's plugin_state_entries store (PostgreSQL when
 * database.engine = "postgres"), eliminating local creds.json and signal key files on disk.
 */
export async function usePluginStateAuthState(
  authDir: string,
  options: { env?: NodeJS.ProcessEnv; store?: WhatsAppAuthKvStore } = {},
): Promise<{ state: AuthenticationState; saveCreds: () => Promise<void> }> {
  const kv = options.store ?? openWhatsAppAuthKvStore(authDir, options.env);
  const existing =
    parseCredsRaw(await kv.lookup(CREDS_KEY)) ?? parseCredsRaw(await kv.lookup(CREDS_BACKUP_KEY));
  const creds: AuthenticationCreds = existing ?? initAuthCreds();

  const saveCreds = async () => {
    const previous = await kv.lookup(CREDS_KEY);
    if (previous && parseCredsRaw(previous)) {
      await kv.register(CREDS_BACKUP_KEY, previous);
    }
    await kv.register(CREDS_KEY, JSON.stringify(creds, BufferJSON.replacer));
  };

  const state: AuthenticationState = {
    creds,
    keys: {
      async get<T extends keyof SignalDataTypeMap>(type: T, ids: string[]) {
        const result: { [id: string]: SignalDataTypeMap[T] } = {};
        if (ids.length === 0) {
          return result;
        }
        const lookupKeys = ids.map((id) => signalKeyName(type, id));
        const found = await kv.lookupMany(lookupKeys);
        for (let index = 0; index < ids.length; index += 1) {
          const id = ids[index]!;
          const raw = found.get(lookupKeys[index]!);
          if (!raw) {
            continue;
          }
          let parsed: unknown = JSON.parse(raw, BufferJSON.reviver);
          if (type === "app-state-sync-key" && parsed && typeof parsed === "object") {
            parsed = proto.Message.AppStateSyncKeyData.create(
              parsed as Parameters<typeof proto.Message.AppStateSyncKeyData.create>[0],
            );
          }
          result[id] = parsed as SignalDataTypeMap[T];
        }
        return result;
      },
      async set(data) {
        const deletions: string[] = [];
        for (const category of Object.keys(data) as Array<keyof SignalDataTypeMap>) {
          const entries = data[category];
          if (!entries) {
            continue;
          }
          for (const [id, value] of Object.entries(entries)) {
            const key = signalKeyName(category, id);
            if (value == null) {
              deletions.push(key);
            } else {
              await kv.register(key, JSON.stringify(value, BufferJSON.replacer));
            }
          }
        }
        if (deletions.length > 0) {
          await kv.deleteKeys(deletions);
        }
      },
    },
  };

  return { state, saveCreds };
}

export async function readPluginStateWebCredsRaw(
  authDir: string,
  options: { env?: NodeJS.ProcessEnv; store?: WhatsAppAuthKvStore } = {},
): Promise<string | null> {
  const kv = options.store ?? openWhatsAppAuthKvStore(authDir, options.env);
  const raw = (await kv.lookup(CREDS_KEY)) ?? (await kv.lookup(CREDS_BACKUP_KEY));
  return raw && parseCredsRaw(raw) ? raw : null;
}

export async function pluginStateWebAuthExists(
  authDir: string,
  options: { env?: NodeJS.ProcessEnv; store?: WhatsAppAuthKvStore } = {},
): Promise<boolean> {
  return (await readPluginStateWebCredsRaw(authDir, options)) !== null;
}

export async function clearPluginStateWebAuth(
  authDir: string,
  options: { env?: NodeJS.ProcessEnv; store?: WhatsAppAuthKvStore } = {},
): Promise<boolean> {
  const kv = options.store ?? openWhatsAppAuthKvStore(authDir, options.env);
  const removed = await kv.clear();
  return removed > 0;
}
