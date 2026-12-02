import { describe, expect, it } from "vitest";
import {
  clearPluginStateWebAuth,
  pluginStateWebAuthExists,
  shouldUsePluginStateWhatsAppAuth,
  usePluginStateAuthState,
  type WhatsAppAuthKvStore,
} from "./plugin-state-auth.js";

function createMemoryKvStore(): WhatsAppAuthKvStore & { data: Map<string, string> } {
  const data = new Map<string, string>();
  return {
    data,
    async lookup(key) {
      return data.get(key);
    },
    async lookupMany(keys) {
      const result = new Map<string, string>();
      for (const key of keys) {
        const value = data.get(key);
        if (value !== undefined) {
          result.set(key, value);
        }
      }
      return result;
    },
    async register(key, value) {
      data.set(key, value);
    },
    async deleteKeys(keys) {
      let removed = 0;
      for (const key of keys) {
        if (data.delete(key)) {
          removed += 1;
        }
      }
      return removed;
    },
    async clear() {
      const count = data.size;
      data.clear();
      return count;
    },
  };
}

describe("whatsapp plugin-state auth adapter", () => {
  it("persists creds with backup and round-trips Buffer-containing Signal keys", async () => {
    const store = createMemoryKvStore();
    expect(await pluginStateWebAuthExists("/tmp/wa-test", { store })).toBe(false);

    const first = await usePluginStateAuthState("/tmp/wa-test", { store });
    first.state.creds.me = { id: "15551234567@s.whatsapp.net", name: "Example User" };
    await first.saveCreds();
    expect(await pluginStateWebAuthExists("/tmp/wa-test", { store })).toBe(true);

    // Second save promotes the previous creds to backup.
    first.state.creds.registered = true;
    await first.saveCreds();
    expect(store.data.has("creds:backup")).toBe(true);

    await first.state.keys.set({
      "pre-key": {
        "1": {
          private: Buffer.from([1, 2, 3, 4]),
          public: Buffer.from([5, 6, 7, 8]),
        },
      },
      "app-state-sync-key": {
        k1: { keyData: new Uint8Array([9, 10, 11]) },
      },
    });

    const reopened = await usePluginStateAuthState("/tmp/wa-test", { store });
    expect(reopened.state.creds.me?.id).toBe("15551234567@s.whatsapp.net");
    expect(reopened.state.creds.registered).toBe(true);

    const preKeys = await reopened.state.keys.get("pre-key", ["1", "missing"]);
    expect(Buffer.from(preKeys["1"]!.public).equals(Buffer.from([5, 6, 7, 8]))).toBe(true);
    expect(preKeys.missing).toBeUndefined();

    const syncKeys = await reopened.state.keys.get("app-state-sync-key", ["k1"]);
    expect(Buffer.from(syncKeys.k1!.keyData!).equals(Buffer.from([9, 10, 11]))).toBe(true);

    // Null deletes keys cleanly.
    await reopened.state.keys.set({ "pre-key": { "1": null } });
    const afterDelete = await reopened.state.keys.get("pre-key", ["1"]);
    expect(afterDelete["1"]).toBeUndefined();

    expect(await clearPluginStateWebAuth("/tmp/wa-test", { store })).toBe(true);
    expect(await pluginStateWebAuthExists("/tmp/wa-test", { store })).toBe(false);
  });

  it("respects explicit OPENCLAW_WHATSAPP_AUTH_STORE overrides and stateless mode", () => {
    expect(shouldUsePluginStateWhatsAppAuth({ OPENCLAW_WHATSAPP_AUTH_STORE: "file" })).toBe(false);
    expect(shouldUsePluginStateWhatsAppAuth({ OPENCLAW_WHATSAPP_AUTH_STORE: "postgres" })).toBe(
      true,
    );
    expect(shouldUsePluginStateWhatsAppAuth({ OPENCLAW_CONTAINER_STATELESS: "1" })).toBe(true);
  });
});
