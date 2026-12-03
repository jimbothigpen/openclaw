import { describe, expect, it, vi } from "vitest";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import type { LiveModelCatalogFetchGuard } from "../plugin-sdk/provider-catalog-live-runtime.js";
import { clearLiveCatalogCacheForTests } from "../plugin-sdk/provider-catalog-shared.js";
import type { ProviderCatalogOutcome } from "../plugins/provider-catalog.types.js";
import { resolveCustomOpenAICompatibleProviders } from "./model-catalog-custom-discovery.js";
import type { ProviderConfig } from "./models-config.providers.secrets.js";

function makeJsonFetchGuard(
  body: unknown,
  status = 200,
): {
  fetchGuard: LiveModelCatalogFetchGuard;
  calls: Parameters<LiveModelCatalogFetchGuard>[0][];
} {
  const calls: Parameters<LiveModelCatalogFetchGuard>[0][] = [];
  const fetchGuard: LiveModelCatalogFetchGuard = async (req) => {
    calls.push(req);
    return {
      response: new Response(JSON.stringify(body), {
        status,
        headers: { "content-type": "application/json" },
      }),
      finalUrl: req.url,
      release: async () => {},
    };
  };
  return { fetchGuard, calls };
}

describe("resolveCustomOpenAICompatibleProviders", () => {
  it("discovers /v1/models for custom openai-completions providers with allowPrivateNetwork and auth", async () => {
    clearLiveCatalogCacheForTests();
    const provider: ProviderConfig = {
      baseUrl: "https://gateway.example.test/v1",
      api: "openai-completions",
      apiKey: "test-gateway-key",
      request: { allowPrivateNetwork: true },
      models: [],
    };
    const cfg: OpenClawConfig = {
      models: { providers: { "my-gateway": provider } },
    };
    const outcomes: ProviderCatalogOutcome[] = [];
    const { fetchGuard, calls } = makeJsonFetchGuard({
      object: "list",
      data: [
        { id: "model-alpha", object: "model" },
        { id: "model-beta", object: "model" },
      ],
    });

    const discovered = await resolveCustomOpenAICompatibleProviders({
      explicitProviders: { "my-gateway": provider },
      implicitProviders: {},
      discoveredProviderPluginIds: new Map(),
      discoveryAuthConfig: cfg,
      sourceConfigForSecrets: cfg,
      env: {},
      onProviderCatalogOutcome: (outcome) => outcomes.push(outcome),
      fetchGuard,
    });

    expect(calls).toHaveLength(1);
    expect(calls[0]?.url).toBe("https://gateway.example.test/v1/models");
    expect(calls[0]?.policy?.allowPrivateNetwork).toBe(true);
    const headers = new Headers(calls[0]?.init?.headers);
    expect(headers.get("authorization")).toBe("Bearer test-gateway-key");
    expect(discovered["my-gateway"]?.models.map((m) => m.id)).toEqual([
      "model-alpha",
      "model-beta",
    ]);
    // Must never echo concrete secret strings onto the returned implicit config.
    expect(discovered["my-gateway"]?.apiKey).toBeUndefined();
    expect(outcomes).toEqual([
      {
        provider: "my-gateway",
        status: "ready",
        modelIdCatalog: {
          baseUrl: "https://gateway.example.test/v1",
          modelIds: ["model-alpha", "model-beta"],
        },
      },
    ]);
  });

  it("fails open when /v1/models returns an HTTP error", async () => {
    clearLiveCatalogCacheForTests();
    const provider: ProviderConfig = {
      baseUrl: "https://broken.example.test/v1",
      api: "openai-completions",
      models: [],
    };
    const cfg: OpenClawConfig = {
      models: { providers: { broken: provider } },
    };
    const { fetchGuard } = makeJsonFetchGuard({ error: "boom" }, 502);

    const discovered = await resolveCustomOpenAICompatibleProviders({
      explicitProviders: { broken: provider },
      implicitProviders: {},
      discoveredProviderPluginIds: new Map(),
      discoveryAuthConfig: cfg,
      sourceConfigForSecrets: cfg,
      env: {},
      fetchGuard,
    });

    expect(discovered).toEqual({});
  });

  it("skips plugin-owned providers, non-openai APIs, and out-of-scope providers", async () => {
    clearLiveCatalogCacheForTests();
    const explicitProviders: Record<string, ProviderConfig> = {
      litellm: {
        baseUrl: "https://litellm.example.test/v1",
        api: "openai-completions",
        models: [],
      },
      customAnthropic: {
        baseUrl: "https://anthropic.example.test/v1",
        api: "anthropic-messages",
        models: [],
      },
      outOfScope: {
        baseUrl: "https://other.example.test/v1",
        api: "openai-completions",
        models: [],
      },
    };
    const cfg: OpenClawConfig = { models: { providers: explicitProviders } };
    const fetchGuard = vi.fn<LiveModelCatalogFetchGuard>();

    const discovered = await resolveCustomOpenAICompatibleProviders({
      explicitProviders,
      implicitProviders: {},
      discoveredProviderPluginIds: new Map([["litellm", "litellm"]]),
      discoveryAuthConfig: cfg,
      sourceConfigForSecrets: cfg,
      env: {},
      providerDiscoveryProviderIds: ["litellm", "customAnthropic"],
      fetchGuard,
    });

    expect(discovered).toEqual({});
    expect(fetchGuard).not.toHaveBeenCalled();
  });
});
