import {
  findNormalizedProviderValue,
  normalizeProviderId,
} from "@openclaw/model-catalog-core/provider-id";
import { omitNullRequestHeaders } from "../../packages/llm-core/src/utils/request-headers.js";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import {
  fetchWithSsrFGuard,
  withTrustedEnvProxyGuardedFetchMode,
} from "../infra/net/fetch-guard.js";
import { shouldUseEnvHttpProxyForUrl } from "../infra/net/proxy-env.js";
import {
  buildOpenAICompatibleLiveModelProviderConfig,
  type LiveModelCatalogFetchGuard,
} from "../plugin-sdk/provider-catalog-live-runtime.js";
import type { PluginMetadataSnapshot } from "../plugins/plugin-metadata-snapshot.js";
import {
  withProviderCatalogDiscoveryBudget,
  withProviderCatalogExpiry,
} from "../plugins/provider-catalog-expiry.js";
import type { ProviderCatalogOutcome } from "../plugins/provider-catalog.types.js";
import { runTasksWithConcurrency } from "../utils/run-with-concurrency.js";
import type { AuthProfileStore } from "./auth-profiles/types.js";
import { isNonSecretApiKeyMarker } from "./model-auth-markers.js";
import {
  createProviderApiKeyResolver,
  type ProviderConfig,
} from "./models-config.providers.secrets.js";
import { resolveProviderTransportSsrFPolicy } from "./provider-network-policy.js";
import {
  buildProviderRequestDispatcherPolicy,
  resolveProviderRequestPolicyConfig,
  sanitizeConfiguredModelProviderRequest,
} from "./provider-request-config.js";

const CUSTOM_OPENAI_COMPAT_APIS = new Set(["openai-completions", "openai-responses"]);
const DEFAULT_CUSTOM_DISCOVERY_TIMEOUT_MS = 10_000;
const MAX_CUSTOM_DISCOVERY_TIMEOUT_MS = 15_000;
const CUSTOM_DISCOVERY_CONCURRENCY = 4;

function isHttpBaseUrl(value: string | undefined): value is string {
  const trimmed = value?.trim();
  if (!trimmed) {
    return false;
  }
  const parsed = URL.parse(trimmed);
  return parsed !== null && (parsed.protocol === "http:" || parsed.protocol === "https:");
}

function isOwnedByPlugin(
  normalizedProviderId: string,
  implicitProviders: Readonly<Record<string, ProviderConfig>>,
  discoveredProviderPluginIds: ReadonlyMap<string, string>,
  pluginMetadataSnapshot?: PluginMetadataSnapshot,
): boolean {
  if (discoveredProviderPluginIds.has(normalizedProviderId)) {
    return true;
  }
  for (const key of Object.keys(implicitProviders)) {
    if (normalizeProviderId(key) === normalizedProviderId) {
      return true;
    }
  }
  const owners = pluginMetadataSnapshot?.owners;
  if (
    owners?.providers.has(normalizedProviderId) ||
    owners?.modelCatalogProviders.has(normalizedProviderId)
  ) {
    return true;
  }
  return false;
}

function resolveDiscoveryTimeoutMs(provider: ProviderConfig, overrideTimeoutMs?: number): number {
  const configuredMs =
    typeof provider.timeoutSeconds === "number" &&
    Number.isFinite(provider.timeoutSeconds) &&
    provider.timeoutSeconds > 0
      ? provider.timeoutSeconds * 1000
      : undefined;
  const candidate = overrideTimeoutMs ?? configuredMs ?? DEFAULT_CUSTOM_DISCOVERY_TIMEOUT_MS;
  return Math.max(1_000, Math.min(candidate, MAX_CUSTOM_DISCOVERY_TIMEOUT_MS));
}

function normalizeRuntimeProviderHeaders(
  headers: ProviderConfig["headers"],
): Record<string, string> | undefined {
  if (!headers) {
    return undefined;
  }
  const normalized: Record<string, string> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (typeof value === "string" && value.trim()) {
      normalized[key] = value;
    }
  }
  return Object.keys(normalized).length > 0 ? normalized : undefined;
}

function createProviderFetchGuard(params: {
  providerId: string;
  provider: ProviderConfig;
  runtimeProvider?: ProviderConfig;
  baseFetchGuard?: LiveModelCatalogFetchGuard;
}): {
  fetchGuard: LiveModelCatalogFetchGuard;
  requestHeaders: Record<string, string> | undefined;
  authHeaderEnabled: boolean;
} {
  const effectiveProvider = params.runtimeProvider ?? params.provider;
  const sanitizedRequest = sanitizeConfiguredModelProviderRequest(effectiveProvider.request);
  const requestPolicy = resolveProviderRequestPolicyConfig({
    provider: params.providerId,
    api: params.provider.api,
    baseUrl: params.provider.baseUrl,
    providerHeaders: normalizeRuntimeProviderHeaders(effectiveProvider.headers),
    authHeader: effectiveProvider.authHeader,
    request: sanitizedRequest,
  });
  const dispatcherPolicy = buildProviderRequestDispatcherPolicy(requestPolicy);
  const baseGuard = params.baseFetchGuard ?? fetchWithSsrFGuard;
  const fetchGuard: LiveModelCatalogFetchGuard = (req) => {
    const ssrfPolicy = resolveProviderTransportSsrFPolicy({
      ...requestPolicy,
      url: req.url,
    });
    const nextReq = {
      ...req,
      policy: ssrfPolicy,
      ...(dispatcherPolicy ? { dispatcherPolicy } : {}),
    };
    if (!params.baseFetchGuard && !dispatcherPolicy && shouldUseEnvHttpProxyForUrl(req.url)) {
      return baseGuard(withTrustedEnvProxyGuardedFetchMode(nextReq));
    }
    return baseGuard(nextReq);
  };
  return {
    fetchGuard,
    requestHeaders: omitNullRequestHeaders(requestPolicy.headers),
    authHeaderEnabled: effectiveProvider.authHeader !== false,
  };
}

/**
 * Discovers live `/v1/models` entries for custom OpenAI-compatible entries in
 * `models.providers.<id>` that are not owned by a provider plugin. Fails open
 * to the explicitly configured models when `/models` is unavailable.
 */
export async function resolveCustomOpenAICompatibleProviders(params: {
  explicitProviders: Readonly<Record<string, ProviderConfig>>;
  implicitProviders: Readonly<Record<string, ProviderConfig>>;
  discoveredProviderPluginIds: ReadonlyMap<string, string>;
  discoveryAuthConfig: OpenClawConfig;
  discoveryAuthEnv?: NodeJS.ProcessEnv;
  sourceConfigForSecrets: OpenClawConfig;
  authStore?: AuthProfileStore;
  env: NodeJS.ProcessEnv;
  workspaceDir?: string;
  pluginMetadataSnapshot?: PluginMetadataSnapshot;
  providerDiscoveryProviderIds?: readonly string[];
  providerDiscoveryTimeoutMs?: number;
  providerDiscoveryEntriesOnly?: boolean;
  onProviderCatalogOutcome?: (outcome: ProviderCatalogOutcome) => void;
  fetchGuard?: LiveModelCatalogFetchGuard;
}): Promise<Record<string, ProviderConfig>> {
  if (params.providerDiscoveryEntriesOnly === true) {
    return {};
  }
  // Avoid real network discovery in unit tests unless a mock fetchGuard is supplied.
  if (!params.fetchGuard && (process.env.VITEST || process.env.NODE_ENV === "test")) {
    return {};
  }
  const scopedIds = params.providerDiscoveryProviderIds
    ? new Set(params.providerDiscoveryProviderIds.map(normalizeProviderId).filter(Boolean))
    : undefined;

  const candidates = Object.entries(params.explicitProviders).filter(([key, provider]) => {
    const normalizedId = normalizeProviderId(key);
    if (!normalizedId) {
      return false;
    }
    if (scopedIds && !scopedIds.has(normalizedId)) {
      return false;
    }
    if (!provider?.api || !CUSTOM_OPENAI_COMPAT_APIS.has(provider.api)) {
      return false;
    }
    if (!isHttpBaseUrl(provider.baseUrl)) {
      return false;
    }
    if (
      isOwnedByPlugin(
        normalizedId,
        params.implicitProviders,
        params.discoveredProviderPluginIds,
        params.pluginMetadataSnapshot,
      )
    ) {
      return false;
    }
    return true;
  });

  if (candidates.length === 0) {
    return {};
  }

  const resolveProviderApiKey = createProviderApiKeyResolver(
    params.env,
    params.authStore ?? { version: 1, profiles: {} },
    params.discoveryAuthConfig,
    params.sourceConfigForSecrets,
    params.workspaceDir,
    params.discoveryAuthEnv,
  );

  const { results } = await runTasksWithConcurrency({
    tasks: candidates.map(([providerKey, provider]) => async () => {
      const normalizedId = normalizeProviderId(providerKey);
      const baseUrl = provider.baseUrl.trim();
      const versionedBaseUrl = /\/v1\/*$/i.test(baseUrl);
      const auth = resolveProviderApiKey(normalizedId);
      const timeoutMs = resolveDiscoveryTimeoutMs(provider, params.providerDiscoveryTimeoutMs);
      const runtimeProvider = findNormalizedProviderValue(
        params.discoveryAuthConfig.models?.providers,
        normalizedId,
      );
      const { fetchGuard, requestHeaders, authHeaderEnabled } = createProviderFetchGuard({
        providerId: normalizedId,
        provider,
        runtimeProvider,
        baseFetchGuard: params.fetchGuard,
      });

      const discoveryToken = auth.discoveryApiKey ?? auth.apiKey;
      const { apiKey: _explicitApiKey, models: _explicitModels, ...baseProviderConfig } = provider;

      let discovered: ProviderConfig | null;
      try {
        discovered = await withProviderCatalogExpiry(
          () =>
            withProviderCatalogDiscoveryBudget(timeoutMs, () =>
              buildOpenAICompatibleLiveModelProviderConfig({
                providerId: normalizedId,
                providerConfig: {
                  ...baseProviderConfig,
                  baseUrl,
                  models: [],
                },
                // Never place concrete secret values on the returned implicit provider config.
                discoveryApiKey: discoveryToken,
                profileId: auth.profileId,
                fetchGuard,
                modelDiscovery: {
                  endpointPath: versionedBaseUrl ? "models" : "v1/models",
                  timeoutMs,
                  buildRequestHeaders: ({ apiKey, discoveryApiKey }) => {
                    const headers = new Headers(requestHeaders);
                    headers.set("Accept", "application/json");
                    const token = (discoveryApiKey ?? apiKey)?.trim();
                    if (
                      authHeaderEnabled &&
                      token &&
                      !isNonSecretApiKeyMarker(token) &&
                      !headers.has("authorization")
                    ) {
                      headers.set("Authorization", `Bearer ${token}`);
                    }
                    return headers;
                  },
                },
              }),
            ),
          (resolved) => (resolved?.models?.length ? [normalizedId] : []),
        );
      } catch {
        return null;
      }

      if (!discovered?.models || discovered.models.length === 0) {
        return null;
      }
      params.onProviderCatalogOutcome?.({
        provider: normalizedId,
        ...(auth.profileId ? { profileId: auth.profileId } : {}),
        status: "ready",
        modelIdCatalog: {
          baseUrl,
          modelIds: discovered.models.map((model) => model.id),
        },
      });
      return [providerKey, discovered] as const;
    }),
    limit: CUSTOM_DISCOVERY_CONCURRENCY,
  });

  const result: Record<string, ProviderConfig> = {};
  for (const entry of results) {
    if (entry) {
      result[entry[0]] = entry[1];
    }
  }
  return result;
}
