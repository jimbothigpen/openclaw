import { CONNECTION_CHECK_PROMPT } from "../../agents/connection-check.js";
import { normalizeProviderId } from "../../agents/model-selection.js";
import { resolveMergedModelProviderEntry } from "../../config/model-provider-config.js";
import type { OpenClawConfig } from "../../config/types.openclaw.js";
import type { DecisionBatchV2 } from "../../decisions/types-v2.js";
import { getPluginRegistryForContext } from "../../plugins/runtime/gateway-request-scope.js";
import { modelKey } from "../../shared/model-key.js";
import type { AuthProbeStatus } from "./list.probe.js";

export type ProbeTargetModel = {
  provider: string;
  model: string;
  decisionOnly?: boolean;
};

const DECISION_PROBE_BATCH: DecisionBatchV2 = {
  state: { type: "text", text: "Connection check." },
  questions: {
    reachable: {
      type: "boolean",
      instructions: "Is this a connection check?",
    },
  },
};

function shouldProbeAsDecisionModel(params: {
  config: OpenClawConfig;
  model: ProbeTargetModel;
  registry: ReturnType<typeof getPluginRegistryForContext>;
}): boolean {
  if (params.model.decisionOnly) {
    return true;
  }
  const providerId = normalizeProviderId(params.model.provider);
  const hasDecisionProvider = Boolean(
    params.registry?.decisionProviders.some(
      (entry) => normalizeProviderId(entry.host.provider.id) === providerId,
    ),
  );
  if (!hasDecisionProvider) {
    return false;
  }
  // Decision-only providers (e.g., System One adapters) do not configure a chat API surface.
  const configuredProvider = resolveMergedModelProviderEntry(
    params.config,
    providerId,
  )?.providerConfig;
  return configuredProvider?.api === undefined;
}

function mapDecisionUnavailableStatus(reason: string): {
  status: AuthProbeStatus;
  error: string;
} {
  switch (reason) {
    case "credentials-unavailable":
    case "authentication":
      return { status: "auth", error: "Authentication failed." };
    case "rate-limited":
      return { status: "rate_limit", error: "The provider rate limit was reached." };
    case "deadline":
      return { status: "timeout", error: "The connection timed out." };
    case "unsupported-input":
    case "invalid-response":
      return { status: "format", error: "The provider rejected the model or request format." };
    default:
      return { status: "unknown", error: `Decision check unavailable (${reason}).` };
  }
}

export async function runProbeModelExecution(params: {
  probeConfig: OpenClawConfig;
  agentId: string;
  agentDir: string;
  isolatedAgentDir: string | null;
  workspaceDir: string;
  model: ProbeTargetModel;
  authProfileId?: string;
  timeoutMs: number;
  abortSignal?: AbortSignal;
  maxTokens?: number;
  runWork: <T>(fn: () => Promise<T>) => Promise<T>;
  onLatencyMs: (latencyMs: number) => void;
}): Promise<{ status: AuthProbeStatus; error?: string }> {
  const registry = getPluginRegistryForContext();
  if (
    shouldProbeAsDecisionModel({
      config: params.probeConfig,
      model: params.model,
      registry,
    })
  ) {
    const { evaluateDecisionV2InRegistry } = await import("../../decisions/runtime.js");
    const decisionConfig: OpenClawConfig = {
      ...params.probeConfig,
      agents: {
        ...params.probeConfig.agents,
        defaults: {
          ...params.probeConfig.agents?.defaults,
          decisionModel: modelKey(params.model.provider, params.model.model),
        },
      },
    };
    const controller = new AbortController();
    const signal = params.abortSignal
      ? AbortSignal.any([params.abortSignal, controller.signal])
      : controller.signal;
    const startedAt = performance.now();
    const outcome = await params.runWork(() =>
      evaluateDecisionV2InRegistry(
        DECISION_PROBE_BATCH,
        {
          purpose: "models-probe",
          rubricVersion: "1",
          timeoutMs: params.timeoutMs,
          signal,
        },
        registry,
        decisionConfig,
      ),
    );
    params.onLatencyMs(Math.round(performance.now() - startedAt));
    if (outcome.status === "ok") {
      return { status: "ok" };
    }
    return mapDecisionUnavailableStatus(outcome.reason);
  }

  // Keep normal status reads from loading the inference runtime; only --probe needs it.
  const { runIsolatedCompletion } = await import("../../agents/isolated-completion.js");
  const completionResult = await params.runWork(() =>
    runIsolatedCompletion({
      config: params.probeConfig,
      agentId: params.agentId,
      agentDir: params.isolatedAgentDir ?? params.agentDir,
      workspaceDir: params.workspaceDir,
      provider: params.model.provider,
      model: params.model.model,
      authProfileId: params.authProfileId,
      ...(params.isolatedAgentDir
        ? { preparedModelRuntimeMode: "isolated-read-only" as const }
        : {}),
      // Preserve the existing raw transport and persistent credential-refresh owner.
      agentHarnessRuntimeOverride: "openclaw",
      systemPrompt: "",
      prompt: CONNECTION_CHECK_PROMPT,
      timeoutMs: params.timeoutMs,
      abortSignal: params.abortSignal,
      thinkLevel: "off",
      ...(params.maxTokens !== undefined ? { streamParams: { maxTokens: params.maxTokens } } : {}),
      outputTextPolicy: "strict-visible",
      onRequestComplete: (durationMs) => {
        params.onLatencyMs(Math.round(durationMs));
      },
    }),
  );
  if (!completionResult.text.trim()) {
    return { status: "format", error: "The provider returned no visible text." };
  }
  return { status: "ok" };
}
