import { readFileSync } from "node:fs";
import { DEFAULT_ACCOUNT_ID, normalizeAccountId } from "openclaw/plugin-sdk/account-id";
import type { OpenClawConfig } from "openclaw/plugin-sdk/config-contracts";
import { hasUnresolvedConfigValue } from "openclaw/plugin-sdk/gateway-config-runtime";
import type { A2aChannelConfig, ResolvedA2aChannelAccount } from "./types.js";

function readPeerTokenFile(filePath: string | undefined): string | undefined {
  if (!filePath?.trim()) {
    return undefined;
  }
  try {
    const raw = readFileSync(filePath.trim(), "utf8").replace(/[\r\n]+$/u, "");
    return raw.length > 0 ? raw : undefined;
  } catch {
    return undefined;
  }
}

export function listA2aChannelAccountIds(cfg: OpenClawConfig): string[] {
  return cfg.channels?.a2a ? [DEFAULT_ACCOUNT_ID] : [];
}

export function resolveDefaultA2aChannelAccountId(): string {
  return DEFAULT_ACCOUNT_ID;
}

/**
 * A `${VAR}` token reference whose variable is unset stays in config as literal
 * text, so it must never act as a credential: a caller could send that guessable
 * text as the bearer. Drop such peers (and such outbound tokens) so every consumer
 * sees them as unconfigured.
 */
function withoutUnresolvedCredentials(cfg: OpenClawConfig, config: A2aChannelConfig) {
  const unresolvedPeers: string[] = [];
  const unresolvedOutboundPeers: string[] = [];
  const peers = config.peers;
  if (!peers) {
    return { config, unresolvedPeers, unresolvedOutboundPeers };
  }
  const available: NonNullable<A2aChannelConfig["peers"]> = {};
  for (const [peerName, peer] of Object.entries(peers)) {
    const base = ["channels", "a2a", "peers", peerName] as const;
    if (peer.token && hasUnresolvedConfigValue(cfg, [...base, "token"])) {
      unresolvedPeers.push(peerName);
      continue;
    }
    const resolvedToken = peer.tokenFile ? readPeerTokenFile(peer.tokenFile) : peer.token;
    if (!resolvedToken) {
      unresolvedPeers.push(peerName);
      continue;
    }
    if (peer.outboundToken && hasUnresolvedConfigValue(cfg, [...base, "outboundToken"])) {
      // Remember the failure: a peer with no authored outbound token is anonymous by
      // design, but one whose authored reference failed must not become anonymous.
      unresolvedOutboundPeers.push(peerName);
      const { outboundToken: _unresolved, ...rest } = peer;
      available[peerName] = { ...rest, token: resolvedToken };
      continue;
    }
    if (peer.outboundTokenFile) {
      const resolvedOutbound = readPeerTokenFile(peer.outboundTokenFile);
      if (!resolvedOutbound) {
        unresolvedOutboundPeers.push(peerName);
        const { outboundToken: _ignored, ...rest } = peer;
        available[peerName] = { ...rest, token: resolvedToken };
        continue;
      }
      available[peerName] = { ...peer, token: resolvedToken, outboundToken: resolvedOutbound };
      continue;
    }
    available[peerName] = { ...peer, token: resolvedToken };
  }
  return { config: { ...config, peers: available }, unresolvedPeers, unresolvedOutboundPeers };
}

export function resolveA2aChannelAccount(params: {
  cfg: OpenClawConfig;
  accountId?: string | null;
}): ResolvedA2aChannelAccount {
  const { config, unresolvedPeers, unresolvedOutboundPeers } = withoutUnresolvedCredentials(
    params.cfg,
    params.cfg.channels?.a2a ?? {},
  );
  return {
    accountId: normalizeAccountId(params.accountId),
    enabled: config.enabled !== false,
    configured: Object.keys(config.peers ?? {}).length > 0,
    config,
    unresolvedPeers,
    unresolvedOutboundPeers,
  };
}

export { DEFAULT_ACCOUNT_ID };
