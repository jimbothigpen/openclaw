import { createHash } from "node:crypto";
import { getEnvBool, getEnvInt, getEnvOrFile } from "../../infra/env-secret-files.js";

export type OidcAuthConfig = Readonly<{
  enabled: boolean;
  issuerUrl: string;
  clientId: string;
  clientSecret: string;
  redirectUri: string;
  scopes: readonly string[];
  adminGroup: string;
  allowedGroups: readonly string[];
  groupsClaim: string;
  sessionSecret: string;
  sessionTtlSec: number;
  cookieName: string;
  secureCookie: boolean;
}>;

const DEFAULT_SCOPES = ["openid", "profile", "groups", "email", "offline_access"] as const;
const DEFAULT_ADMIN_GROUP = "openclaw:admin";
const DEFAULT_GROUPS_CLAIM = "groups";
const DEFAULT_SESSION_TTL_SEC = 12 * 60 * 60;
const DEFAULT_COOKIE_NAME = "openclaw_oidc_session";

function parseList(raw: string | undefined): string[] {
  if (!raw?.trim()) {
    return [];
  }
  return raw
    .split(/[\s,]+/u)
    .map((entry) => entry.trim())
    .filter(Boolean);
}

/**
 * Resolves fail-closed OIDC configuration from environment variables (with `*_FILE` secret
 * precedence). Returns `undefined` when OIDC is not enabled.
 */
export function resolveOidcAuthConfig(
  env: NodeJS.ProcessEnv = process.env,
): OidcAuthConfig | undefined {
  const issuerUrl = getEnvOrFile("OPENCLAW_OIDC_ISSUER_URL", env)?.trim().replace(/\/+$/u, "");
  const explicitEnabled = getEnvOrFile("OPENCLAW_OIDC_ENABLED", env);
  const enabled =
    explicitEnabled !== undefined && explicitEnabled.trim().length > 0
      ? getEnvBool("OPENCLAW_OIDC_ENABLED", false, env)
      : Boolean(issuerUrl);

  if (!enabled) {
    return undefined;
  }

  const clientId = getEnvOrFile("OPENCLAW_OIDC_CLIENT_ID", env)?.trim() ?? "";
  const clientSecret = getEnvOrFile("OPENCLAW_OIDC_CLIENT_SECRET", env)?.trim() ?? "";
  const redirectUri = getEnvOrFile("OPENCLAW_OIDC_REDIRECT_URI", env)?.trim() ?? "";
  const scopes = parseList(getEnvOrFile("OPENCLAW_OIDC_SCOPES", env));
  const adminGroup = getEnvOrFile("OPENCLAW_OIDC_ADMIN_GROUP", env)?.trim() || DEFAULT_ADMIN_GROUP;
  const allowedGroups = parseList(getEnvOrFile("OPENCLAW_OIDC_ALLOWED_GROUPS", env));
  const groupsClaim =
    getEnvOrFile("OPENCLAW_OIDC_GROUPS_CLAIM", env)?.trim() || DEFAULT_GROUPS_CLAIM;
  const rawSessionSecret = getEnvOrFile("OPENCLAW_OIDC_SESSION_SECRET", env)?.trim();
  const sessionSecret =
    rawSessionSecret ||
    (clientSecret
      ? createHash("sha256").update(`openclaw-oidc-session:${clientSecret}`).digest("hex")
      : "");
  const sessionTtlSec = Math.max(
    60,
    getEnvInt("OPENCLAW_OIDC_SESSION_TTL_SEC", DEFAULT_SESSION_TTL_SEC, env) ??
      DEFAULT_SESSION_TTL_SEC,
  );
  const cookieName = getEnvOrFile("OPENCLAW_OIDC_COOKIE_NAME", env)?.trim() || DEFAULT_COOKIE_NAME;
  const secureCookie = getEnvBool(
    "OPENCLAW_OIDC_COOKIE_SECURE",
    redirectUri.startsWith("https://"),
    env,
  );

  return Object.freeze({
    enabled: true,
    issuerUrl: issuerUrl ?? "",
    clientId,
    clientSecret,
    redirectUri,
    scopes: Object.freeze(scopes.length > 0 ? scopes : [...DEFAULT_SCOPES]),
    adminGroup,
    allowedGroups: Object.freeze(allowedGroups),
    groupsClaim,
    sessionSecret,
    sessionTtlSec,
    cookieName,
    secureCookie,
  });
}

export function validateOidcAuthConfig(config: OidcAuthConfig): string | undefined {
  if (!config.issuerUrl) {
    return "OPENCLAW_OIDC_ISSUER_URL is required when OIDC is enabled";
  }
  try {
    const parsed = new URL(config.issuerUrl);
    if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
      return "OPENCLAW_OIDC_ISSUER_URL must use https:// or http://";
    }
  } catch {
    return "OPENCLAW_OIDC_ISSUER_URL must be a valid URL";
  }
  if (!config.clientId) {
    return "OPENCLAW_OIDC_CLIENT_ID is required when OIDC is enabled";
  }
  if (!config.clientSecret) {
    return "OPENCLAW_OIDC_CLIENT_SECRET (or _FILE) is required for confidential OIDC clients";
  }
  if (!config.redirectUri) {
    return "OPENCLAW_OIDC_REDIRECT_URI is required when OIDC is enabled";
  }
  if (!config.sessionSecret) {
    return "OIDC session secret could not be derived";
  }
  return undefined;
}

/** Public redacted representation for Settings UI / config GET endpoints. */
export function redactOidcConfigForApi(config: OidcAuthConfig | undefined) {
  if (!config) {
    return { enabled: false };
  }
  return {
    enabled: config.enabled,
    issuerUrl: config.issuerUrl,
    clientId: config.clientId,
    clientSecret: config.clientSecret ? "********" : "",
    redirectUri: config.redirectUri,
    scopes: [...config.scopes],
    adminGroup: config.adminGroup,
    allowedGroups: [...config.allowedGroups],
    groupsClaim: config.groupsClaim,
    sessionTtlSec: config.sessionTtlSec,
    cookieName: config.cookieName,
  };
}
