import { createHash, createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { getSharedRedisClient, type RedisClientLike } from "../../infra/redis/client.js";
import type { OidcAuthConfig } from "./config.js";
import { fetchOidcDiscovery, verifyOidcJwt, type VerifiedOidcClaims } from "./jwks.js";

export type OidcRole = "admin" | "user";

export type OidcUserSession = Readonly<{
  sessionId: string;
  sub: string;
  email?: string;
  name?: string;
  groups: readonly string[];
  role: OidcRole;
  issuedAt: number;
  expiresAt: number;
}>;

type PendingOidcTx = Readonly<{
  state: string;
  nonce: string;
  codeVerifier: string;
  returnTo: string;
  expiresAt: number;
}>;

const TX_TTL_MS = 10 * 60_000;
const localPendingTx = new Map<string, PendingOidcTx>();
const localSessions = new Map<string, OidcUserSession>();

function base64Url(buf: Buffer): string {
  return buf.toString("base64").replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/u, "");
}

export function computePkceS256Challenge(codeVerifier: string): string {
  return base64Url(createHash("sha256").update(codeVerifier, "ascii").digest());
}

export function sanitizeReturnTo(raw: string | undefined): string {
  if (!raw?.trim()) {
    return "/";
  }
  const trimmed = raw.trim();
  // Only allow safe relative paths on the same origin (block open redirects).
  if (!trimmed.startsWith("/") || trimmed.startsWith("//") || trimmed.includes("\\")) {
    return "/";
  }
  return trimmed;
}

export function extractOidcGroups(claims: VerifiedOidcClaims, groupsClaim: string): string[] {
  const raw = claims[groupsClaim];
  if (!Array.isArray(raw)) {
    return [];
  }
  return raw.filter((g): g is string => typeof g === "string" && g.trim().length > 0);
}

/**
 * Evaluates group-based RBAC (fail-closed):
 * - When `allowedGroups` is non-empty, rejects users who do not belong to any allowed group.
 * - Grants `"admin"` role when user belongs to `adminGroup`, otherwise `"user"`.
 */
export function evaluateOidcRbac(
  claims: VerifiedOidcClaims,
  config: OidcAuthConfig,
): { ok: true; groups: string[]; role: OidcRole } | { ok: false; reason: string } {
  const groups = extractOidcGroups(claims, config.groupsClaim);
  const isAdmin = groups.includes(config.adminGroup);
  if (config.allowedGroups.length > 0) {
    const allowed = isAdmin || groups.some((g) => config.allowedGroups.includes(g));
    if (!allowed) {
      return { ok: false, reason: "oidc_group_forbidden" };
    }
  }
  return { ok: true, groups, role: isAdmin ? "admin" : "user" };
}

export async function createOidcAuthorizationRequest(params: {
  config: OidcAuthConfig;
  returnTo?: string;
  fetchImpl?: typeof fetch;
  redis?: RedisClientLike;
}): Promise<{ authorizeUrl: string; state: string }> {
  const discovery = await fetchOidcDiscovery(params.config.issuerUrl, params.fetchImpl);
  const state = base64Url(randomBytes(24));
  const nonce = base64Url(randomBytes(24));
  const codeVerifier = base64Url(randomBytes(32));
  const codeChallenge = computePkceS256Challenge(codeVerifier);
  const tx: PendingOidcTx = {
    state,
    nonce,
    codeVerifier,
    returnTo: sanitizeReturnTo(params.returnTo),
    expiresAt: Date.now() + TX_TTL_MS,
  };

  const redis = params.redis ?? getSharedRedisClient();
  let storedInRedis = false;
  if (redis) {
    storedInRedis = await redis.runFailOpen(
      "oidc:tx:set",
      async () => {
        await redis.set(`oidc:tx:${state}`, JSON.stringify(tx), "PX", TX_TTL_MS);
        return true;
      },
      () => false,
    );
  }
  if (!storedInRedis) {
    localPendingTx.set(state, tx);
  }

  const url = new URL(discovery.authorization_endpoint);
  url.searchParams.set("response_type", "code");
  url.searchParams.set("client_id", params.config.clientId);
  url.searchParams.set("redirect_uri", params.config.redirectUri);
  url.searchParams.set("scope", params.config.scopes.join(" "));
  url.searchParams.set("state", state);
  url.searchParams.set("nonce", nonce);
  url.searchParams.set("code_challenge", codeChallenge);
  url.searchParams.set("code_challenge_method", "S256");

  return { authorizeUrl: url.toString(), state };
}

async function consumePendingOidcTx(
  state: string,
  redis?: RedisClientLike,
): Promise<PendingOidcTx | undefined> {
  const local = localPendingTx.get(state);
  if (local) {
    localPendingTx.delete(state);
    return Date.now() < local.expiresAt ? local : undefined;
  }
  const client = redis ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  const raw = await client.runFailOpen(
    "oidc:tx:consume",
    async () => {
      const value = await client.get(`oidc:tx:${state}`);
      if (value) {
        await client.del(`oidc:tx:${state}`);
      }
      return value;
    },
    () => null,
  );
  if (!raw) {
    return undefined;
  }
  try {
    const parsed = JSON.parse(raw) as PendingOidcTx;
    return Date.now() < parsed.expiresAt ? parsed : undefined;
  } catch {
    return undefined;
  }
}

export async function exchangeOidcCallback(params: {
  config: OidcAuthConfig;
  code: string;
  state: string;
  fetchImpl?: typeof fetch;
  redis?: RedisClientLike;
}): Promise<{ session: OidcUserSession; returnTo: string }> {
  const tx = await consumePendingOidcTx(params.state, params.redis);
  if (!tx) {
    throw new Error("Invalid or expired OIDC state");
  }
  const discovery = await fetchOidcDiscovery(params.config.issuerUrl, params.fetchImpl);
  const fetchImpl = params.fetchImpl ?? fetch;
  const basicAuth = Buffer.from(
    `${params.config.clientId}:${params.config.clientSecret}`,
    "utf8",
  ).toString("base64");

  const body = new URLSearchParams({
    grant_type: "authorization_code",
    code: params.code,
    redirect_uri: params.config.redirectUri,
    code_verifier: tx.codeVerifier,
  });

  const tokenRes = await fetchImpl(discovery.token_endpoint, {
    method: "POST",
    headers: {
      authorization: `Basic ${basicAuth}`,
      "content-type": "application/x-www-form-urlencoded",
      accept: "application/json",
    },
    body: body.toString(),
  });
  if (!tokenRes.ok) {
    throw new Error(`OIDC token exchange failed (HTTP ${tokenRes.status})`);
  }
  const tokenJson = (await tokenRes.json()) as { id_token?: string };
  if (!tokenJson.id_token) {
    throw new Error("OIDC token response missing id_token");
  }

  const claims = await verifyOidcJwt({
    token: tokenJson.id_token,
    issuerUrl: params.config.issuerUrl,
    expectedAudience: params.config.clientId,
    expectedNonce: tx.nonce,
    fetchImpl,
  });

  const rbac = evaluateOidcRbac(claims, params.config);
  if (!rbac.ok) {
    throw new Error(rbac.reason);
  }

  const now = Date.now();
  const session: OidcUserSession = Object.freeze({
    sessionId: base64Url(randomBytes(24)),
    sub: claims.sub,
    email: typeof claims.email === "string" ? claims.email : undefined,
    name:
      typeof claims.name === "string"
        ? claims.name
        : typeof claims.preferred_username === "string"
          ? claims.preferred_username
          : undefined,
    groups: Object.freeze(rbac.groups),
    role: rbac.role,
    issuedAt: now,
    expiresAt: now + params.config.sessionTtlSec * 1000,
  });

  await persistOidcSession(session, params.config, params.redis);
  return { session, returnTo: tx.returnTo };
}

function signSessionId(sessionId: string, secret: string): string {
  const sig = base64Url(createHmac("sha256", secret).update(sessionId, "utf8").digest());
  return `${sessionId}.${sig}`;
}

function verifySignedSessionId(cookieValue: string, secret: string): string | undefined {
  const sep = cookieValue.lastIndexOf(".");
  if (sep <= 0) {
    return undefined;
  }
  const sessionId = cookieValue.slice(0, sep);
  const providedSig = cookieValue.slice(sep + 1);
  const expectedSig = base64Url(createHmac("sha256", secret).update(sessionId, "utf8").digest());
  const a = Buffer.from(providedSig, "utf8");
  const b = Buffer.from(expectedSig, "utf8");
  if (a.length !== b.length || !timingSafeEqual(a, b)) {
    return undefined;
  }
  return sessionId;
}

export async function persistOidcSession(
  session: OidcUserSession,
  _config: OidcAuthConfig,
  redis?: RedisClientLike,
): Promise<void> {
  const ttlMs = Math.max(1000, session.expiresAt - Date.now());
  const client = redis ?? getSharedRedisClient();
  let storedInRedis = false;
  if (client) {
    storedInRedis = await client.runFailOpen(
      "oidc:sess:set",
      async () => {
        await client.set(`oidc:sess:${session.sessionId}`, JSON.stringify(session), "PX", ttlMs);
        return true;
      },
      () => false,
    );
  }
  if (!storedInRedis) {
    localSessions.set(session.sessionId, session);
  }
}

export function buildOidcSessionSetCookie(
  session: OidcUserSession,
  config: OidcAuthConfig,
): string {
  const signed = signSessionId(session.sessionId, config.sessionSecret);
  const attrs = [
    `${config.cookieName}=${signed}`,
    "Path=/",
    "HttpOnly",
    "SameSite=Lax",
    `Max-Age=${config.sessionTtlSec}`,
  ];
  if (config.secureCookie) {
    attrs.push("Secure");
  }
  return attrs.join("; ");
}

export function buildOidcSessionClearCookie(config: OidcAuthConfig): string {
  const attrs = [`${config.cookieName}=`, "Path=/", "HttpOnly", "SameSite=Lax", "Max-Age=0"];
  if (config.secureCookie) {
    attrs.push("Secure");
  }
  return attrs.join("; ");
}

export function parseCookieHeader(
  header: string | undefined,
  cookieName: string,
): string | undefined {
  if (!header) {
    return undefined;
  }
  for (const part of header.split(";")) {
    const idx = part.indexOf("=");
    if (idx <= 0) {
      continue;
    }
    if (part.slice(0, idx).trim() === cookieName) {
      return part.slice(idx + 1).trim();
    }
  }
  return undefined;
}

export async function resolveOidcSessionFromCookie(
  cookieHeader: string | undefined,
  config: OidcAuthConfig,
  redis?: RedisClientLike,
): Promise<OidcUserSession | undefined> {
  const rawCookie = parseCookieHeader(cookieHeader, config.cookieName);
  if (!rawCookie) {
    return undefined;
  }
  const sessionId = verifySignedSessionId(rawCookie, config.sessionSecret);
  if (!sessionId) {
    return undefined;
  }
  const local = localSessions.get(sessionId);
  if (local) {
    if (Date.now() >= local.expiresAt) {
      localSessions.delete(sessionId);
      return undefined;
    }
    return local;
  }
  const client = redis ?? getSharedRedisClient();
  if (!client) {
    return undefined;
  }
  const raw = await client.runFailOpen(
    "oidc:sess:get",
    () => client.get(`oidc:sess:${sessionId}`),
    () => null,
  );
  if (!raw) {
    return undefined;
  }
  try {
    const parsed = JSON.parse(raw) as OidcUserSession;
    return Date.now() < parsed.expiresAt ? parsed : undefined;
  } catch {
    return undefined;
  }
}

export async function deleteOidcSessionFromCookie(
  cookieHeader: string | undefined,
  config: OidcAuthConfig,
  redis?: RedisClientLike,
): Promise<void> {
  const rawCookie = parseCookieHeader(cookieHeader, config.cookieName);
  if (!rawCookie) {
    return;
  }
  const sessionId = verifySignedSessionId(rawCookie, config.sessionSecret);
  if (!sessionId) {
    return;
  }
  localSessions.delete(sessionId);
  const client = redis ?? getSharedRedisClient();
  if (client) {
    await client.runFailOpen(
      "oidc:sess:del",
      () => client.del(`oidc:sess:${sessionId}`),
      () => 0,
    );
  }
}
