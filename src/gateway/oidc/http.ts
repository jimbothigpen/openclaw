import type { IncomingMessage, ServerResponse } from "node:http";
import type { RedisClientLike } from "../../infra/redis/client.js";
import {
  redactOidcConfigForApi,
  resolveOidcAuthConfig,
  validateOidcAuthConfig,
  type OidcAuthConfig,
} from "./config.js";
import { fetchOidcDiscovery, verifyOidcJwt } from "./jwks.js";
import {
  buildOidcSessionClearCookie,
  buildOidcSessionSetCookie,
  createOidcAuthorizationRequest,
  deleteOidcSessionFromCookie,
  evaluateOidcRbac,
  exchangeOidcCallback,
  resolveOidcSessionFromCookie,
  type OidcRole,
} from "./session.js";

export type OidcAuthResult =
  | {
      ok: true;
      method: "oidc";
      user: string;
      sub: string;
      role: OidcRole;
      groups: readonly string[];
    }
  | { ok: false; reason: string };

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.statusCode = statusCode;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.setHeader("cache-control", "no-store");
  res.end(payload);
}

function extractBearerToken(req: IncomingMessage): string | undefined {
  const raw = req.headers.authorization;
  if (typeof raw !== "string") {
    return undefined;
  }
  const match = /^Bearer\s+(.+)$/iu.exec(raw.trim());
  return match?.[1]?.trim() || undefined;
}

/**
 * Verifies an HTTP or WebSocket upgrade request against OIDC session cookies or Bearer JWTs.
 * Strictly fail-closed when OIDC is enabled.
 */
export async function authorizeOidcGatewayRequest(
  req: IncomingMessage | undefined,
  options: {
    env?: NodeJS.ProcessEnv;
    config?: OidcAuthConfig;
    fetchImpl?: typeof fetch;
    redis?: RedisClientLike;
  } = {},
): Promise<OidcAuthResult | undefined> {
  const config = options.config ?? resolveOidcAuthConfig(options.env);
  if (!config) {
    return undefined;
  }
  const configErr = validateOidcAuthConfig(config);
  if (configErr) {
    return { ok: false, reason: "oidc_misconfigured" };
  }
  if (!req) {
    return { ok: false, reason: "oidc_request_missing" };
  }

  // 1. Check OIDC session cookie first (browser Control UI / WS upgrade).
  const cookieHeader = typeof req.headers.cookie === "string" ? req.headers.cookie : undefined;
  const session = await resolveOidcSessionFromCookie(cookieHeader, config, options.redis);
  if (session) {
    return {
      ok: true,
      method: "oidc",
      user: session.email ?? session.name ?? session.sub,
      sub: session.sub,
      role: session.role,
      groups: session.groups,
    };
  }

  // 2. Check Authorization: Bearer <jwt> (OIDC JWT clients).
  const bearer = extractBearerToken(req);
  if (bearer && bearer.split(".").length === 3) {
    try {
      const claims = await verifyOidcJwt({
        token: bearer,
        issuerUrl: config.issuerUrl,
        expectedAudience: config.clientId,
        fetchImpl: options.fetchImpl,
      });
      const rbac = evaluateOidcRbac(claims, config);
      if (!rbac.ok) {
        return { ok: false, reason: rbac.reason };
      }
      return {
        ok: true,
        method: "oidc",
        user:
          (typeof claims.email === "string" ? claims.email : undefined) ??
          (typeof claims.preferred_username === "string" ? claims.preferred_username : undefined) ??
          claims.sub,
        sub: claims.sub,
        role: rbac.role,
        groups: rbac.groups,
      };
    } catch {
      return { ok: false, reason: "oidc_token_invalid" };
    }
  }

  return { ok: false, reason: "oidc_auth_required" };
}

/**
 * Handles `/api/auth/oidc/{login,callback,logout,me,config}` endpoints.
 * Returns `true` when the request path was handled, `false` otherwise.
 */
export async function handleOidcAuthHttpRequest(
  req: IncomingMessage,
  res: ServerResponse,
  options: {
    env?: NodeJS.ProcessEnv;
    config?: OidcAuthConfig;
    fetchImpl?: typeof fetch;
    redis?: RedisClientLike;
  } = {},
): Promise<boolean> {
  const rawUrl = req.url ?? "/";
  const parsed = new URL(rawUrl, "http://localhost");
  const pathname = parsed.pathname;
  if (!pathname.startsWith("/api/auth/oidc/")) {
    return false;
  }

  const config = options.config ?? resolveOidcAuthConfig(options.env);
  if (pathname === "/api/auth/oidc/config") {
    sendJson(res, 200, redactOidcConfigForApi(config));
    return true;
  }
  if (!config) {
    sendJson(res, 404, { error: "oidc_not_enabled" });
    return true;
  }
  const configErr = validateOidcAuthConfig(config);
  if (configErr) {
    sendJson(res, 503, { error: "oidc_misconfigured" });
    return true;
  }

  if (pathname === "/api/auth/oidc/login") {
    try {
      const returnTo = parsed.searchParams.get("returnTo") ?? undefined;
      const { authorizeUrl } = await createOidcAuthorizationRequest({
        config,
        returnTo,
        fetchImpl: options.fetchImpl,
        redis: options.redis,
      });
      res.statusCode = 302;
      res.setHeader("location", authorizeUrl);
      res.setHeader("cache-control", "no-store");
      res.end();
    } catch {
      sendJson(res, 502, { error: "oidc_discovery_failed" });
    }
    return true;
  }

  if (pathname === "/api/auth/oidc/callback") {
    const code = parsed.searchParams.get("code")?.trim();
    const state = parsed.searchParams.get("state")?.trim();
    if (!code || !state) {
      sendJson(res, 400, { error: "oidc_callback_missing_params" });
      return true;
    }
    try {
      const { session, returnTo } = await exchangeOidcCallback({
        config,
        code,
        state,
        fetchImpl: options.fetchImpl,
        redis: options.redis,
      });
      res.statusCode = 302;
      res.setHeader("set-cookie", buildOidcSessionSetCookie(session, config));
      res.setHeader("location", returnTo);
      res.setHeader("cache-control", "no-store");
      res.end();
    } catch (error) {
      const message = error instanceof Error ? error.message : "oidc_callback_failed";
      const status = message === "oidc_group_forbidden" ? 403 : 401;
      sendJson(res, status, {
        error: status === 403 ? "oidc_group_forbidden" : "oidc_auth_failed",
      });
    }
    return true;
  }

  if (pathname === "/api/auth/oidc/logout") {
    const cookieHeader = typeof req.headers.cookie === "string" ? req.headers.cookie : undefined;
    await deleteOidcSessionFromCookie(cookieHeader, config, options.redis);
    res.setHeader("set-cookie", buildOidcSessionClearCookie(config));
    res.setHeader("cache-control", "no-store");
    if (req.method === "POST") {
      sendJson(res, 200, { ok: true });
      return true;
    }
    let redirectTarget = "/";
    try {
      const discovery = await fetchOidcDiscovery(config.issuerUrl, options.fetchImpl);
      if (discovery.end_session_endpoint) {
        redirectTarget = discovery.end_session_endpoint;
      }
    } catch {
      // Fallback to root on discovery failure during logout.
    }
    res.statusCode = 302;
    res.setHeader("location", redirectTarget);
    res.end();
    return true;
  }

  if (pathname === "/api/auth/oidc/me") {
    const auth = await authorizeOidcGatewayRequest(req, options);
    if (!auth || !auth.ok) {
      sendJson(res, 401, { authenticated: false, error: auth?.reason ?? "oidc_auth_required" });
      return true;
    }
    sendJson(res, 200, {
      authenticated: true,
      user: {
        sub: auth.sub,
        user: auth.user,
        role: auth.role,
        groups: auth.groups,
      },
    });
    return true;
  }

  return false;
}
