import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import http, { type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { setSharedRedisClientForTest } from "../../infra/redis/client.js";
import { InMemoryRedisMock } from "../../infra/redis/mock-client.js";
import { redactOidcConfigForApi, resolveOidcAuthConfig, validateOidcAuthConfig } from "./config.js";
import { authorizeOidcGatewayRequest, handleOidcAuthHttpRequest } from "./http.js";
import { clearOidcJwksCacheForTest } from "./jwks.js";
import { computePkceS256Challenge, sanitizeReturnTo } from "./session.js";

function base64Url(buf: Buffer | string): string {
  return Buffer.from(buf)
    .toString("base64")
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replace(/=+$/u, "");
}

function startMockOidcProvider(opts: { groups: string[]; email?: string; sub?: string }) {
  const { publicKey, privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const jwk = {
    ...publicKey.export({ format: "jwk" }),
    kid: "test-key-1",
    alg: "RS256",
    use: "sig",
  };
  let lastAuthorizeParams: URLSearchParams | undefined;
  let lastTokenAuthHeader: string | undefined;

  const signJwt = (payload: Record<string, unknown>, keyOverride = privateKey) => {
    const header = base64Url(JSON.stringify({ alg: "RS256", typ: "JWT", kid: "test-key-1" }));
    const body = base64Url(JSON.stringify(payload));
    const sig = base64Url(cryptoSign("RSA-SHA256", Buffer.from(`${header}.${body}`), keyOverride));
    return `${header}.${body}.${sig}`;
  };

  let issuerUrl = "";
  const server = http.createServer((req, res) => {
    const url = new URL(req.url ?? "/", issuerUrl || "http://127.0.0.1");
    if (url.pathname === "/.well-known/openid-configuration") {
      res.setHeader("content-type", "application/json");
      res.end(
        JSON.stringify({
          issuer: issuerUrl,
          authorization_endpoint: `${issuerUrl}/authorize`,
          token_endpoint: `${issuerUrl}/token`,
          jwks_uri: `${issuerUrl}/jwks`,
          end_session_endpoint: `${issuerUrl}/logout`,
        }),
      );
      return;
    }
    if (url.pathname === "/jwks") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ keys: [jwk] }));
      return;
    }
    if (url.pathname === "/token" && req.method === "POST") {
      lastTokenAuthHeader = req.headers.authorization;
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const form = new URLSearchParams(Buffer.concat(chunks).toString("utf8"));
        const verifier = form.get("code_verifier") ?? "";
        const expectedChallenge = lastAuthorizeParams?.get("code_challenge");
        if (expectedChallenge && computePkceS256Challenge(verifier) !== expectedChallenge) {
          res.statusCode = 400;
          res.end(JSON.stringify({ error: "invalid_grant" }));
          return;
        }
        const nowSec = Math.floor(Date.now() / 1000);
        const idToken = signJwt({
          iss: issuerUrl,
          aud: "openclaw-client",
          sub: opts.sub ?? "user-123",
          email: opts.email ?? "operator@example.com",
          name: "Example Operator",
          groups: opts.groups,
          nonce: lastAuthorizeParams?.get("nonce") ?? undefined,
          iat: nowSec,
          exp: nowSec + 3600,
        });
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ id_token: idToken, access_token: idToken, token_type: "Bearer" }));
      });
      return;
    }
    res.statusCode = 404;
    res.end();
  });

  return new Promise<{
    issuerUrl: string;
    setLastAuthorizeParams: (p: URLSearchParams) => void;
    getLastTokenAuthHeader: () => string | undefined;
    signJwt: typeof signJwt;
    close: () => Promise<void>;
  }>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address() as AddressInfo;
      issuerUrl = `http://127.0.0.1:${addr.port}`;
      resolve({
        issuerUrl,
        setLastAuthorizeParams: (p) => {
          lastAuthorizeParams = p;
        },
        getLastTokenAuthHeader: () => lastTokenAuthHeader,
        signJwt,
        close: () => new Promise<void>((done) => server.close(() => done())),
      });
    });
  });
}

function makeMockRes() {
  const headers = new Map<string, string>();
  let body = "";
  const res = {
    statusCode: 200,
    setHeader(name: string, value: string) {
      headers.set(name.toLowerCase(), value);
    },
    end(chunk?: string) {
      if (chunk) body += chunk;
    },
  };
  return { res: res as unknown as http.ServerResponse, headers, getBody: () => body };
}

afterEach(() => {
  clearOidcJwksCacheForTest();
  setSharedRedisClientForTest(undefined);
});

describe("Phase 3 OIDC authentication & RBAC", () => {
  it("redacts secrets in public API config and blocks open redirects", () => {
    const config = resolveOidcAuthConfig({
      OPENCLAW_OIDC_ISSUER_URL: "https://auth.example.com",
      OPENCLAW_OIDC_CLIENT_ID: "openclaw-client",
      OPENCLAW_OIDC_CLIENT_SECRET: "super-secret-value",
      OPENCLAW_OIDC_REDIRECT_URI: "https://app.example.com/api/auth/oidc/callback",
      OPENCLAW_OIDC_ADMIN_GROUP: "ops:admin",
    });
    expect(validateOidcAuthConfig(config!)).toBeUndefined();
    const redacted = redactOidcConfigForApi(config);
    expect(redacted.clientSecret).toBe("********");
    expect(JSON.stringify(redacted)).not.toContain("super-secret-value");

    expect(sanitizeReturnTo("/chat?id=1")).toBe("/chat?id=1");
    expect(sanitizeReturnTo("https://evil.example.com")).toBe("/");
    expect(sanitizeReturnTo("//evil.example.com")).toBe("/");
  });

  it("completes confidential PKCE S256 login, sets Redis-backed session cookie, maps admin group, and logs out", async () => {
    const idp = await startMockOidcProvider({ groups: ["ops:admin", "developers"] });
    const redis = new InMemoryRedisMock();
    setSharedRedisClientForTest(redis);
    try {
      const config = resolveOidcAuthConfig({
        OPENCLAW_OIDC_ISSUER_URL: idp.issuerUrl,
        OPENCLAW_OIDC_CLIENT_ID: "openclaw-client",
        OPENCLAW_OIDC_CLIENT_SECRET: "client-secret-123",
        OPENCLAW_OIDC_REDIRECT_URI: "https://app.example.com/api/auth/oidc/callback",
        OPENCLAW_OIDC_ADMIN_GROUP: "ops:admin",
      })!;

      // 1. Login redirect with PKCE S256
      const loginRes = makeMockRes();
      const handledLogin = await handleOidcAuthHttpRequest(
        {
          url: "/api/auth/oidc/login?returnTo=/settings",
          method: "GET",
          headers: {},
        } as IncomingMessage,
        loginRes.res,
        { config, redis },
      );
      expect(handledLogin).toBe(true);
      expect(loginRes.res.statusCode).toBe(302);
      const authUrl = new URL(loginRes.headers.get("location")!);
      expect(authUrl.searchParams.get("code_challenge_method")).toBe("S256");
      idp.setLastAuthorizeParams(authUrl.searchParams);

      // 2. Callback exchanges code with client_secret_basic & PKCE verifier
      const state = authUrl.searchParams.get("state")!;
      const cbRes = makeMockRes();
      await handleOidcAuthHttpRequest(
        {
          url: `/api/auth/oidc/callback?code=auth-code-1&state=${encodeURIComponent(state)}`,
          method: "GET",
          headers: {},
        } as IncomingMessage,
        cbRes.res,
        { config, redis },
      );
      expect(cbRes.res.statusCode).toBe(302);
      expect(cbRes.headers.get("location")).toBe("/settings");
      expect(idp.getLastTokenAuthHeader()).toBe(
        `Basic ${Buffer.from("openclaw-client:client-secret-123").toString("base64")}`,
      );
      const cookie = cbRes.headers.get("set-cookie")!.split(";")[0]!;
      expect(cookie).toContain("openclaw_oidc_session=");

      // 3. Authenticated /me & request authorization
      const meRes = makeMockRes();
      await handleOidcAuthHttpRequest(
        { url: "/api/auth/oidc/me", method: "GET", headers: { cookie } } as IncomingMessage,
        meRes.res,
        { config, redis },
      );
      expect(meRes.res.statusCode).toBe(200);
      expect(JSON.parse(meRes.getBody())).toEqual({
        authenticated: true,
        user: {
          sub: "user-123",
          user: "operator@example.com",
          role: "admin",
          groups: ["ops:admin", "developers"],
        },
      });

      // 4. Logout clears session in Redis (fail-closed afterward)
      const logoutRes = makeMockRes();
      await handleOidcAuthHttpRequest(
        { url: "/api/auth/oidc/logout", method: "POST", headers: { cookie } } as IncomingMessage,
        logoutRes.res,
        { config, redis },
      );
      expect(logoutRes.res.statusCode).toBe(200);

      const afterLogout = await authorizeOidcGatewayRequest(
        { headers: { cookie } } as IncomingMessage,
        { config, redis },
      );
      expect(afterLogout).toEqual({ ok: false, reason: "oidc_auth_required" });
    } finally {
      await idp.close();
    }
  });

  it("fails closed on forbidden group membership and forged Bearer JWT signatures", async () => {
    const idp = await startMockOidcProvider({ groups: ["guests"] });
    try {
      const config = resolveOidcAuthConfig({
        OPENCLAW_OIDC_ISSUER_URL: idp.issuerUrl,
        OPENCLAW_OIDC_CLIENT_ID: "openclaw-client",
        OPENCLAW_OIDC_CLIENT_SECRET: "client-secret-123",
        OPENCLAW_OIDC_REDIRECT_URI: "https://app.example.com/api/auth/oidc/callback",
        OPENCLAW_OIDC_ADMIN_GROUP: "ops:admin",
        OPENCLAW_OIDC_ALLOWED_GROUPS: "ops:users,ops:admin",
      })!;

      // Valid signature from IdP, but user is only in "guests" -> 403 / oidc_group_forbidden
      const nowSec = Math.floor(Date.now() / 1000);
      const guestJwt = idp.signJwt({
        iss: idp.issuerUrl,
        aud: "openclaw-client",
        sub: "guest-1",
        groups: ["guests"],
        exp: nowSec + 3600,
      });
      const denied = await authorizeOidcGatewayRequest(
        { headers: { authorization: `Bearer ${guestJwt}` } } as IncomingMessage,
        { config },
      );
      expect(denied).toEqual({ ok: false, reason: "oidc_group_forbidden" });

      // Forged signature with rogue RSA key -> fail-closed
      const rogue = generateKeyPairSync("rsa", { modulusLength: 2048 });
      const forgedJwt = idp.signJwt(
        {
          iss: idp.issuerUrl,
          aud: "openclaw-client",
          sub: "attacker",
          groups: ["ops:admin"],
          exp: nowSec + 3600,
        },
        rogue.privateKey,
      );
      const rejected = await authorizeOidcGatewayRequest(
        { headers: { authorization: `Bearer ${forgedJwt}` } } as IncomingMessage,
        { config },
      );
      expect(rejected).toEqual({ ok: false, reason: "oidc_token_invalid" });
    } finally {
      await idp.close();
    }
  });
});
