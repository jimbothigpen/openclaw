import {
  createPublicKey,
  verify as cryptoVerify,
  type KeyObject,
  type webcrypto,
} from "node:crypto";

type JsonWebKey = webcrypto.JsonWebKey;

export type OidcDiscoveryDocument = Readonly<{
  issuer: string;
  authorization_endpoint: string;
  token_endpoint: string;
  jwks_uri: string;
  userinfo_endpoint?: string;
  end_session_endpoint?: string;
}>;

export type VerifiedOidcClaims = Readonly<{
  sub: string;
  iss: string;
  aud: string | string[];
  exp: number;
  iat?: number;
  nonce?: string;
  email?: string;
  name?: string;
  preferred_username?: string;
  [key: string]: unknown;
}>;

const DISCOVERY_TTL_MS = 10 * 60_000;
const JWKS_TTL_MS = 10 * 60_000;
const JWKS_MIN_REFETCH_MS = 30_000;
const CLOCK_SKEW_SEC = 60;

type DiscoveryCacheEntry = { doc: OidcDiscoveryDocument; fetchedAt: number };
type JwksCacheEntry = {
  keys: Array<JsonWebKey & { kid?: string; alg?: string }>;
  fetchedAt: number;
};

const discoveryCache = new Map<string, DiscoveryCacheEntry>();
const jwksCache = new Map<string, JwksCacheEntry>();

export function clearOidcJwksCacheForTest(): void {
  discoveryCache.clear();
  jwksCache.clear();
}

function decodeBase64UrlJson<T>(segment: string): T {
  const normalized = segment.replaceAll("-", "+").replaceAll("_", "/");
  const padded = normalized + "=".repeat((4 - (normalized.length % 4)) % 4);
  return JSON.parse(Buffer.from(padded, "base64").toString("utf8")) as T;
}

function decodeBase64UrlBuffer(segment: string): Buffer {
  const normalized = segment.replaceAll("-", "+").replaceAll("_", "/");
  const padded = normalized + "=".repeat((4 - (normalized.length % 4)) % 4);
  return Buffer.from(padded, "base64");
}

function algToDigest(alg: string): { digest: string; dsaEncoding?: "ieee-p1363" } | undefined {
  switch (alg) {
    case "RS256":
      return { digest: "RSA-SHA256" };
    case "RS384":
      return { digest: "RSA-SHA384" };
    case "RS512":
      return { digest: "RSA-SHA512" };
    case "ES256":
      return { digest: "SHA256", dsaEncoding: "ieee-p1363" };
    case "ES384":
      return { digest: "SHA384", dsaEncoding: "ieee-p1363" };
    case "ES512":
      return { digest: "SHA512", dsaEncoding: "ieee-p1363" };
    default:
      return undefined;
  }
}

export async function fetchOidcDiscovery(
  issuerUrl: string,
  fetchImpl: typeof fetch = fetch,
): Promise<OidcDiscoveryDocument> {
  const normalized = issuerUrl.replace(/\/+$/u, "");
  const cached = discoveryCache.get(normalized);
  if (cached && Date.now() - cached.fetchedAt < DISCOVERY_TTL_MS) {
    return cached.doc;
  }
  const response = await fetchImpl(`${normalized}/.well-known/openid-configuration`, {
    headers: { accept: "application/json" },
  });
  if (!response.ok) {
    throw new Error(`OIDC discovery failed (HTTP ${response.status})`);
  }
  const doc = (await response.json()) as Partial<OidcDiscoveryDocument>;
  if (!doc.issuer || !doc.authorization_endpoint || !doc.token_endpoint || !doc.jwks_uri) {
    throw new Error("OIDC discovery document is missing required endpoints");
  }
  const validated = Object.freeze(doc as OidcDiscoveryDocument);
  discoveryCache.set(normalized, { doc: validated, fetchedAt: Date.now() });
  return validated;
}

async function fetchJwksKeys(
  jwksUri: string,
  forceRefresh: boolean,
  fetchImpl: typeof fetch = fetch,
): Promise<Array<JsonWebKey & { kid?: string; alg?: string }>> {
  const cached = jwksCache.get(jwksUri);
  const now = Date.now();
  if (cached) {
    if (!forceRefresh && now - cached.fetchedAt < JWKS_TTL_MS) {
      return cached.keys;
    }
    if (forceRefresh && now - cached.fetchedAt < JWKS_MIN_REFETCH_MS) {
      return cached.keys;
    }
  }
  const response = await fetchImpl(jwksUri, { headers: { accept: "application/json" } });
  if (!response.ok) {
    throw new Error(`OIDC JWKS fetch failed (HTTP ${response.status})`);
  }
  const body = (await response.json()) as {
    keys?: Array<JsonWebKey & { kid?: string; alg?: string }>;
  };
  if (!Array.isArray(body.keys) || body.keys.length === 0) {
    throw new Error("OIDC JWKS contains no signing keys");
  }
  jwksCache.set(jwksUri, { keys: body.keys, fetchedAt: now });
  return body.keys;
}

function selectVerificationKeys(
  keys: Array<JsonWebKey & { kid?: string; alg?: string }>,
  kid: string | undefined,
): KeyObject[] {
  const matching = kid ? keys.filter((k) => k.kid === kid) : keys;
  const out: KeyObject[] = [];
  for (const jwk of matching) {
    try {
      out.push(createPublicKey({ key: jwk, format: "jwk" }));
    } catch {
      // Skip unsupported JWK entries.
    }
  }
  return out;
}

/**
 * Verifies an OIDC JWT (ID token or Bearer access token) against the issuer's JWKS.
 * Strictly fail-closed: rejects invalid signatures, unsupported algs, wrong issuer/audience,
 * expired tokens, and nonce mismatches.
 */
export async function verifyOidcJwt(params: {
  token: string;
  issuerUrl: string;
  expectedAudience: string;
  expectedNonce?: string;
  fetchImpl?: typeof fetch;
}): Promise<VerifiedOidcClaims> {
  const parts = params.token.split(".");
  if (parts.length !== 3) {
    throw new Error("Malformed JWT");
  }
  const [headerSeg, payloadSeg, sigSeg] = parts as [string, string, string];
  const header = decodeBase64UrlJson<{ alg?: string; kid?: string }>(headerSeg);
  const algSpec = header.alg ? algToDigest(header.alg) : undefined;
  if (!algSpec) {
    throw new Error(`Unsupported JWT signing algorithm: ${header.alg ?? "none"}`);
  }

  const discovery = await fetchOidcDiscovery(params.issuerUrl, params.fetchImpl);
  let keys = await fetchJwksKeys(discovery.jwks_uri, false, params.fetchImpl);
  let publicKeys = selectVerificationKeys(keys, header.kid);
  if (publicKeys.length === 0 && header.kid) {
    keys = await fetchJwksKeys(discovery.jwks_uri, true, params.fetchImpl);
    publicKeys = selectVerificationKeys(keys, header.kid);
  }
  if (publicKeys.length === 0) {
    throw new Error("No matching OIDC signing key found in JWKS");
  }

  const signingInput = Buffer.from(`${headerSeg}.${payloadSeg}`, "utf8");
  const signature = decodeBase64UrlBuffer(sigSeg);
  const validSig = publicKeys.some((keyObj) =>
    algSpec.dsaEncoding
      ? cryptoVerify(
          algSpec.digest,
          signingInput,
          { key: keyObj, dsaEncoding: algSpec.dsaEncoding },
          signature,
        )
      : cryptoVerify(algSpec.digest, signingInput, keyObj, signature),
  );
  if (!validSig) {
    throw new Error("Invalid JWT signature");
  }

  const claims = decodeBase64UrlJson<VerifiedOidcClaims>(payloadSeg);
  const normalizedExpectedIssuer = discovery.issuer.replace(/\/+$/u, "");
  const normalizedTokenIssuer =
    typeof claims.iss === "string" ? claims.iss.replace(/\/+$/u, "") : "";
  if (normalizedTokenIssuer !== normalizedExpectedIssuer) {
    throw new Error("JWT issuer mismatch");
  }

  const audList = Array.isArray(claims.aud)
    ? claims.aud
    : typeof claims.aud === "string"
      ? [claims.aud]
      : [];
  if (!audList.includes(params.expectedAudience)) {
    throw new Error("JWT audience mismatch");
  }

  const nowSec = Math.floor(Date.now() / 1000);
  if (typeof claims.exp !== "number" || claims.exp + CLOCK_SKEW_SEC < nowSec) {
    throw new Error("JWT is expired");
  }
  if (typeof claims.nbf === "number" && claims.nbf - CLOCK_SKEW_SEC > nowSec) {
    throw new Error("JWT is not yet valid");
  }
  if (typeof claims.sub !== "string" || !claims.sub.trim()) {
    throw new Error("JWT missing subject claim");
  }
  if (params.expectedNonce !== undefined && claims.nonce !== params.expectedNonce) {
    throw new Error("JWT nonce mismatch");
  }

  return claims;
}
