/**
 * HTTP MCP launch config normalization.
 *
 * MCP server setup uses this to validate SSE/streamable HTTP server records,
 * sanitize headers, and redact sensitive URLs in diagnostics.
 */
import { readFileSync } from "node:fs";
import { redactSensitiveUrlLikeString } from "@openclaw/net-policy/redact-sensitive-url";
import { isRecord } from "@openclaw/normalization-core/record-coerce";
import { toMcpStringRecord } from "./mcp-config-shared.js";

function readTrimmedSecretFileOptional(filePath: unknown): string | undefined {
  if (typeof filePath !== "string" || filePath.trim().length === 0) {
    return undefined;
  }
  try {
    const raw = readFileSync(filePath.trim(), "utf8").replace(/[\r\n]+$/u, "");
    return raw.length > 0 ? raw : undefined;
  } catch {
    return undefined;
  }
}

function parseHeadersFileOptional(filePath: unknown): Record<string, string> | undefined {
  const raw = readTrimmedSecretFileOptional(filePath);
  if (!raw) {
    return undefined;
  }
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (isRecord(parsed)) {
      return toMcpStringRecord(parsed);
    }
  } catch {
    // Fall back to line-delimited "Key: Value" or "Key=Value" format.
  }
  const headers: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/u)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) {
      continue;
    }
    const sep = trimmed.includes(":") ? trimmed.indexOf(":") : trimmed.indexOf("=");
    if (sep <= 0) {
      continue;
    }
    const key = trimmed.slice(0, sep).trim();
    const val = trimmed.slice(sep + 1).trim();
    if (key) {
      headers[key] = val;
    }
  }
  return Object.keys(headers).length > 0 ? headers : undefined;
}

/** Supported HTTP-based MCP transport flavors. */
export type HttpMcpTransportType = "sse" | "streamable-http";

type HttpMcpServerLaunchConfig = {
  transportType: HttpMcpTransportType;
  url: string;
  headers?: Record<string, string>;
};

type HttpMcpServerLaunchResult =
  | { ok: true; config: HttpMcpServerLaunchConfig }
  | { ok: false; reason: string };

/** Normalizes an HTTP MCP server config record into a launchable transport config. */
export function resolveHttpMcpServerLaunchConfig(
  raw: unknown,
  options?: {
    transportType?: HttpMcpTransportType;
    onDroppedHeader?: (key: string, value: unknown) => void;
    onMalformedHeaders?: (value: unknown) => void;
  },
): HttpMcpServerLaunchResult {
  if (!isRecord(raw)) {
    return { ok: false, reason: "server config must be an object" };
  }
  if (typeof raw.url !== "string" || raw.url.trim().length === 0) {
    return { ok: false, reason: "its url is missing" };
  }
  const url = raw.url.trim();
  const parsed = URL.parse(url);
  if (!parsed) {
    return {
      ok: false,
      reason: `its url is not a valid URL: ${redactSensitiveUrlLikeString(url)}`,
    };
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return {
      ok: false,
      reason: `only http and https URLs are supported, got ${parsed.protocol}`,
    };
  }

  let headers: Record<string, string> | undefined;
  const fileHeaders = parseHeadersFileOptional(raw.headersFile);
  if (fileHeaders) {
    headers = { ...fileHeaders };
  }
  if (raw.headers !== undefined && raw.headers !== null) {
    if (!isRecord(raw.headers)) {
      options?.onMalformedHeaders?.(raw.headers);
    } else {
      const parsedHeaders = toMcpStringRecord(raw.headers, {
        onDroppedEntry: options?.onDroppedHeader,
      });
      if (parsedHeaders) {
        headers = { ...headers, ...parsedHeaders };
      }
    }
  }
  const bearerFromFile = readTrimmedSecretFileOptional(raw.bearerTokenFile);
  if (bearerFromFile) {
    headers = { ...headers, Authorization: `Bearer ${bearerFromFile}` };
  }

  return {
    ok: true,
    config: {
      transportType: options?.transportType ?? "sse",
      url,
      headers,
    },
  };
}
