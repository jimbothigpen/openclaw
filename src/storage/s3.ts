import { createHash, createHmac } from "node:crypto";
import type {
  StorageBackend,
  StorageObjectInfo,
  StorageProvider,
  StorageProviderOpenParams,
} from "./types.js";

export type S3StorageSettings = Readonly<{
  endpoint: string;
  region: string;
  bucket: string;
  prefix: string;
  forcePathStyle: boolean;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
}>;

const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

function sha256Hex(data: Uint8Array | string): string {
  return createHash("sha256").update(data).digest("hex");
}

function hmacSha256(key: Buffer | string, data: string): Buffer {
  return createHmac("sha256", key).update(data).digest();
}

function encodeRfc3986(value: string): string {
  return encodeURIComponent(value).replace(
    /[!'()*]/gu,
    (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function encodeS3Path(rawPath: string): string {
  return rawPath
    .split("/")
    .map((segment) => encodeRfc3986(segment))
    .join("/");
}

function formatAmzDates(now: Date): { amzDate: string; dateStamp: string } {
  const iso = now
    .toISOString()
    .replace(/[-:]/gu, "")
    .replace(/\.\d{3}Z$/u, "Z");
  return { amzDate: iso, dateStamp: iso.slice(0, 8) };
}

function normalizePrefix(raw: unknown): string {
  if (typeof raw !== "string") {
    return "";
  }
  return raw.trim().replace(/^\/+|\/+$/gu, "");
}

function parseBoolSetting(raw: unknown, fallback: boolean): boolean {
  if (typeof raw === "boolean") {
    return raw;
  }
  if (typeof raw === "string") {
    const lower = raw.trim().toLowerCase();
    if (lower === "true" || lower === "1") {
      return true;
    }
    if (lower === "false" || lower === "0") {
      return false;
    }
  }
  return fallback;
}

export function validateS3StorageSettings(
  settings: Readonly<Record<string, unknown>>,
): string | undefined {
  const endpoint = typeof settings.endpoint === "string" ? settings.endpoint.trim() : "";
  if (!endpoint) {
    return 'S3 storage requires "endpoint" (e.g. "https://s3.example.com").';
  }
  try {
    const parsed = new URL(endpoint);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      return 'S3 "endpoint" must use http:// or https://.';
    }
  } catch {
    return 'S3 "endpoint" must be a valid URL.';
  }
  const bucket = typeof settings.bucket === "string" ? settings.bucket.trim() : "";
  if (!bucket || !/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u.test(bucket)) {
    return 'S3 storage requires a valid lowercase "bucket" name.';
  }
  if (
    settings.region !== undefined &&
    (typeof settings.region !== "string" || !settings.region.trim())
  ) {
    return 'S3 "region" must be a non-empty string when set.';
  }
  return undefined;
}

export function describeS3Target(settings: Readonly<Record<string, unknown>>): string | undefined {
  const bucket = typeof settings.bucket === "string" ? settings.bucket.trim() : "";
  if (!bucket) {
    return undefined;
  }
  const prefix = normalizePrefix(settings.prefix);
  return prefix ? `s3://${bucket}/${prefix}` : `s3://${bucket}`;
}

function decodeXmlEntities(text: string): string {
  return text
    .replaceAll("&amp;", "&")
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&quot;", '"')
    .replaceAll("&apos;", "'");
}

function parseListObjectsV2Xml(xml: string): {
  items: StorageObjectInfo[];
  isTruncated: boolean;
  nextContinuationToken?: string;
} {
  const items: StorageObjectInfo[] = [];
  const contentsRe = /<Contents>([\s\S]*?)<\/Contents>/gu;
  for (const match of xml.matchAll(contentsRe)) {
    const block = match[1] ?? "";
    const keyMatch = /<Key>([\s\S]*?)<\/Key>/u.exec(block);
    if (!keyMatch) {
      continue;
    }
    const sizeMatch = /<Size>(\d+)<\/Size>/u.exec(block);
    const modifiedMatch = /<LastModified>([^<]+)<\/LastModified>/u.exec(block);
    const modifiedAt = modifiedMatch ? Date.parse(modifiedMatch[1]!) : undefined;
    items.push({
      key: decodeXmlEntities(keyMatch[1]!),
      sizeBytes: sizeMatch ? Number.parseInt(sizeMatch[1]!, 10) : 0,
      ...(modifiedAt !== undefined && Number.isFinite(modifiedAt) ? { modifiedAt } : {}),
    });
  }
  const isTruncated = /<IsTruncated>\s*true\s*<\/IsTruncated>/iu.test(xml);
  const tokenMatch = /<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/u.exec(xml);
  return {
    items,
    isTruncated,
    nextContinuationToken: tokenMatch ? decodeXmlEntities(tokenMatch[1]!) : undefined,
  };
}

async function collectBytes(body: AsyncIterable<Uint8Array>): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of body) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

export function createS3Backend(
  settings: S3StorageSettings,
  fetchImpl: typeof fetch = fetch,
): StorageBackend {
  const baseUrl = new URL(settings.endpoint.replace(/\/+$/u, ""));
  const namespace = settings.prefix ? `${settings.prefix}/` : "";
  const displayTarget = settings.prefix
    ? `s3://${settings.bucket}/${settings.prefix}`
    : `s3://${settings.bucket}`;

  const fullKeyFor = (key: string): string => {
    const cleaned = key.replace(/^\/+/u, "");
    const joined = `${namespace}${cleaned}`;
    if (Buffer.byteLength(joined) > 1024) {
      throw new Error("S3 object key exceeds 1024 bytes");
    }
    return joined;
  };

  const buildRequestUrl = (
    objectKey: string | undefined,
    query: Record<string, string | undefined> = {},
  ): { url: URL; canonicalUri: string; canonicalQuery: string; hostHeader: string } => {
    const url = new URL(baseUrl.toString());
    const basePath = baseUrl.pathname.replace(/\/+$/u, "");
    let rawPath: string;
    if (settings.forcePathStyle) {
      rawPath =
        objectKey !== undefined
          ? `${basePath}/${settings.bucket}/${objectKey}`
          : `${basePath}/${settings.bucket}`;
    } else {
      url.hostname = `${settings.bucket}.${baseUrl.hostname}`;
      rawPath = objectKey !== undefined ? `${basePath}/${objectKey}` : `${basePath}/`;
    }
    const canonicalUri = encodeS3Path(rawPath) || "/";
    url.pathname = canonicalUri;

    const entries = Object.entries(query)
      .filter((entry): entry is [string, string] => entry[1] !== undefined)
      .toSorted(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const canonicalQuery = entries
      .map(([k, v]) => `${encodeRfc3986(k)}=${encodeRfc3986(v)}`)
      .join("&");
    url.search = canonicalQuery ? `?${canonicalQuery}` : "";

    const isDefaultPort =
      !url.port ||
      (url.protocol === "http:" && url.port === "80") ||
      (url.protocol === "https:" && url.port === "443");
    const hostHeader = isDefaultPort ? url.hostname : `${url.hostname}:${url.port}`;
    return { url, canonicalUri, canonicalQuery, hostHeader };
  };

  const signedFetch = async (params: {
    method: "GET" | "HEAD" | "PUT" | "DELETE";
    objectKey?: string;
    query?: Record<string, string | undefined>;
    body?: Uint8Array;
    extraHeaders?: Record<string, string>;
    signal?: AbortSignal;
  }): Promise<Response> => {
    const { url, canonicalUri, canonicalQuery, hostHeader } = buildRequestUrl(
      params.objectKey,
      params.query,
    );
    const payloadHash = params.body ? sha256Hex(params.body) : EMPTY_SHA256;
    const { amzDate, dateStamp } = formatAmzDates(new Date());

    const headersMap = new Map<string, string>();
    headersMap.set("host", hostHeader);
    headersMap.set("x-amz-content-sha256", payloadHash);
    headersMap.set("x-amz-date", amzDate);
    if (settings.sessionToken) {
      headersMap.set("x-amz-security-token", settings.sessionToken);
    }
    for (const [k, v] of Object.entries(params.extraHeaders ?? {})) {
      headersMap.set(k.toLowerCase(), v.trim());
    }

    const sortedHeaderKeys = [...headersMap.keys()].toSorted();
    const canonicalHeaders = sortedHeaderKeys
      .map((key) => `${key}:${headersMap.get(key)!}\n`)
      .join("");
    const signedHeaders = sortedHeaderKeys.join(";");
    const canonicalRequest = [
      params.method,
      canonicalUri,
      canonicalQuery,
      canonicalHeaders,
      signedHeaders,
      payloadHash,
    ].join("\n");

    const credentialScope = `${dateStamp}/${settings.region}/s3/aws4_request`;
    const stringToSign = [
      "AWS4-HMAC-SHA256",
      amzDate,
      credentialScope,
      sha256Hex(canonicalRequest),
    ].join("\n");

    const kDate = hmacSha256(`AWS4${settings.secretAccessKey}`, dateStamp);
    const kRegion = hmacSha256(kDate, settings.region);
    const kService = hmacSha256(kRegion, "s3");
    const kSigning = hmacSha256(kService, "aws4_request");
    const signature = createHmac("sha256", kSigning).update(stringToSign).digest("hex");

    const fetchHeaders: Record<string, string> = {};
    for (const [k, v] of headersMap) {
      if (k !== "host") {
        fetchHeaders[k] = v;
      }
    }
    fetchHeaders.authorization = `AWS4-HMAC-SHA256 Credential=${settings.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;

    return fetchImpl(url.toString(), {
      method: params.method,
      headers: fetchHeaders,
      body: params.body ? Buffer.from(params.body) : undefined,
      signal: params.signal,
    });
  };

  return {
    displayTarget,
    async probe(opts) {
      const response = await signedFetch({ method: "HEAD", signal: opts?.signal });
      if (!response.ok) {
        throw new Error(
          `S3 probe failed for bucket "${settings.bucket}" (HTTP ${response.status})`,
        );
      }
      return {};
    },
    async putObject(key, body, opts) {
      const buffer = await collectBytes(body);
      if (opts.sizeBytes !== undefined && opts.sizeBytes !== buffer.byteLength) {
        throw new Error(
          `S3 putObject size mismatch for "${key}": expected ${opts.sizeBytes}, got ${buffer.byteLength}`,
        );
      }
      const response = await signedFetch({
        method: "PUT",
        objectKey: fullKeyFor(key),
        body: buffer,
        extraHeaders: {
          "content-length": String(buffer.byteLength),
          "if-none-match": "*",
        },
        signal: opts.signal,
      });
      if (response.status === 409 || response.status === 412) {
        throw new Error(`S3 object already exists for key "${key}"`);
      }
      if (!response.ok) {
        throw new Error(`S3 putObject failed for "${key}" (HTTP ${response.status})`);
      }
      return { sizeBytes: buffer.byteLength };
    },
    async getObject(key, opts) {
      const response = await signedFetch({
        method: "GET",
        objectKey: fullKeyFor(key),
        signal: opts?.signal,
      });
      if (response.status === 404) {
        return undefined;
      }
      if (!response.ok || !response.body) {
        throw new Error(`S3 getObject failed for "${key}" (HTTP ${response.status})`);
      }
      const reader = response.body.getReader();
      return (async function* () {
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) {
              return;
            }
            if (value) {
              yield value;
            }
          }
        } finally {
          reader.releaseLock();
        }
      })();
    },
    async statObject(key, opts) {
      const response = await signedFetch({
        method: "HEAD",
        objectKey: fullKeyFor(key),
        signal: opts?.signal,
      });
      if (response.status === 404) {
        return undefined;
      }
      if (!response.ok) {
        throw new Error(`S3 statObject failed for "${key}" (HTTP ${response.status})`);
      }
      const sizeHeader = response.headers.get("content-length");
      const lastModifiedHeader = response.headers.get("last-modified");
      const modifiedAt = lastModifiedHeader ? Date.parse(lastModifiedHeader) : undefined;
      return {
        key,
        sizeBytes: sizeHeader ? Number.parseInt(sizeHeader, 10) : 0,
        ...(modifiedAt !== undefined && Number.isFinite(modifiedAt) ? { modifiedAt } : {}),
      };
    },
    async *listObjects(prefix, opts) {
      const fullPrefix = fullKeyFor(prefix);
      let continuationToken: string | undefined;
      while (true) {
        const response = await signedFetch({
          method: "GET",
          query: {
            "list-type": "2",
            prefix: fullPrefix,
            "continuation-token": continuationToken,
          },
          signal: opts?.signal,
        });
        if (!response.ok) {
          throw new Error(`S3 listObjects failed (HTTP ${response.status})`);
        }
        const xml = await response.text();
        const parsed = parseListObjectsV2Xml(xml);
        for (const item of parsed.items) {
          const strippedKey =
            namespace && item.key.startsWith(namespace)
              ? item.key.slice(namespace.length)
              : item.key;
          yield { ...item, key: strippedKey };
        }
        if (!parsed.isTruncated || !parsed.nextContinuationToken) {
          return;
        }
        continuationToken = parsed.nextContinuationToken;
      }
    },
    async deleteObject(key, opts) {
      const response = await signedFetch({
        method: "DELETE",
        objectKey: fullKeyFor(key),
        signal: opts?.signal,
      });
      if (response.status === 404) {
        return;
      }
      if (!response.ok) {
        throw new Error(`S3 deleteObject failed for "${key}" (HTTP ${response.status})`);
      }
    },
  };
}

/** Built-in generic S3-compatible StorageProvider (Ceph RGW, MinIO, AWS S3, etc.). */
export const s3StorageProvider: StorageProvider = {
  id: "s3",
  label: "S3-Compatible Object Storage",
  validateSettings: validateS3StorageSettings,
  describeTarget: describeS3Target,
  async open(params: StorageProviderOpenParams): Promise<StorageBackend> {
    const validationError = validateS3StorageSettings(params.settings);
    if (validationError) {
      throw new Error(validationError);
    }
    const accessKeyId = await params.resolveSecret(params.settings.accessKeyId);
    const secretAccessKey = await params.resolveSecret(params.settings.secretAccessKey);
    const sessionToken =
      params.settings.sessionToken !== undefined
        ? await params.resolveSecret(params.settings.sessionToken)
        : undefined;
    if (!accessKeyId?.trim() || !secretAccessKey?.trim()) {
      throw new Error("S3 storage requires non-empty accessKeyId and secretAccessKey");
    }
    return createS3Backend({
      endpoint: String(params.settings.endpoint).trim(),
      region:
        typeof params.settings.region === "string" && params.settings.region.trim()
          ? params.settings.region.trim()
          : "us-east-1",
      bucket: String(params.settings.bucket).trim(),
      prefix: normalizePrefix(params.settings.prefix),
      forcePathStyle: parseBoolSetting(params.settings.forcePathStyle, true),
      accessKeyId: accessKeyId.trim(),
      secretAccessKey: secretAccessKey.trim(),
      ...(sessionToken?.trim() ? { sessionToken: sessionToken.trim() } : {}),
    });
  },
};
