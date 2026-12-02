import { getEnvBool, getEnvOrFile } from "../infra/env-secret-files.js";
import { createSubsystemLogger } from "../logging/subsystem.js";
import { createS3Backend, type S3StorageSettings } from "./s3.js";
import type { StorageBackend } from "./types.js";

const log = createSubsystemLogger("storage/s3");

let cachedSignature: string | undefined;
let cachedBackend: StorageBackend | undefined;

export function resolveEnvS3Settings(
  env: NodeJS.ProcessEnv = process.env,
): S3StorageSettings | undefined {
  const endpoint = getEnvOrFile("OPENCLAW_S3_ENDPOINT", env)?.trim();
  const bucket = getEnvOrFile("OPENCLAW_S3_BUCKET", env)?.trim();
  if (!endpoint || !bucket) {
    return undefined;
  }
  const accessKeyId = getEnvOrFile("OPENCLAW_S3_ACCESS_KEY_ID", env)?.trim();
  const secretAccessKey = getEnvOrFile("OPENCLAW_S3_SECRET_ACCESS_KEY", env)?.trim();
  if (!accessKeyId || !secretAccessKey) {
    return undefined;
  }
  const sessionToken = getEnvOrFile("OPENCLAW_S3_SESSION_TOKEN", env)?.trim();
  return {
    endpoint,
    bucket,
    region: getEnvOrFile("OPENCLAW_S3_REGION", env)?.trim() || "us-east-1",
    prefix: (getEnvOrFile("OPENCLAW_S3_PREFIX", env)?.trim() ?? "").replace(/^\/+|\/+$/gu, ""),
    forcePathStyle: getEnvBool("OPENCLAW_S3_FORCE_PATH_STYLE", true, env),
    accessKeyId,
    secretAccessKey,
    ...(sessionToken ? { sessionToken } : {}),
  };
}

export function getEnvS3Backend(
  env: NodeJS.ProcessEnv = process.env,
  fetchImpl?: typeof fetch,
): StorageBackend | undefined {
  const settings = resolveEnvS3Settings(env);
  if (!settings) {
    return undefined;
  }
  if (fetchImpl) {
    return createS3Backend(settings, fetchImpl);
  }
  const signature = `${settings.endpoint}|${settings.bucket}|${settings.region}|${settings.prefix}|${settings.forcePathStyle}`;
  if (cachedBackend && cachedSignature === signature) {
    return cachedBackend;
  }
  cachedSignature = signature;
  cachedBackend = createS3Backend(settings);
  return cachedBackend;
}

export function resetEnvS3BackendForTest(): void {
  cachedSignature = undefined;
  cachedBackend = undefined;
}

async function* bufferToIterable(buffer: Buffer): AsyncIterable<Uint8Array> {
  yield buffer;
}

export async function putBufferToEnvS3(
  key: string,
  buffer: Buffer,
  options: { env?: NodeJS.ProcessEnv; failOpen?: boolean; fetchImpl?: typeof fetch } = {},
): Promise<boolean> {
  const backend = getEnvS3Backend(options.env, options.fetchImpl);
  if (!backend) {
    return false;
  }
  const failOpen = options.failOpen ?? !getEnvBool("OPENCLAW_S3_REQUIRED", false, options.env);
  try {
    await backend.putObject(key, bufferToIterable(buffer), { sizeBytes: buffer.byteLength });
    return true;
  } catch (error) {
    if (failOpen) {
      log.warn("S3 putObject failed (failing open)", {
        key,
        error: error instanceof Error ? error.message : String(error),
      });
      return false;
    }
    throw error;
  }
}

export async function getBufferFromEnvS3(
  key: string,
  options: {
    env?: NodeJS.ProcessEnv;
    maxBytes?: number;
    failOpen?: boolean;
    fetchImpl?: typeof fetch;
  } = {},
): Promise<Buffer | undefined> {
  const backend = getEnvS3Backend(options.env, options.fetchImpl);
  if (!backend) {
    return undefined;
  }
  const failOpen = options.failOpen ?? true;
  try {
    const stream = await backend.getObject(key);
    if (!stream) {
      return undefined;
    }
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of stream) {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      total += buf.byteLength;
      if (options.maxBytes !== undefined && total > options.maxBytes) {
        throw new Error(`S3 object "${key}" exceeds ${options.maxBytes} bytes limit`);
      }
      chunks.push(buf);
    }
    return Buffer.concat(chunks);
  } catch (error) {
    if (failOpen) {
      log.warn("S3 getObject failed (failing open)", {
        key,
        error: error instanceof Error ? error.message : String(error),
      });
      return undefined;
    }
    throw error;
  }
}

export async function deleteFromEnvS3(
  key: string,
  options: { env?: NodeJS.ProcessEnv; failOpen?: boolean; fetchImpl?: typeof fetch } = {},
): Promise<boolean> {
  const backend = getEnvS3Backend(options.env, options.fetchImpl);
  if (!backend) {
    return false;
  }
  const failOpen = options.failOpen ?? true;
  try {
    await backend.deleteObject(key);
    return true;
  } catch (error) {
    if (failOpen) {
      log.warn("S3 deleteObject failed (failing open)", {
        key,
        error: error instanceof Error ? error.message : String(error),
      });
      return false;
    }
    throw error;
  }
}
