import fs from "node:fs";
import path from "node:path";
import { parseBooleanValue } from "../utils/boolean.js";

const MAX_ENV_SECRET_FILE_BYTES = 64 * 1024;
const DEFAULT_SECRET_FILE_ROOTS = ["/run/secrets"];

const NON_SECRET_FILE_ENV_VARS = new Set([
  "AWS_CONFIG_FILE",
  "AWS_SHARED_CREDENTIALS_FILE",
  "AWS_WEB_IDENTITY_TOKEN_FILE",
  "DOCKER_CONFIG_FILE",
  "GIT_INDEX_FILE",
  "GOOGLE_APPLICATION_CREDENTIALS_FILE",
  "GOOGLE_CHAT_SERVICE_ACCOUNT_FILE",
  "HOMEBREW_BREW_FILE",
  "KUBECONFIG_FILE",
  "NODE_EXTRA_CA_CERTS_FILE",
  "OPENCLAW_PROXY_CA_FILE",
  "OPENCLAW_VITEST_EXTRA_EXCLUDE_FILE",
  "OPENCLAW_VITEST_INCLUDE_FILE",
  "PIP_CONFIG_FILE",
  "SSL_CERT_FILE",
]);

const SECRET_ENV_BASE_RE =
  /(?:^|_)(?:TOKEN|SECRET|PASSWORD|PASS|API_KEY|ACCESS_KEY|SECRET_KEY|PRIVATE_KEY|DSN|AUTH_HEADER|HEADERS|CREDENTIALS)$/u;

function parseList(raw: string | undefined): Set<string> {
  if (!raw?.trim()) {
    return new Set();
  }
  return new Set(
    raw
      .split(/[\s,]+/u)
      .map((entry) => entry.trim())
      .filter(Boolean),
  );
}

function isInsideSecretRoot(filePath: string, roots: readonly string[]): boolean {
  const resolved = path.resolve(filePath);
  for (const root of roots) {
    const resolvedRoot = path.resolve(root);
    if (resolved === resolvedRoot) {
      continue;
    }
    const rel = path.relative(resolvedRoot, resolved);
    if (rel && !rel.startsWith("..") && !path.isAbsolute(rel)) {
      return true;
    }
  }
  return false;
}

function readEnvSecretFileSync(filePath: string, envVarName: string): string {
  const trimmedPath = filePath.trim();
  if (!trimmedPath) {
    throw new Error(`Environment secret file variable ${envVarName} is empty`);
  }
  let stat: fs.Stats;
  try {
    stat = fs.statSync(trimmedPath);
  } catch (error) {
    const code = (error as NodeJS.ErrnoException)?.code ?? "ERR";
    throw new Error(`Failed to read secret file for ${envVarName} (${code})`);
  }
  if (!stat.isFile()) {
    throw new Error(`Secret file path for ${envVarName} is not a regular file`);
  }
  if (stat.size > MAX_ENV_SECRET_FILE_BYTES) {
    throw new Error(
      `Secret file for ${envVarName} exceeds ${MAX_ENV_SECRET_FILE_BYTES} bytes limit`,
    );
  }
  let raw: string;
  try {
    raw = fs.readFileSync(trimmedPath, "utf8");
  } catch (error) {
    const code = (error as NodeJS.ErrnoException)?.code ?? "ERR";
    throw new Error(`Failed to read secret file for ${envVarName} (${code})`);
  }
  return raw.replace(/[\r\n]+$/u, "");
}

/**
 * Resolves an environment variable with Docker/Swarm secret `<NAME>_FILE` precedence.
 * When `<NAME>_FILE` is set and non-empty, reads and trims trailing newlines from that file.
 */
export function getEnvOrFile(
  name: string,
  env: NodeJS.ProcessEnv = process.env,
): string | undefined {
  const fileKey = `${name}_FILE`;
  const filePath = env[fileKey];
  if (typeof filePath === "string" && filePath.trim().length > 0) {
    return readEnvSecretFileSync(filePath, fileKey);
  }
  const direct = env[name];
  return typeof direct === "string" ? direct : undefined;
}

/** Parses a boolean environment variable (supporting `<NAME>_FILE`). */
export function getEnvBool(
  name: string,
  defaultValue = false,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  const value = getEnvOrFile(name, env);
  if (value === undefined || value.trim().length === 0) {
    return defaultValue;
  }
  return parseBooleanValue(value) ?? defaultValue;
}

/** Parses an integer environment variable (supporting `<NAME>_FILE`). */
export function getEnvInt(
  name: string,
  defaultValue?: number,
  env: NodeJS.ProcessEnv = process.env,
): number | undefined {
  const value = getEnvOrFile(name, env);
  if (value === undefined || value.trim().length === 0) {
    return defaultValue;
  }
  const parsed = Number.parseInt(value.trim(), 10);
  return Number.isFinite(parsed) ? parsed : defaultValue;
}

function shouldAutoHydrateEnvFileVar(
  fileKey: string,
  baseKey: string,
  filePath: string,
  explicitVars: ReadonlySet<string>,
  secretRoots: readonly string[],
): boolean {
  if (NON_SECRET_FILE_ENV_VARS.has(fileKey)) {
    return false;
  }
  if (explicitVars.has(fileKey) || explicitVars.has(baseKey)) {
    return true;
  }
  if (isInsideSecretRoot(filePath, secretRoots)) {
    return true;
  }
  return SECRET_ENV_BASE_RE.test(baseKey);
}

/**
 * Hydrates eligible `<NAME>_FILE` environment variables into `env[<NAME>]` at startup.
 * `<NAME>_FILE` takes precedence over `env[<NAME>]` (standard Docker Swarm / K8s secret pattern).
 * Non-secret `*_FILE` vars (e.g. `SSL_CERT_FILE`, `AWS_CONFIG_FILE`) are never hydrated.
 */
export function hydrateEnvSecretsFromFiles(env: NodeJS.ProcessEnv = process.env): string[] {
  const explicitVars = parseList(env.OPENCLAW_SECRET_FILE_VARS);
  const customRoots = parseList(env.OPENCLAW_SECRET_FILE_DIRS);
  const secretRoots =
    customRoots.size > 0
      ? [...DEFAULT_SECRET_FILE_ROOTS, ...customRoots]
      : DEFAULT_SECRET_FILE_ROOTS;

  const hydrated: string[] = [];
  for (const [key, value] of Object.entries(env)) {
    if (!key.endsWith("_FILE") || key.length <= 5) {
      continue;
    }
    if (typeof value !== "string" || value.trim().length === 0) {
      continue;
    }
    const baseKey = key.slice(0, -5);
    if (!shouldAutoHydrateEnvFileVar(key, baseKey, value, explicitVars, secretRoots)) {
      continue;
    }
    env[baseKey] = readEnvSecretFileSync(value, key);
    hydrated.push(baseKey);
  }
  return hydrated;
}
