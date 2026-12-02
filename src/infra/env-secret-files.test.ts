import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  getEnvBool,
  getEnvInt,
  getEnvOrFile,
  hydrateEnvSecretsFromFiles,
} from "./env-secret-files.js";

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-env-secret-files-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }
});

describe("env-secret-files", () => {
  it("resolves *_FILE with precedence over direct env values and strips trailing newlines", () => {
    const dir = makeTempDir();
    const secretFile = path.join(dir, "gateway-token");
    fs.writeFileSync(secretFile, "from-secret-file\r\n\n", "utf8");

    const env: NodeJS.ProcessEnv = {
      OPENCLAW_GATEWAY_TOKEN: "direct-value",
      OPENCLAW_GATEWAY_TOKEN_FILE: secretFile,
    };

    expect(getEnvOrFile("OPENCLAW_GATEWAY_TOKEN", env)).toBe("from-secret-file");
    expect(getEnvOrFile("UNSET_VAR", env)).toBeUndefined();
  });

  it("parses boolean and integer env vars from direct values or *_FILE", () => {
    const dir = makeTempDir();
    const boolFile = path.join(dir, "flag");
    const intFile = path.join(dir, "port");
    fs.writeFileSync(boolFile, "true\n", "utf8");
    fs.writeFileSync(intFile, "5432\n", "utf8");

    const env: NodeJS.ProcessEnv = {
      FEATURE_ENABLED_FILE: boolFile,
      DB_PORT_FILE: intFile,
      INVALID_INT: "not-a-number",
    };

    expect(getEnvBool("FEATURE_ENABLED", false, env)).toBe(true);
    expect(getEnvBool("MISSING_FLAG", true, env)).toBe(true);
    expect(getEnvInt("DB_PORT", 0, env)).toBe(5432);
    expect(getEnvInt("INVALID_INT", 18789, env)).toBe(18789);
  });

  it("hydrates secret-named *_FILE vars and configured secret dirs while skipping non-secret *_FILE vars", () => {
    const dir = makeTempDir();
    const secretsRoot = path.join(dir, "secrets");
    fs.mkdirSync(secretsRoot);

    const tokenFile = path.join(dir, "bot.token");
    const customSecretFile = path.join(secretsRoot, "custom_endpoint");
    const sslCertFile = path.join(dir, "ca.crt");
    const googleSaFile = path.join(dir, "service-account.json");
    const explicitFile = path.join(dir, "explicit.txt");

    fs.writeFileSync(tokenFile, "tg-secret-token\n", "utf8");
    fs.writeFileSync(customSecretFile, "https://api.example.com/hook\n", "utf8");
    fs.writeFileSync(sslCertFile, "-----BEGIN CERTIFICATE-----\n", "utf8");
    fs.writeFileSync(googleSaFile, '{"type":"service_account"}\n', "utf8");
    fs.writeFileSync(explicitFile, "explicit-secret\n", "utf8");

    const env: NodeJS.ProcessEnv = {
      OPENCLAW_SECRET_FILE_DIRS: secretsRoot,
      OPENCLAW_SECRET_FILE_VARS: "CUSTOM_EXPLICIT",
      TELEGRAM_BOT_TOKEN: "fallback-ignored",
      TELEGRAM_BOT_TOKEN_FILE: tokenFile,
      CUSTOM_HOOK_URL_FILE: customSecretFile,
      CUSTOM_EXPLICIT_FILE: explicitFile,
      SSL_CERT_FILE: sslCertFile,
      GOOGLE_CHAT_SERVICE_ACCOUNT_FILE: googleSaFile,
      AWS_CONFIG_FILE: path.join(dir, "missing-aws-config"),
    };

    const hydrated = hydrateEnvSecretsFromFiles(env).toSorted();

    expect(hydrated).toEqual(["CUSTOM_EXPLICIT", "CUSTOM_HOOK_URL", "TELEGRAM_BOT_TOKEN"]);
    expect(env.TELEGRAM_BOT_TOKEN).toBe("tg-secret-token");
    expect(env.CUSTOM_HOOK_URL).toBe("https://api.example.com/hook");
    expect(env.CUSTOM_EXPLICIT).toBe("explicit-secret");
    expect(env.SSL_CERT).toBeUndefined();
    expect(env.GOOGLE_CHAT_SERVICE_ACCOUNT).toBeUndefined();
    expect(env.AWS_CONFIG).toBeUndefined();
  });

  it("fails closed when an eligible *_FILE points to a missing, directory, or oversized path", () => {
    const dir = makeTempDir();
    const oversizedFile = path.join(dir, "huge.secret");
    fs.writeFileSync(oversizedFile, "x".repeat(65 * 1024), "utf8");

    expect(() =>
      hydrateEnvSecretsFromFiles({
        OPENCLAW_GATEWAY_TOKEN_FILE: path.join(dir, "does-not-exist"),
      }),
    ).toThrow(/OPENCLAW_GATEWAY_TOKEN_FILE/);

    expect(() =>
      hydrateEnvSecretsFromFiles({
        OPENCLAW_DATABASE_DSN_FILE: dir,
      }),
    ).toThrow(/not a regular file/);

    expect(() =>
      hydrateEnvSecretsFromFiles({
        OPENCLAW_GATEWAY_PASSWORD_FILE: oversizedFile,
      }),
    ).toThrow(/exceeds/);
  });
});
