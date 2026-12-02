import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { boundOtelProviderShutdown, resolveOtelHeadersWithFile } from "./service-exporter.js";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }
});

describe("diagnostics-otel fail-open *_FILE headers and bounded shutdown", () => {
  it("parses OTEL_EXPORTER_OTLP_HEADERS_FILE, fails open if missing, and bounds hung shutdown", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-otel-p5-"));
    tempDirs.push(dir);
    const headersFile = path.join(dir, "otel-headers");
    fs.writeFileSync(headersFile, "Authorization=Basic%20dXNlcjpwYXNz,x-org=acme\n", "utf8");

    const parsed = resolveOtelHeadersWithFile(
      { "x-extra": "1" },
      { OTEL_EXPORTER_OTLP_HEADERS_FILE: headersFile },
    );
    expect(parsed).toEqual({
      Authorization: "Basic dXNlcjpwYXNz",
      "x-org": "acme",
      "x-extra": "1",
    });

    const fallback = resolveOtelHeadersWithFile(
      { "x-fallback": "ok" },
      { OTEL_EXPORTER_OTLP_HEADERS_FILE: "/nonexistent/otel-headers" },
    );
    expect(fallback).toEqual({ "x-fallback": "ok" });

    const start = Date.now();
    await boundOtelProviderShutdown(() => new Promise<void>(() => {}), {
      OTEL_EXPORTER_OTLP_SHUTDOWN_TIMEOUT_MS: "120",
    });
    expect(Date.now() - start).toBeLessThan(1_000);
  });
});
