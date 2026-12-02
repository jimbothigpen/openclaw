import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import {
  deleteFromEnvS3,
  getBufferFromEnvS3,
  putBufferToEnvS3,
  resetEnvS3BackendForTest,
} from "./env-s3.js";
import { acquireStorageProvider } from "./provider.js";
import { createS3Backend, validateS3StorageSettings } from "./s3.js";

function startMockS3Server() {
  const objects = new Map<string, { body: Buffer; modifiedAt: Date }>();
  const authHeaders: string[] = [];

  const server = http.createServer((req, res) => {
    if (req.headers.authorization) {
      authHeaders.push(req.headers.authorization);
    }
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const segments = url.pathname.replace(/^\/+/u, "").split("/");
    const bucket = segments[0] ?? "";
    const key = segments.slice(1).map(decodeURIComponent).join("/");

    if (bucket !== "test-bucket") {
      res.statusCode = 404;
      res.end();
      return;
    }

    if (req.method === "HEAD" && !key) {
      res.statusCode = 200;
      res.end();
      return;
    }

    if (req.method === "GET" && !key && url.searchParams.get("list-type") === "2") {
      const prefix = url.searchParams.get("prefix") ?? "";
      const matching = [...objects.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .toSorted(([a], [b]) => a.localeCompare(b));
      const xml = `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  ${matching
    .map(
      ([k, v]) =>
        `<Contents><Key>${k}</Key><Size>${v.body.byteLength}</Size><LastModified>${v.modifiedAt.toISOString()}</LastModified></Contents>`,
    )
    .join("")}
</ListBucketResult>`;
      res.statusCode = 200;
      res.setHeader("content-type", "application/xml");
      res.end(xml);
      return;
    }

    if (req.method === "PUT") {
      if (req.headers["if-none-match"] === "*" && objects.has(key)) {
        res.statusCode = 412;
        res.end();
        return;
      }
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        objects.set(key, { body: Buffer.concat(chunks), modifiedAt: new Date() });
        res.statusCode = 200;
        res.end();
      });
      return;
    }

    if (req.method === "HEAD") {
      const found = objects.get(key);
      if (!found) {
        res.statusCode = 404;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader("content-length", String(found.body.byteLength));
      res.setHeader("last-modified", found.modifiedAt.toUTCString());
      res.end();
      return;
    }

    if (req.method === "GET") {
      const found = objects.get(key);
      if (!found) {
        res.statusCode = 404;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader("content-length", String(found.body.byteLength));
      res.end(found.body);
      return;
    }

    if (req.method === "DELETE") {
      objects.delete(key);
      res.statusCode = 204;
      res.end();
      return;
    }

    res.statusCode = 405;
    res.end();
  });

  return new Promise<{
    endpoint: string;
    authHeaders: string[];
    close: () => Promise<void>;
  }>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address() as AddressInfo;
      resolve({
        endpoint: `http://127.0.0.1:${addr.port}`,
        authHeaders,
        close: () => new Promise<void>((done) => server.close(() => done())),
      });
    });
  });
}

afterEach(() => {
  resetEnvS3BackendForTest();
});

describe("built-in generic S3 storage provider", () => {
  it("validates settings and resolves via acquireStorageProvider", async () => {
    expect(validateS3StorageSettings({})).toMatch(/endpoint/);
    expect(
      validateS3StorageSettings({ endpoint: "https://s3.example.com", bucket: "BAD" }),
    ).toMatch(/bucket/);
    expect(
      validateS3StorageSettings({
        endpoint: "https://s3.example.com",
        bucket: "openclaw-data",
        region: "us-east-1",
      }),
    ).toBeUndefined();

    const acquired = await acquireStorageProvider({ providerId: "s3", config: {} });
    expect(acquired.provider.id).toBe("s3");
    await acquired.release();
  });

  it("supports path-style SigV4 probe, put, conflict guard, stat, list, get, and delete", async () => {
    const mock = await startMockS3Server();
    try {
      const backend = createS3Backend({
        endpoint: mock.endpoint,
        region: "us-east-1",
        bucket: "test-bucket",
        prefix: "env-prefix",
        forcePathStyle: true,
        accessKeyId: "AKIAEXAMPLE",
        secretAccessKey: "example-secret-key",
      });

      await backend.probe();

      async function* chunks(text: string) {
        yield Buffer.from(text, "utf8");
      }

      const put = await backend.putObject("media/inbound/hello.txt", chunks("hello s3"), {
        sizeBytes: 8,
      });
      expect(put.sizeBytes).toBe(8);
      expect(mock.authHeaders.some((h) => h.startsWith("AWS4-HMAC-SHA256 "))).toBe(true);

      // Duplicate key must be refused via If-None-Match: *
      await expect(
        backend.putObject("media/inbound/hello.txt", chunks("overwrite"), { sizeBytes: 9 }),
      ).rejects.toThrow(/already exists/);

      const stat = await backend.statObject("media/inbound/hello.txt");
      expect(stat?.sizeBytes).toBe(8);

      const listed: string[] = [];
      for await (const item of backend.listObjects("media/")) {
        listed.push(item.key);
      }
      expect(listed).toEqual(["media/inbound/hello.txt"]);

      const stream = await backend.getObject("media/inbound/hello.txt");
      expect(stream).toBeDefined();
      const got: Buffer[] = [];
      for await (const chunk of stream!) {
        got.push(Buffer.from(chunk));
      }
      expect(Buffer.concat(got).toString("utf8")).toBe("hello s3");

      await backend.deleteObject("media/inbound/hello.txt");
      expect(await backend.statObject("media/inbound/hello.txt")).toBeUndefined();
    } finally {
      await mock.close();
    }
  });

  it("supports env-s3 helpers and fails open when endpoint is unreachable", async () => {
    const mock = await startMockS3Server();
    try {
      const env: NodeJS.ProcessEnv = {
        OPENCLAW_S3_ENDPOINT: mock.endpoint,
        OPENCLAW_S3_BUCKET: "test-bucket",
        OPENCLAW_S3_REGION: "us-east-1",
        OPENCLAW_S3_ACCESS_KEY_ID: "AKIAEXAMPLE",
        OPENCLAW_S3_SECRET_ACCESS_KEY: "example-secret-key",
      };
      expect(await putBufferToEnvS3("cold/test.bin", Buffer.from("payload"), { env })).toBe(true);
      const loaded = await getBufferFromEnvS3("cold/test.bin", { env });
      expect(loaded?.toString("utf8")).toBe("payload");
      expect(await deleteFromEnvS3("cold/test.bin", { env })).toBe(true);
      expect(await getBufferFromEnvS3("cold/test.bin", { env })).toBeUndefined();
    } finally {
      await mock.close();
    }

    // After server stops, fail-open returns false/undefined without throwing.
    const deadEnv: NodeJS.ProcessEnv = {
      OPENCLAW_S3_ENDPOINT: mock.endpoint,
      OPENCLAW_S3_BUCKET: "test-bucket",
      OPENCLAW_S3_ACCESS_KEY_ID: "AKIAEXAMPLE",
      OPENCLAW_S3_SECRET_ACCESS_KEY: "example-secret-key",
    };
    expect(await putBufferToEnvS3("cold/dead.bin", Buffer.from("x"), { env: deadEnv })).toBe(false);
    expect(await getBufferFromEnvS3("cold/dead.bin", { env: deadEnv })).toBeUndefined();
  });
});
