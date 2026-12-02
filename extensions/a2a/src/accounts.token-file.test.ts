import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { resolveA2aChannelAccount } from "./accounts.js";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }
});

describe("a2a peer tokenFile and outboundTokenFile resolution", () => {
  it("loads inbound and outbound tokens from files and fails closed on missing files", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "openclaw-a2a-p5-"));
    tempDirs.push(dir);
    const inboundFile = path.join(dir, "inbound.token");
    const outboundFile = path.join(dir, "outbound.token");
    fs.writeFileSync(inboundFile, "inbound-secret-token\n", "utf8");
    fs.writeFileSync(outboundFile, "outbound-secret-token\n", "utf8");

    const account = resolveA2aChannelAccount({
      cfg: {
        channels: {
          a2a: {
            enabled: true,
            peers: {
              "host-agent-01": {
                tokenFile: inboundFile,
                url: "https://agent01.example.com/a2a/v1",
                outboundTokenFile: outboundFile,
              },
              "broken-peer": {
                tokenFile: "/nonexistent/a2a-token",
                url: "https://broken.example.com/a2a/v1",
              },
            },
          },
        },
      },
    });
    expect(account.config.peers?.["host-agent-01"]?.token).toBe("inbound-secret-token");
    expect(account.config.peers?.["host-agent-01"]?.outboundToken).toBe("outbound-secret-token");
    expect(account.config.peers?.["broken-peer"]).toBeUndefined();
    expect(account.unresolvedPeers).toContain("broken-peer");
  });
});
