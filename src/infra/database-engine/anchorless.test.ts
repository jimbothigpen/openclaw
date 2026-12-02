import { describe, expect, it } from "vitest";
import {
  bindSqliteDatabaseAdmission,
  getSqliteDatabaseAdmission,
  publishSqliteDatabaseAdmission,
  type SqliteDatabaseFactKey,
} from "../sqlite-database-admission.js";
import {
  ANCHORLESS_LOCATION_PREFIX,
  createVirtualEngineAnchor,
  getVirtualAnchorIdentity,
  isAnchorlessLocation,
  isStatelessContainerMode,
  isVirtualEngineAnchor,
  resolveAnchorlessCatalogSchema,
  setVirtualAnchorIdentity,
} from "./anchorless.js";
import { readEngineAnchor } from "./open.js";

const testFactKey: SqliteDatabaseFactKey<{ version: number; tag: string }> = {
  name: "test.anchorless.fact",
};

describe("anchorless PostgreSQL support", () => {
  it("creates virtual anchors with zero disk I/O and rejects raw SQLite queries", () => {
    const anchor = createVirtualEngineAnchor("state");
    expect(isVirtualEngineAnchor(anchor)).toBe(true);
    expect(anchor.isOpen).toBe(true);
    expect(anchor.isTransaction).toBe(false);
    expect(anchor.location()).toBe(`${ANCHORLESS_LOCATION_PREFIX}state`);
    expect(isAnchorlessLocation(anchor.location()!)).toBe(true);
    expect(() => anchor.prepare("SELECT 1")).toThrow(/Virtual anchorless/);
    expect(() => anchor.exec("SELECT 1")).toThrow(/Virtual anchorless/);

    anchor.close();
    expect(anchor.isOpen).toBe(false);
  });

  it("exposes virtual anchor identity through readEngineAnchor without SQLite queries", () => {
    const anchor = createVirtualEngineAnchor("agent:main");
    setVirtualAnchorIdentity(anchor, {
      storeKey: "agent:main",
      storeId: "11111111-1111-1111-1111-111111111111",
      engine: "postgres",
      schema: "openclaw_agent_11111111111111111111111111111111",
    });

    expect(getVirtualAnchorIdentity(anchor)?.storeKey).toBe("agent:main");
    expect(readEngineAnchor(anchor, "identity")).toEqual([
      {
        store_id: "11111111-1111-1111-1111-111111111111",
        engine: "postgres",
        schema: "openclaw_agent_11111111111111111111111111111111",
      },
    ]);
    expect(readEngineAnchor(anchor, "schema")).toEqual([
      { schema: "openclaw_agent_11111111111111111111111111111111" },
    ]);
    anchor.close();
  });

  it("retains admission facts on virtual anchorless locations across handles", () => {
    const first = createVirtualEngineAnchor("test-store-a");
    bindSqliteDatabaseAdmission(first, first.location()!);
    publishSqliteDatabaseAdmission(first, testFactKey, { version: 7, tag: "pg" });
    expect(getSqliteDatabaseAdmission(first, testFactKey)).toEqual({ version: 7, tag: "pg" });

    const second = createVirtualEngineAnchor("test-store-a");
    bindSqliteDatabaseAdmission(second, second.location()!);
    expect(getSqliteDatabaseAdmission(second, testFactKey)).toEqual({ version: 7, tag: "pg" });

    first.close();
    second.close();
  });

  it("detects stateless container mode and derives catalog schema names", () => {
    expect(isStatelessContainerMode({})).toBe(false);
    expect(isStatelessContainerMode({ OPENCLAW_DB_ANCHORLESS: "1" })).toBe(true);
    expect(isStatelessContainerMode({ OPENCLAW_CONTAINER_STATELESS: "true" })).toBe(true);
    expect(resolveAnchorlessCatalogSchema("openclaw")).toBe("openclaw_catalog");
  });
});
