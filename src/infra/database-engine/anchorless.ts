import { createHash, randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import { resolveGlobalSingleton } from "../../shared/global-singleton.js";
import { isTruthyEnvValue } from "../env.js";
import { PostgresSyncConnection } from "../postgres-sync/connection.js";
import { POSTGRES_LOCK_TIMEOUT_MS, POSTGRES_STATEMENT_TIMEOUT_MS } from "./policy.js";
import { postgresStoreNamespace } from "./postgres-schema.js";
import type { DatabaseEngineInput } from "./types.js";

export const ANCHORLESS_LOCATION_PREFIX = "anchorless://";

const VIRTUAL_ENGINE_ANCHOR_BRAND = Symbol.for("openclaw.virtualEngineAnchor");

export type VirtualAnchorIdentity = Readonly<{
  storeKey: string;
  storeId: string;
  engine: "postgres";
  schema: string;
}>;

const virtualIdentities = resolveGlobalSingleton(
  Symbol.for("openclaw.virtualAnchorIdentities"),
  () => new WeakMap<object, VirtualAnchorIdentity>(),
);

const virtualPaths = resolveGlobalSingleton(
  Symbol.for("openclaw.virtualAnchorPaths"),
  () => new WeakMap<object, string>(),
);

/** True when a location string identifies an in-memory anchorless PostgreSQL store. */
export function isAnchorlessLocation(location: string): boolean {
  return location.startsWith(ANCHORLESS_LOCATION_PREFIX);
}

/** True when running in container-stateless or anchorless PostgreSQL mode (no local SQLite files). */
export function isStatelessContainerMode(env: NodeJS.ProcessEnv = process.env): boolean {
  return (
    isTruthyEnvValue(env.OPENCLAW_CONTAINER_STATELESS) ||
    isTruthyEnvValue(env.OPENCLAW_DB_ANCHORLESS)
  );
}

/** True when a handle is a virtual anchor created by {@link createVirtualEngineAnchor}. */
export function isVirtualEngineAnchor(db: unknown): boolean {
  return (
    typeof db === "object" &&
    db !== null &&
    VIRTUAL_ENGINE_ANCHOR_BRAND in db &&
    (db as Record<symbol, unknown>)[VIRTUAL_ENGINE_ANCHOR_BRAND] === true
  );
}

export function getVirtualAnchorIdentity(anchor: unknown): VirtualAnchorIdentity | undefined {
  if (typeof anchor !== "object" || anchor === null) {
    return undefined;
  }
  return virtualIdentities.get(anchor);
}

export function setVirtualAnchorIdentity(anchor: object, identity: VirtualAnchorIdentity): void {
  virtualIdentities.set(anchor, Object.freeze({ ...identity }));
}

export function getVirtualAnchorPath(anchor: unknown): string | undefined {
  if (typeof anchor !== "object" || anchor === null) {
    return undefined;
  }
  return virtualPaths.get(anchor);
}

/**
 * Creates a lightweight virtual DatabaseSync-shaped anchor for anchorless PostgreSQL stores.
 * Never opens or touches any SQLite file on disk while preserving WeakMap admission & lifecycle semantics.
 */
export function createVirtualEngineAnchor(storeKey: string, virtualPath?: string): DatabaseSync {
  const normalizedKey = storeKey.trim();
  if (!normalizedKey) {
    throw new Error("Virtual engine anchor requires a non-empty storeKey");
  }
  const location = `${ANCHORLESS_LOCATION_PREFIX}${normalizedKey}`;
  let open = true;
  const unsupported = (method: string): never => {
    throw new Error(
      `Virtual anchorless PostgreSQL handle (${location}) does not support SQLite ${method}()`,
    );
  };
  const handle = {
    [VIRTUAL_ENGINE_ANCHOR_BRAND]: true,
    get isOpen() {
      return open;
    },
    get isTransaction() {
      return false;
    },
    location: () => location,
    close: () => {
      open = false;
    },
    enableLoadExtension: () => {},
    prepare: () => unsupported("prepare"),
    exec: () => unsupported("exec"),
  };
  if (virtualPath) {
    virtualPaths.set(handle, virtualPath);
  }
  return handle as unknown as DatabaseSync;
}

function catalogAdvisoryLockKey(schemaPrefix: string, storeKey: string): bigint {
  const digest = createHash("sha256")
    .update(`openclaw.anchorless-catalog:${schemaPrefix}:${storeKey}`)
    .digest();
  return digest.readBigInt64BE(0);
}

function quotePgIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

export function resolveAnchorlessCatalogSchema(schemaPrefix: string): string {
  return `${schemaPrefix}_catalog`;
}

/**
 * Resolves or atomically creates a deterministic `{ storeId, namespace }` entry in PostgreSQL
 * (`<schemaPrefix>_catalog.openclaw_store_catalog`) under a transactional advisory lock so
 * stateless containers require zero SQLite anchor files on disk.
 */
export function resolveAnchorlessCatalogIdentity(params: {
  input: Exclude<DatabaseEngineInput, undefined>;
  storeKey: string;
  schemaId: string;
  existingOnly?: boolean;
  readOnly?: boolean;
}): { storeId: string; namespace: string; fresh: boolean } {
  const { input, storeKey, schemaId, existingOnly = false, readOnly = false } = params;
  const catalogSchema = resolveAnchorlessCatalogSchema(input.schemaPrefix);
  const catalogAnchor = createVirtualEngineAnchor(`catalog:${catalogSchema}`);
  const catalogConn = new PostgresSyncConnection(
    input.connection,
    catalogSchema,
    catalogAnchor,
    `catalog:${catalogSchema}`,
    {
      readOnly,
      lockTimeoutMs: POSTGRES_LOCK_TIMEOUT_MS,
      statementTimeoutMs: POSTGRES_STATEMENT_TIMEOUT_MS,
    },
  );
  try {
    if (readOnly) {
      return catalogConn.runTransaction(
        () => {
          const tableExists = catalogConn
            .prepare(
              `SELECT 1 AS present FROM information_schema.tables WHERE table_schema = ? AND table_name = 'openclaw_store_catalog'`,
            )
            .get(catalogSchema);
          if (!tableExists) {
            throw new Error(
              `Missing anchorless PostgreSQL store catalog (${catalogSchema}.openclaw_store_catalog) for store "${storeKey}".`,
            );
          }
          const row = catalogConn
            .prepare(
              `SELECT store_id, engine, schema FROM ${quotePgIdentifier(catalogSchema)}.openclaw_store_catalog WHERE store_key = ?`,
            )
            .get(storeKey);
          if (
            !row ||
            typeof row.store_id !== "string" ||
            row.engine !== "postgres" ||
            typeof row.schema !== "string"
          ) {
            throw new Error(`Missing anchorless PostgreSQL catalog entry for store "${storeKey}".`);
          }
          return { storeId: row.store_id, namespace: row.schema, fresh: false };
        },
        undefined,
        true,
      );
    }

    return catalogConn.runTransaction(() => {
      const lockKey = catalogAdvisoryLockKey(input.schemaPrefix, storeKey);
      catalogConn.prepare("SELECT pg_advisory_xact_lock(?::bigint)").get(lockKey.toString());
      catalogConn.exec(`CREATE SCHEMA IF NOT EXISTS ${quotePgIdentifier(catalogSchema)}`);
      catalogConn.exec(
        `CREATE TABLE IF NOT EXISTS ${quotePgIdentifier(catalogSchema)}.openclaw_store_catalog (
          store_key TEXT PRIMARY KEY,
          store_id TEXT NOT NULL,
          engine TEXT NOT NULL CHECK (engine = 'postgres'),
          schema TEXT NOT NULL,
          created_at BIGINT NOT NULL
        )`,
      );
      const existing = catalogConn
        .prepare(
          `SELECT store_id, engine, schema FROM ${quotePgIdentifier(catalogSchema)}.openclaw_store_catalog WHERE store_key = ?`,
        )
        .get(storeKey);
      if (existing) {
        if (
          typeof existing.store_id !== "string" ||
          existing.engine !== "postgres" ||
          typeof existing.schema !== "string"
        ) {
          throw new Error(`Invalid anchorless PostgreSQL catalog entry for store "${storeKey}".`);
        }
        return { storeId: existing.store_id, namespace: existing.schema, fresh: false };
      }
      if (existingOnly) {
        throw new Error(`Missing anchorless PostgreSQL catalog entry for store "${storeKey}".`);
      }
      const storeId = randomUUID();
      const namespace = postgresStoreNamespace(input.schemaPrefix, schemaId, storeId);
      catalogConn
        .prepare(
          `INSERT INTO ${quotePgIdentifier(catalogSchema)}.openclaw_store_catalog (store_key, store_id, engine, schema, created_at) VALUES (?, ?, 'postgres', ?, ?)`,
        )
        .run(storeKey, storeId, namespace, Date.now());
      return { storeId, namespace, fresh: true };
    });
  } finally {
    try {
      catalogConn.close();
    } finally {
      catalogAnchor.close();
    }
  }
}
