import { randomUUID } from "node:crypto";
import path from "node:path";
import type { Admission } from "./sqlite-database-admission-record.js";
import { SQLITE_DATABASE_GENERATION_LENGTH } from "./sqlite-database-generation.js";
import {
  buildAnchorlessDatabaseIdentity,
  normalizeDatabasePath,
} from "./sqlite-worker-identity.js";

export function resolveAdmissionLocationKey(location: string): string {
  return location.startsWith("anchorless://")
    ? location
    : normalizeDatabasePath(path.resolve(location));
}

function createVirtualAdmissionRecord(location: string): Admission {
  const physical = buildAnchorlessDatabaseIdentity(location);
  return {
    identity: location,
    physicalIdentity: { key: physical.key, birthtime: physical.birthtime },
    location,
    descriptor: -1,
    descriptorOwner: 0,
    generationId: randomUUID(),
    generation: new SharedArrayBuffer(
      Int32Array.BYTES_PER_ELEMENT * SQLITE_DATABASE_GENERATION_LENGTH,
    ),
    writerDiagnostic: new Int32Array(new SharedArrayBuffer(125 * Int32Array.BYTES_PER_ELEMENT)),
    writeScopes: new Map(),
    writeScopeRevision: 0,
    references: new Map(),
    facts: new Map(),
  };
}

export function retainVirtualAdmissionRecord(
  registry: {
    records: Map<string, Admission>;
    observeLocation(location: string, identity: string | undefined): void;
    publish(record: Admission): void;
  },
  location: string,
  isRetired: (record: Admission) => boolean,
): Admission {
  const existing = registry.records.get(location);
  if (existing && !isRetired(existing)) {
    registry.observeLocation(location, existing.identity);
    return existing;
  }
  const record = createVirtualAdmissionRecord(location);
  registry.records.set(record.identity, record);
  registry.observeLocation(location, record.identity);
  registry.publish(record);
  return record;
}
