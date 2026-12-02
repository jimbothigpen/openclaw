# OpenClaw — Stateless HA & Active-Active Swarm Fork

Stateless, multi-replica-ready fork of [OpenClaw](https://github.com/openclaw/openclaw) architected for PostgreSQL, Redis Sentinel HA, S3-compatible object storage, fail-closed OIDC RBAC, and lean Docker Swarm deployments — while preserving default single-node SQLite compatibility.

## Fork Capabilities

| Area                             | Capability                                                                                                                                                                                                                                                               |
| :------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Zero-SQLite Runtime**          | Anchorless PostgreSQL bootstrap (`OPENCLAW_DB_ANCHORLESS=1`, advisory-locked catalog), PG-backed WhatsApp Baileys auth-state, stateless container journal bypass (`services.sqlite` / `credentials.sqlite` skipped in stateless mode).                                   |
| **Generic S3 Storage**           | Zero-dependency SigV4 S3 `StorageProvider` (`OPENCLAW_S3_*`, `forcePathStyle` for Ceph RGW / MinIO / Garage) for media blobs and cold `.jsonl.zst` session archives (fail-open).                                                                                         |
| **Redis Sentinel HA (Tier 1)**   | Fail-open `ioredis` Sentinel/standalone client with ACL `*_FILE` secrets, fast Redis ownership leases, distributed auth & control-plane rate limits, inbound dedupe, and Pub/Sub cron cache invalidation.                                                                |
| **Active-Active Swarm (Tier 2)** | `OPENCLAW_CLUSTER_MODE=redis`: replica registry & RPC, echo-free Redis Pub/Sub event bus, cross-replica approval/abort/wait coordination, Redis Stream Node WS invoke relay, per-`(channel, account)` leader election + outbound relay, and single-leader Cron election. |
| **Fail-Closed OIDC & RBAC**      | Confidential PKCE `S256` OIDC client (`/api/auth/oidc/{login,callback,logout,me,config}`), Redis-backed HMAC-signed sessions, Bearer JWT JWKS verification, and group-based `admin`/`user` RBAC (`OPENCLAW_OIDC_ADMIN_GROUP`).                                           |
| **Secrets & Redaction**          | Universal `<NAME>_FILE` Docker/K8s secret hydration at startup (precedence over inline env), API config redaction (`********`), and sentinel preservation on `config.patch`.                                                                                             |
| **Observability & Integrations** | Fail-open OTLP (`OTEL_EXPORTER_OTLP_HEADERS_FILE`, bounded shutdown timeout), Prometheus cluster metrics (`/api/diagnostics/prometheus`), A2A peer `tokenFile`/`outboundTokenFile`, and Streamable HTTP MCP `bearerTokenFile`/`headersFile`.                             |
| **Lean Docker Builds**           | Build-time extension allowlist (`OPENCLAW_EXTENSIONS`), denylist (`OPENCLAW_EXCLUDE_EXTENSIONS`), and optional `sqlite-vec` pruning (`OPENCLAW_PRUNE_SQLITE_VEC=1`) with no bundled Chromium or Docker CLI.                                                              |

## Quick Start

### Stateless Multi-Replica Deployment

See [docs/gateway/stateless-swarm.md](docs/gateway/stateless-swarm.md) for full configuration, environment variables, lean Docker build commands, and standalone `docker service create` deployment instructions.

### Local Single-Node / Development

Requires Node 24+ and `pnpm` (`corepack pnpm`):

```bash
corepack pnpm install
corepack pnpm build
corepack pnpm ui:build
```

Default single-node SQLite behavior remains intact when `OPENCLAW_DB_ANCHORLESS`, `OPENCLAW_REDIS_*`, `OPENCLAW_S3_*`, and `OPENCLAW_OIDC_*` are unset.

## Upstream & License

Based on [openclaw/openclaw](https://github.com/openclaw/openclaw). Licensed under the [MIT License](LICENSE).
