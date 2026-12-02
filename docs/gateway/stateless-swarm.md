# Stateless HA & Active-Active Swarm Guide

Run OpenClaw Gateway as stateless, horizontally scalable containers backed by PostgreSQL, Redis Sentinel, S3 object storage, and OIDC authentication — with zero runtime SQLite files.

## 1. Secret File Precedence (`*_FILE`)

Every secret environment variable supports a `<NAME>_FILE` sibling (for Docker Swarm `/run/secrets/<name>` or Kubernetes secret mounts). `<NAME>_FILE` takes precedence over `<NAME>`, trims trailing newlines, and is hydrated before Gateway bootstrap. Sensitive fields are redacted to `********` in config snapshots and preserved untouched on `config.patch`.

## 2. Zero-SQLite PostgreSQL + S3 Storage

### PostgreSQL (Anchorless Mode)

Requires PostgreSQL 16+ with extensions `unaccent`, `pg_trgm`, and `vector` (`pgvector`).

```env
OPENCLAW_DB_BACKEND=postgres
OPENCLAW_DB_ANCHORLESS=1
OPENCLAW_POSTGRES_URL_FILE=/run/secrets/openclaw_postgres_url
OPENCLAW_POSTGRES_SCHEMA_PREFIX=openclaw
OPENCLAW_STATELESS=1
```

In anchorless mode, store metadata is coordinated in `<schemaPrefix>_catalog.openclaw_store_catalog` under PostgreSQL advisory locks (`pg_advisory_xact_lock`) with virtual `anchorless://` admission records. WhatsApp Baileys credentials store in PostgreSQL `plugin_state_entries` rather than local files.

### S3 Object Storage (Fail-Open)

Supports AWS S3, Ceph RGW, MinIO, and Garage (path-style enabled by default for custom endpoints).

```env
OPENCLAW_S3_ENDPOINT=https://s3.example.com
OPENCLAW_S3_BUCKET=openclaw
OPENCLAW_S3_REGION=us-east-1
OPENCLAW_S3_FORCE_PATH_STYLE=true
OPENCLAW_S3_ACCESS_KEY_ID_FILE=/run/secrets/openclaw_s3_access_key
OPENCLAW_S3_SECRET_ACCESS_KEY_FILE=/run/secrets/openclaw_s3_secret_key
```

## 3. Redis Sentinel HA & Active-Active Clustering

### Tier 1 — Shared Rate Limits, Dedupe & Cache Invalidation (Fail-Open)

```env
OPENCLAW_REDIS_SENTINELS=redis0.example.com:26379,redis1.example.com:26379,redis2.example.com:26379
OPENCLAW_REDIS_MASTER_NAME=mymaster
OPENCLAW_REDIS_USERNAME=openclaw
OPENCLAW_REDIS_PASSWORD_FILE=/run/secrets/openclaw_redis_password
OPENCLAW_REDIS_SENTINEL_USERNAME=sentinel-reader
OPENCLAW_REDIS_SENTINEL_PASSWORD_FILE=/run/secrets/openclaw_redis_sentinel_password
OPENCLAW_REDIS_KEY_PREFIX=openclaw:
```

For standalone Redis, set `OPENCLAW_REDIS_URL` (or `OPENCLAW_REDIS_URL_FILE`) instead of `OPENCLAW_REDIS_SENTINELS`.

### Tier 2 — Active-Active Multi-Replica Mode

```env
OPENCLAW_CLUSTER_MODE=redis
```

When enabled alongside Redis:

- **Replica Registry & RPC:** Each replica maintains `cluster:replica:<replicaId>` heartbeats and peer RPC channels.
- **Event Bus:** Local broadcasts mirror across replicas over `cluster:events` without echo loops.
- **Approvals & Runs:** Operator approvals, `chat.abort`, and `agent.wait` coordinate across replicas.
- **Node WS Relay:** Connected nodes mirror to `cluster:nodes:<nodeId>`; remote `node.invoke` requests and streaming progress relay over Redis Streams.
- **Channel Leader Election:** Stateful channels acquire per-`(channel, account)` leases (`lease:channel:<ch>:<acct>`, 15s TTL / 5s renew). Standby replicas auto-promote on owner failure; non-owning replicas relay outbound sends via RPC.
- **Cron Leader Election:** `CronService` runs on the single holder of `lease:cron-leader`; `GatewayScheduler` runs locally per replica.

## 4. Fail-Closed OIDC Authentication & RBAC

```env
OPENCLAW_OIDC_ENABLED=true
OPENCLAW_OIDC_ISSUER_URL=https://auth.example.com
OPENCLAW_OIDC_CLIENT_ID=openclaw
OPENCLAW_OIDC_CLIENT_SECRET_FILE=/run/secrets/openclaw_oidc_client_secret
OPENCLAW_OIDC_REDIRECT_URI=https://openclaw.example.com/api/auth/oidc/callback
OPENCLAW_OIDC_SESSION_SECRET_FILE=/run/secrets/openclaw_oidc_session_secret
OPENCLAW_OIDC_ADMIN_GROUP=openclaw:admin
OPENCLAW_OIDC_ALLOWED_GROUPS=openclaw:admin,openclaw:users
```

Endpoints:

- `GET /api/auth/oidc/login` — Initiates confidential PKCE `S256` authorization flow.
- `GET /api/auth/oidc/callback` — Exchanges code via `client_secret_basic`, verifies JWT signature via JWKS, enforces group RBAC, sets `HttpOnly; Secure; SameSite=Lax` signed session cookie backed by Redis.
- `GET|POST /api/auth/oidc/logout` — Deletes Redis session and clears cookie.
- `GET /api/auth/oidc/me` — Returns authenticated principal (`sub`, `user`, `role`, `groups`).
- `GET /api/auth/oidc/config` — Returns public OIDC metadata with secrets redacted (`********`).

## 5. Observability, A2A & External MCP

- **OpenTelemetry (Fail-Open):** Set `OTEL_EXPORTER_OTLP_ENDPOINT=https://otel.example.com/api/public/otel`, `OTEL_EXPORTER_OTLP_HEADERS_FILE=/run/secrets/openclaw_otel_headers`, and optional `OTEL_EXPORTER_OTLP_SHUTDOWN_TIMEOUT_MS=5000`.
- **Prometheus:** Scrape `GET /api/diagnostics/prometheus` (authenticated with `operator.read`+) for core Gateway metrics plus `openclaw_cluster_enabled`, `openclaw_cluster_redis_healthy`, `openclaw_cluster_cron_leader`, and `openclaw_cluster_owned_channels`.
- **A2A v1.0 Peers:** Peer config accepts `tokenFile` and `outboundTokenFile` alongside `token` and `outboundToken`.
- **Streamable HTTP MCP Servers:** Server entries accept `bearerTokenFile` and `headersFile` (JSON or `Key: Value` lines) for external search, RAG, and memory stores.

## 6. Lean Docker Image & Standalone Swarm Service

### Build Lean Image

```bash
docker build \
  --build-arg OPENCLAW_EXTENSIONS="discord,whatsapp,diagnostics-otel,diagnostics-prometheus" \
  --build-arg OPENCLAW_EXCLUDE_EXTENSIONS="knowledge" \
  --build-arg OPENCLAW_PRUNE_SQLITE_VEC=1 \
  -t registry.example.com/openclaw:latest .
```

### Deploy Standalone Docker Swarm Service

```bash
docker service create \
  --name openclaw \
  --replicas 1 \
  --network ingress-overlay \
  --env OPENCLAW_DB_BACKEND=postgres \
  --env OPENCLAW_DB_ANCHORLESS=1 \
  --env OPENCLAW_STATELESS=1 \
  --env OPENCLAW_CLUSTER_MODE=redis \
  --env OPENCLAW_POSTGRES_URL_FILE=/run/secrets/openclaw_postgres_url \
  --env OPENCLAW_REDIS_SENTINELS=redis0.example.com:26379,redis1.example.com:26379,redis2.example.com:26379 \
  --env OPENCLAW_REDIS_MASTER_NAME=mymaster \
  --env OPENCLAW_REDIS_USERNAME=openclaw \
  --env OPENCLAW_REDIS_PASSWORD_FILE=/run/secrets/openclaw_redis_password \
  --env OPENCLAW_OIDC_ENABLED=true \
  --env OPENCLAW_OIDC_ISSUER_URL=https://auth.example.com \
  --env OPENCLAW_OIDC_CLIENT_ID=openclaw \
  --env OPENCLAW_OIDC_CLIENT_SECRET_FILE=/run/secrets/openclaw_oidc_client_secret \
  --env OPENCLAW_OIDC_REDIRECT_URI=https://openclaw.example.com/api/auth/oidc/callback \
  --secret openclaw_postgres_url \
  --secret openclaw_redis_password \
  --secret openclaw_oidc_client_secret \
  registry.example.com/openclaw:latest
```

Scale horizontally when ready with `docker service scale openclaw=2`.
