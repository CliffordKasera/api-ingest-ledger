
# api-ingest-ledger

Pulls daily KES FX rates (USD, EUR, GBP) from an upstream API and accepts webhook pushes without duplicate writes, lost payloads, or silent failures.


## Screenshot

![API ingest ledger dashboard](web/public/Screenshot%20From%202026-12-15%2015-47-55.png)


## What this proves

• Duplicate webhooks don't double-write — UNIQUE (source, idempotency_key) in PostgreSQL stops replays at the database.
• Raw payloads stay replayable — raw_events (JSONB) is separate from fx_observations.
• No float math on rates — stored as NUMERIC(18, 6) and serialized as strings.
• Bounded retries — 429 (Retry-After capped at 5s), 5xx, and timeouts retry up to 3 times; failures land in ingest_runs without wiping prior rows.
• Boring ops — Docker Compose, Caddy TLS, systemd timer instead of Celery/Redis, and a DB-backed /health check.

## Endpoints


Method & path	Purpose
POST /api/sync	Scheduled or manual pull (X-Sync-Token)
POST /api/webhooks/events	Push ingestion (Idempotency-Key)
GET /api/observations	Filter by quote, from, to, limit
GET /api/observations.csv	Stream filtered rows as CSV
GET /api/runs	Recent sync and webhook status + retry counts
GET /health	Runs SELECT 1 against PostgreSQL (503 on failure)


### Stack

FastAPI · PostgreSQL 17 · Angular (standalone, Signals, OnPush) · Caddy · Docker Compose

#### Run locally

cp deploy/.env.example deploy/.env
docker compose -f deploy/compose.yaml up --build
TEST_DATABASE_URL=postgresql://ledger:ledger@localhost:5432/ledger pytest 