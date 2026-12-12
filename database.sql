CREATE TABLE ingest_runs (
  id           BIGSERIAL PRIMARY KEY,
  source       TEXT NOT NULL,
  trigger_type TEXT NOT NULL CHECK (trigger_type IN ('poll', 'webhook')),
  status       TEXT NOT NULL CHECK (status IN ('running', 'ok', 'partial', 'failed')),
  attempts     INT NOT NULL DEFAULT 1,
  error_detail TEXT,
  started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at  TIMESTAMPTZ
);

CREATE TABLE raw_events (
  id              BIGSERIAL PRIMARY KEY,
  source          TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  payload         JSONB NOT NULL,
  received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (source, idempotency_key)
);

CREATE TABLE fx_observations (
  id           BIGSERIAL PRIMARY KEY,
  raw_event_id BIGINT NOT NULL REFERENCES raw_events(id),
  base_code    TEXT NOT NULL,
  quote_code   TEXT NOT NULL,
  rate         NUMERIC(18, 6) NOT NULL,
  observed_on  DATE NOT NULL,
  UNIQUE (base_code, quote_code, observed_on)
);
