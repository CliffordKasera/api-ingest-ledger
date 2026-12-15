from __future__ import annotations

import os
from decimal import Decimal

from dotenv import load_dotenv
from pathlib import Path

import httpx
import psycopg
import pytest
import respx

from app.ingest import (
    PayloadValidationError,
    run_poll_sync,
    store_raw_and_observations,
)

# Loads ../deploy/.env locally if present; Docker Compose env vars take precedence
load_dotenv(Path(__file__).resolve().parents[2] / "deploy" / ".env")

SAMPLE_PAYLOAD = {
    "base": "KES",
    "date": "2026-12-12",
    "rates": {"USD": "0.007752", "EUR": "0.007143", "GBP": "0.006098"},
}


@pytest.fixture()
def db_conn():
    dsn = os.environ["TEST_DATABASE_URL"]
    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE fx_observations, raw_events, ingest_runs RESTART IDENTITY")
        conn.commit()
        yield conn


def test_duplicate_webhook_is_idempotent(db_conn):
    first = store_raw_and_observations(
        db_conn, source="webhook-fx", idempotency_key="evt-001", payload=SAMPLE_PAYLOAD
    )
    second = store_raw_and_observations(
        db_conn, source="webhook-fx", idempotency_key="evt-001", payload=SAMPLE_PAYLOAD
    )

    assert first[1] is False
    assert second[1] is True
    assert first[0] == second[0]
    raw_count = db_conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
    assert raw_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_poll_retries_429_then_succeeds(db_conn):
    url = "https://upstream.example"
    route = respx.get(url).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json=SAMPLE_PAYLOAD),
        ]
    )

    async with httpx.AsyncClient() as client:
        result = await run_poll_sync(db_conn, client, source="daily-fx", url=url)

    assert route.call_count == 2
    assert result["attempts"] == 2
    status, attempts = db_conn.execute(
        "SELECT status, attempts FROM ingest_runs WHERE id = %s",
        (result["run_id"],),
    ).fetchone()
    assert (status, attempts) == ("ok", 2)


@pytest.mark.asyncio
@respx.mock
async def test_upstream_500_marks_run_failed_without_wiping_rows(db_conn):
    store_raw_and_observations(
        db_conn, source="daily-fx", idempotency_key="KES:2026-12-12", payload=SAMPLE_PAYLOAD
    )

    url = "https://upstream.example"
    respx.get(url).mock(return_value=httpx.Response(500))

    async with httpx.AsyncClient() as client:
        with pytest.raises(httpx.HTTPStatusError):
            await run_poll_sync(db_conn, client, source="daily-fx", url=url)

    status, error_detail = db_conn.execute(
        "SELECT status, error_detail FROM ingest_runs ORDER BY id DESC LIMIT 1"
    ).fetchone()
    obs_count = db_conn.execute("SELECT COUNT(*) FROM fx_observations").fetchone()[0]
    assert status == "failed"
    assert "500" in error_detail
    assert obs_count == 3


def test_malformed_payload_leaves_no_partial_writes(db_conn):
    bad = {"base": "KES", "date": "2026-12-12", "rates": {"USD": "0.0077", "EUR": "oops"}}

    with pytest.raises(PayloadValidationError):
        store_raw_and_observations(
            db_conn, source="webhook-fx", idempotency_key="evt-bad", payload=bad
        )

    assert db_conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0] == 0
    assert db_conn.execute("SELECT COUNT(*) FROM fx_observations").fetchone()[0] == 0


def test_rerun_updates_rate_without_duplicating_rows(db_conn):
    store_raw_and_observations(
        db_conn, source="daily-fx", idempotency_key="key-1", payload=SAMPLE_PAYLOAD
    )
    updated = {
        "base": "KES",
        "date": "2026-12-12",
        "rates": {"USD": "0.007800", "EUR": "0.007143", "GBP": "0.006098"},
    }
    store_raw_and_observations(
        db_conn, source="daily-fx", idempotency_key="key-2", payload=updated
    )

    count = db_conn.execute("SELECT COUNT(*) FROM fx_observations").fetchone()[0]
    usd_rate = db_conn.execute(
        "SELECT rate FROM fx_observations WHERE quote_code = 'USD'"
    ).fetchone()[0]
    assert count == 3
    assert usd_rate == Decimal("0.007800")
