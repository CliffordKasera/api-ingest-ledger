from __future__ import annotations

import csv
import hmac
import io
import os
from datetime import date
from typing import Any
from pathlib import Path
from dotenv import load_dotenv

import httpx
import psycopg
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse, StreamingResponse

from app.ingest import (
    ALLOWED_QUOTES,
    PayloadValidationError,
    run_poll_sync,
    store_raw_and_observations,
)

# Loads ../deploy/.env locally if present; Docker Compose env vars take precedence
load_dotenv(Path(__file__).resolve().parents[2] / "deploy" / ".env")

app = FastAPI(title="api-ingest-ledger")


def _db_url() -> str:
    return os.environ["DATABASE_URL"]


def _build_filter_clause(
    quote: str | None,
    date_from: date | None,
    date_to: date | None,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []

    if quote:
        code = quote.upper().strip()
        if code not in ALLOWED_QUOTES:
            raise HTTPException(status_code=422, detail="Unsupported quote currency")
        clauses.append("quote_code = %s")
        params.append(code)
    if date_from:
        clauses.append("observed_on >= %s")
        params.append(date_from)
    if date_to:
        clauses.append("observed_on <= %s")
        params.append(date_to)

    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return where, params


@app.get("/health")
def health() -> JSONResponse:
    try:
        with psycopg.connect(_db_url(), connect_timeout=3) as conn:
            conn.execute("SELECT 1").fetchone()
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={"status": "degraded", "db": "error", "detail": str(exc)[:200]},
        )
    return JSONResponse(status_code=200, content={"status": "ok", "db": "ok"})


@app.post("/api/sync")
async def trigger_sync(
    x_sync_token: str | None = Header(default=None),
) -> dict[str, Any]:
    expected = os.environ.get("SYNC_TOKEN", "")
    if not expected or not x_sync_token or not hmac.compare_digest(x_sync_token, expected):
        raise HTTPException(status_code=401, detail="Invalid sync token")

    source_url = os.environ["FX_SOURCE_URL"]
    try:
        with psycopg.connect(_db_url()) as conn:
            async with httpx.AsyncClient() as client:
                return await run_poll_sync(
                    conn,
                    client,
                    source="daily-fx",
                    url=source_url,
                )
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Upstream error: {exc}") from exc
    except PayloadValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@app.post("/api/webhooks/events")
def ingest_webhook(
    payload: dict[str, Any],
    idempotency_key: str | None = Header(default=None),
) -> dict[str, Any]:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(status_code=400, detail="Missing Idempotency-Key header")

    key = idempotency_key.strip()
    try:
        with psycopg.connect(_db_url()) as conn:
            raw_event_id, duplicate, upserted = store_raw_and_observations(
                conn,
                source="webhook-fx",
                idempotency_key=key,
                payload=payload,
            )
            conn.execute(
                """
                INSERT INTO ingest_runs (source, trigger_type, status, attempts, finished_at)
                VALUES ('webhook-fx', 'webhook', 'ok', 1, now())
                """
            )
            conn.commit()
    except PayloadValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    return {
        "raw_event_id": raw_event_id,
        "duplicate": duplicate,
        "upserted": upserted,
    }


@app.get("/api/observations")
def list_observations(
    quote: str | None = Query(default=None),
    date_from: date | None = Query(default=None, alias="from"),
    date_to: date | None = Query(default=None, alias="to"),
    limit: int = Query(default=50, ge=1, le=200),
) -> list[dict[str, Any]]:
    where, params = _build_filter_clause(quote, date_from, date_to)
    params.append(limit)

    sql = f"""
        SELECT id, base_code, quote_code, rate::text, observed_on::text
        FROM fx_observations
        {where}
        ORDER BY observed_on DESC, quote_code ASC
        LIMIT %s
    """
    with psycopg.connect(_db_url()) as conn:
        rows = conn.execute(sql, params).fetchall()

    return [
        {
            "id": int(r[0]),
            "base_code": r[1],
            "quote_code": r[2],
            "rate": r[3],
            "observed_on": r[4],
        }
        for r in rows
    ]


@app.get("/api/observations.csv")
def export_observations_csv(
    quote: str | None = Query(default=None),
    date_from: date | None = Query(default=None, alias="from"),
    date_to: date | None = Query(default=None, alias="to"),
) -> StreamingResponse:
    where, params = _build_filter_clause(quote, date_from, date_to)
    sql = f"""
        SELECT observed_on::text, base_code, quote_code, rate::text
        FROM fx_observations
        {where}
        ORDER BY observed_on DESC, quote_code ASC
        LIMIT 5000
    """

    def generate():
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["observed_on", "base_code", "quote_code", "rate"])
        yield buf.getvalue()
        buf.seek(0)
        buf.truncate(0)

        with psycopg.connect(_db_url()) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                for row in cur:
                    writer.writerow(row)
                    yield buf.getvalue()
                    buf.seek(0)
                    buf.truncate(0)

    return StreamingResponse(
        generate(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="fx-observations.csv"'},
    )


@app.get("/api/runs")
def list_runs(limit: int = Query(default=10, ge=1, le=50)) -> list[dict[str, Any]]:
    sql = """
        SELECT id, source, trigger_type, status, attempts, error_detail,
               started_at::text, finished_at::text
        FROM ingest_runs
        ORDER BY id DESC
        LIMIT %s
    """
    with psycopg.connect(_db_url()) as conn:
        rows = conn.execute(sql, (limit,)).fetchall()

    return [
        {
            "id": int(r[0]),
            "source": r[1],
            "trigger_type": r[2],
            "status": r[3],
            "attempts": int(r[4]),
            "error_detail": r[5],
            "started_at": r[6],
            "finished_at": r[7],
        }
        for r in rows
    ]
