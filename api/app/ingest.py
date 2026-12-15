from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx
import psycopg

ALLOWED_QUOTES = ("USD", "EUR", "GBP")
MAX_ATTEMPTS = 3
MAX_RETRY_AFTER_S = 5.0


class PayloadValidationError(ValueError):
    pass


@dataclass(frozen=True)
class ParsedObservation:
    base_code: str
    quote_code: str
    rate: Decimal
    observed_on: date


def parse_fx_payload(payload: dict[str, Any] | list[dict[str, Any]]) -> list[ParsedObservation]:
    # Normalize Frankfurter v2 list response into {"base", "date", "rates"}
    if isinstance(payload, list):
        if not payload:
            raise PayloadValidationError("Empty rates list from upstream")
        first = payload[0]
        payload = {
            "base": first.get("base", ""),
            "date": first.get("date", ""),
            "rates": {str(item.get("quote", "")).upper(): item.get("rate") for item in payload},
        }

    base_code = str(payload.get("base", "")).upper().strip()
    raw_date = payload.get("date")
    rates = payload.get("rates")

    if len(base_code) != 3 or not isinstance(raw_date, str) or not isinstance(rates, dict):
        raise PayloadValidationError("Expected base (3-letter), date (ISO), and rates object")

    try:
        observed_on = date.fromisoformat(raw_date)
    except ValueError as exc:
        raise PayloadValidationError(f"Invalid date: {raw_date}") from exc

    rows: list[ParsedObservation] = []
    for quote_code in ALLOWED_QUOTES:
        if quote_code not in rates:
            continue
        try:
            rate = Decimal(str(rates[quote_code]))
        except (InvalidOperation, ValueError) as exc:
            raise PayloadValidationError(f"Invalid rate for {quote_code}") from exc
        if rate <= 0:
            raise PayloadValidationError(f"Non-positive rate for {quote_code}")
        rows.append(
            ParsedObservation(
                base_code=base_code,
                quote_code=quote_code,
                rate=rate,
                observed_on=observed_on,
            )
        )

    if not rows:
        raise PayloadValidationError("No supported quote rates found")
    return rows


def _retry_delay(response: httpx.Response | None, attempt: int) -> float:
    if response is not None:
        header = response.headers.get("Retry-After")
        if header:
            try:
                return min(max(float(header), 0.0), MAX_RETRY_AFTER_S)
            except ValueError:
                pass
    return min(0.5 * (2 ** (attempt - 1)), MAX_RETRY_AFTER_S)


async def fetch_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    max_attempts: int = MAX_ATTEMPTS,
) -> tuple[dict[str, Any] | list[dict[str, Any]], int]:
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            response = await client.get(url, timeout=10.0)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_error = exc
            if attempt == max_attempts:
                break
            await asyncio.sleep(_retry_delay(None, attempt))
            continue

        if response.status_code == 429 or 500 <= response.status_code < 600:
            last_error = httpx.HTTPStatusError(
                f"Upstream HTTP {response.status_code}",
                request=response.request,
                response=response,
            )
            if attempt == max_attempts:
                break
            await asyncio.sleep(_retry_delay(response, attempt))
            continue

        response.raise_for_status()
        data = response.json()
        if not isinstance(data, dict):
            raise PayloadValidationError("Upstream JSON root must be an object")
        return data, attempt

    assert last_error is not None
    raise last_error


def store_raw_and_observations(
    conn: psycopg.Connection[Any],
    *,
    source: str,
    idempotency_key: str,
    payload: dict[str, Any] | list[dict[str, Any]],
) -> tuple[int, bool, int]:
    with conn.transaction():
        inserted = conn.execute(
            """
            INSERT INTO raw_events (source, idempotency_key, payload)
            VALUES (%s, %s, %s::jsonb)
            ON CONFLICT (source, idempotency_key) DO NOTHING
            RETURNING id
            """,
            (source, idempotency_key, json.dumps(payload)),
        ).fetchone()

        if inserted is None:
            existing = conn.execute(
                """
                SELECT id FROM raw_events
                WHERE source = %s AND idempotency_key = %s
                """,
                (source, idempotency_key),
            ).fetchone()
            assert existing is not None
            return int(existing[0]), True, 0

        raw_event_id = int(inserted[0])
        observations = parse_fx_payload(payload)

        for obs in observations:
            conn.execute(
                """
                INSERT INTO fx_observations (
                  raw_event_id, base_code, quote_code, rate, observed_on
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (base_code, quote_code, observed_on)
                DO UPDATE SET
                  raw_event_id = EXCLUDED.raw_event_id,
                  rate = EXCLUDED.rate
                """,
                (raw_event_id, obs.base_code, obs.quote_code, obs.rate, obs.observed_on),
            )

        return raw_event_id, False, len(observations)


async def run_poll_sync(
    conn: psycopg.Connection[Any],
    client: httpx.AsyncClient,
    *,
    source: str,
    url: str,
) -> dict[str, Any]:
    run_row = conn.execute(
        """
        INSERT INTO ingest_runs (source, trigger_type, status)
        VALUES (%s, 'poll', 'running')
        RETURNING id
        """,
        (source,),
    ).fetchone()
    assert run_row is not None
    run_id = int(run_row[0])
    conn.commit()

    attempts = 1
    try:
        payload, attempts = await fetch_with_retry(client, url)
        key = f"{payload.get('base', 'UNK')}:{payload.get('date', 'UNK')}"
        if isinstance(payload, list):
            # Normalize Frankfurter v2 list response into {"base", "date", "rates"}
            if not payload:
                raise PayloadValidationError("Empty rates list from upstream")
            first = payload[0]
            payload = {
                "base": first.get("base", ""),
                "date": first.get("date", ""),
                "rates": {str(item.get("quote", "")).upper(): item.get("rate") for item in payload},
            }
        
        raw_event_id, duplicate, upserted = store_raw_and_observations(
            conn,
            source=source,
            idempotency_key=key,
            payload=payload,
        )
        conn.execute(
            """
            UPDATE ingest_runs
            SET status = 'ok', attempts = %s, finished_at = now()
            WHERE id = %s
            """,
            (attempts, run_id),
        )
        conn.commit()
        return {
            "run_id": run_id,
            "raw_event_id": raw_event_id,
            "duplicate": duplicate,
            "upserted": upserted,
            "attempts": attempts,
        }
    except Exception as exc:
        conn.rollback()
        conn.execute(
            """
            UPDATE ingest_runs
            SET status = 'failed',
                attempts = %s,
                error_detail = %s,
                finished_at = now()
            WHERE id = %s
            """,
            (attempts, str(exc)[:500], run_id),
        )
        conn.commit()
        raise
