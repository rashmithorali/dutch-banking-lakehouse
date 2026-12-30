import hashlib
import json
import time
from datetime import datetime, timezone
from typing import Any

import requests
from kafka import KafkaProducer

DEFAULT_API_URL = "https://api.frankfurter.app/latest?from=EUR&to=USD,GBP,CHF"
FX_TOPIC = "fx_rates"
DLQ_TOPIC = "dlq_events"


def compute_event_id(base: str, quote: str, rate_date: str) -> str:
    """Deterministic SHA-256 hash so retries/re-runs stay idempotent."""
    raw = f"{base}|{quote}|{rate_date}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def fetch_fx_rates(
    url: str = DEFAULT_API_URL,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    timeout: int = 10,
) -> dict[str, Any]:
    """Fetch JSON from REST API with exponential backoff on 429/5xx."""
    for attempt in range(1, max_retries + 1):
        resp = requests.get(url, timeout=timeout)
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code in (429, 500, 502, 503, 504) and attempt < max_retries:
            time.sleep(backoff_seconds * (2 ** (attempt - 1)))
            continue
        resp.raise_for_status()
    raise RuntimeError("Exceeded max retries without returning a response.")


def transform_and_validate(
    payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split valid FX records from malformed ones (for DLQ routing)."""
    valid_events: list[dict[str, Any]] = []
    dlq_events: list[dict[str, Any]] = []

    base = payload.get("base")
    rate_date = payload.get("date")
    rates = payload.get("rates")

    if not base or not rate_date or not isinstance(rates, dict):
        dlq_events.append({
            "error": "schema_drift: missing base, date, or rates dict",
            "raw_payload": payload,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        })
        return valid_events, dlq_events

    for quote, rate in rates.items():
        if not isinstance(rate, (int, float)) or rate <= 0:
            dlq_events.append({
                "error": f"invalid_rate for {quote}: {rate}",
                "raw_payload": {"base": base, "date": rate_date, "quote": quote, "rate": rate},
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            })
            continue

        valid_events.append({
            "event_id": compute_event_id(base, quote, rate_date),
            "base_currency": base,
            "quote_currency": quote,
            "rate": float(rate),
            "rate_date": rate_date,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        })

    return valid_events, dlq_events


def publish_events(
    producer: KafkaProducer,
    valid_events: list[dict[str, Any]],
    dlq_events: list[dict[str, Any]],
    fx_topic: str = FX_TOPIC,
    dlq_topic: str = DLQ_TOPIC,
) -> dict[str, int]:
    """Publish valid events keyed by currency pair and bad events to DLQ."""
    for event in valid_events:
        key = f"{event['base_currency']}_{event['quote_currency']}".encode("utf-8")
        producer.send(fx_topic, key=key, value=event)

    for bad in dlq_events:
        producer.send(dlq_topic, value=bad)

    producer.flush()
    return {"published": len(valid_events), "dlq": len(dlq_events)}


def run_ingestion(bootstrap_servers: str = "localhost:9092") -> dict[str, int]:
    payload = fetch_fx_rates()
    valid, dlq = transform_and_validate(payload)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    try:
        return publish_events(producer, valid, dlq)
    finally:
        producer.close()


if __name__ == "__main__":
    summary = run_ingestion()
    print(f"Ingestion complete: {summary}")