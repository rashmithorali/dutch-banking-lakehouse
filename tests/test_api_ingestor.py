from unittest.mock import MagicMock, patch

import pytest
import requests

from src.ingestion.api_ingestor import (
    compute_event_id,
    fetch_fx_rates,
    publish_events,
    transform_and_validate,
)


def test_compute_event_id_is_idempotent():
    id1 = compute_event_id("EUR", "USD", "2026-12-24")
    id2 = compute_event_id("EUR", "USD", "2026-12-24")
    id3 = compute_event_id("EUR", "GBP", "2026-12-24")
    assert id1 == id2
    assert id1 != id3


def test_transform_and_validate_happy_path():
    payload = {
        "base": "EUR",
        "date": "2026-12-24",
        "rates": {"USD": 1.08, "GBP": 0.85},
    }
    valid, dlq = transform_and_validate(payload)
    assert len(valid) == 2
    assert len(dlq) == 0
    assert valid[0]["event_id"] == compute_event_id("EUR", "USD", "2026-12-24")


def test_transform_and_validate_routes_bad_rate_to_dlq():
    payload = {
        "base": "EUR",
        "date": "2026-12-24",
        "rates": {"USD": 1.08, "GBP": -0.5, "CHF": "bad_type"},
    }
    valid, dlq = transform_and_validate(payload)
    assert len(valid) == 1
    assert len(dlq) == 2
    assert "GBP" in dlq[0]["error"]


def test_transform_and_validate_routes_schema_drift_to_dlq():
    bad_payload = {"unexpected_field": 123}
    valid, dlq = transform_and_validate(bad_payload)
    assert len(valid) == 0
    assert len(dlq) == 1
    assert "schema_drift" in dlq[0]["error"]


@patch("src.ingestion.api_ingestor.time.sleep")
@patch("src.ingestion.api_ingestor.requests.get")
def test_fetch_fx_rates_retries_on_429_then_succeeds(mock_get, mock_sleep):
    rate_limited = MagicMock(status_code=429)
    ok_resp = MagicMock(status_code=200)
    ok_resp.json.return_value = {"base": "EUR", "date": "2026-12-24", "rates": {"USD": 1.08}}
    mock_get.side_effect = [rate_limited, ok_resp]

    result = fetch_fx_rates(max_retries=3, backoff_seconds=0.1)
    assert result["base"] == "EUR"
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once_with(0.1)


@patch("src.ingestion.api_ingestor.requests.get")
def test_fetch_fx_rates_raises_on_404(mock_get):
    not_found = MagicMock(status_code=404)
    not_found.raise_for_status.side_effect = requests.HTTPError("404 Not Found")
    mock_get.return_value = not_found

    with pytest.raises(requests.HTTPError):
        fetch_fx_rates(max_retries=3)
    assert mock_get.call_count == 1  # No retry on 4xx client error


def test_publish_events_sends_to_right_topics():
    mock_producer = MagicMock()
    valid = [{"event_id": "abc", "base_currency": "EUR", "quote_currency": "USD", "rate": 1.08}]
    dlq = [{"error": "invalid_rate"}]

    summary = publish_events(mock_producer, valid, dlq)
    assert summary == {"published": 1, "dlq": 1}
    assert mock_producer.send.call_count == 2
    mock_producer.flush.assert_called_once()