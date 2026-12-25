from __future__ import annotations

from unittest.mock import MagicMock

import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

import web.server as web_server  # noqa: E402


def _make_mock_store() -> MagicMock:
    store = MagicMock()
    store.is_configured.return_value = True
    store.check_health.return_value = True
    store.get_overview.return_value = {
        "kpis": {
            "active_symbols": 2,
            "avg_percent_change": 1.25,
            "gainers": 2,
            "losers": 0,
            "total_candles": 120,
            "total_anomalies": 3,
        },
        "quotes": [
            {
                "symbol": "AAPL",
                "current_price": 225.5,
                "percent_change": 1.5,
                "high_price": 227.0,
                "low_price": 223.0,
                "volume": 10000,
                "quoted_at": "2026-12-23T12:00:00+00:00",
                "company_name": "Apple Inc.",
                "market_capitalization": 3400000,
            }
        ],
        "latest_run": None,
    }
    store.get_candles.return_value = [
        {
            "symbol": "AAPL",
            "window_start": "2026-12-23T12:00:00+00:00",
            "window_end": "2026-12-23T12:05:00+00:00",
            "open_price": 224.0,
            "high_price": 226.0,
            "low_price": 223.5,
            "close_price": 225.5,
            "vwap": 225.0,
            "total_volume": 10000,
            "trade_count": 1,
            "trade_date": "2026-12-23",
        }
    ]
    store.get_candles_multi.return_value = {
        "AAPL": store.get_candles.return_value,
        "BINANCE:BTCUSDT": [
            {
                "symbol": "BINANCE:BTCUSDT",
                "window_start": "2026-12-23T12:00:00+00:00",
                "window_end": "2026-12-23T12:05:00+00:00",
                "open_price": 84000.0,
                "high_price": 84500.0,
                "low_price": 83900.0,
                "close_price": 84250.0,
                "vwap": 84216.67,
                "total_volume": 25.5,
                "trade_count": 1,
                "trade_date": "2026-12-23",
            }
        ],
    }
    store.get_anomalies.return_value = [
        {
            "symbol": "NVDA",
            "detected_at": "2026-12-23T12:00:00+00:00",
            "price": 145.0,
            "volume": 80000,
            "anomaly_type": "EXTREME_PRICE_MOVEMENT",
            "description": "NVDA surged 5.20%",
            "severity": "HIGH",
        }
    ]
    store.get_companies.return_value = [
        {
            "symbol": "AAPL",
            "company_name": "Apple Inc.",
            "finnhub_industry": "Technology",
            "current_price": 225.5,
            "percent_change": 1.5,
        }
    ]
    return store


def test_health_liveness_and_security_headers() -> None:
    client = TestClient(web_server.app)
    resp = client.get("/api/health")

    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"
    assert resp.headers["X-Content-Type-Options"] == "nosniff"
    assert resp.headers["X-Frame-Options"] == "SAMEORIGIN"
    assert "Content-Security-Policy" in resp.headers


def test_health_db_connected_and_unavailable(monkeypatch) -> None:
    client = TestClient(web_server.app)

    ok_store = _make_mock_store()
    monkeypatch.setattr(web_server, "get_store", lambda: ok_store)
    resp_ok = client.get("/api/health/db")
    assert resp_ok.status_code == 200
    assert resp_ok.json()["database"] == "connected"

    bad_store = _make_mock_store()
    bad_store.check_health.side_effect = RuntimeError("sensitive connection string leaked")
    monkeypatch.setattr(web_server, "get_store", lambda: bad_store)
    resp_err = client.get("/api/health/db")
    assert resp_err.status_code == 503
    assert resp_err.json()["database"] == "unavailable"
    assert "sensitive" not in resp_err.text


def test_overview_candles_anomalies_and_companies(monkeypatch) -> None:
    client = TestClient(web_server.app)
    monkeypatch.setattr(web_server, "get_store", _make_mock_store)

    overview = client.get("/api/overview")
    assert overview.status_code == 200
    assert overview.json()["kpis"]["active_symbols"] == 2

    candles = client.get("/api/candles?symbol=aapl&limit=50")
    assert candles.status_code == 200
    assert candles.json()["symbol"] == "AAPL"
    assert candles.json()["count"] == 1

    all_candles = client.get("/api/candles?symbol=ALL&limit=60")
    assert all_candles.status_code == 200
    assert all_candles.json()["symbol"] == "ALL"
    assert "AAPL" in all_candles.json()["series"]
    assert "BINANCE:BTCUSDT" in all_candles.json()["series"]

    anomalies = client.get("/api/anomalies?severity=high")
    assert anomalies.status_code == 200
    assert anomalies.json()["count"] == 1

    bad_sev = client.get("/api/anomalies?severity=CRITICAL")
    assert bad_sev.status_code == 400

    companies = client.get("/api/companies")
    assert companies.status_code == 200
    assert companies.json()["count"] == 1


def test_overview_masks_internal_errors(monkeypatch) -> None:
    client = TestClient(web_server.app)
    broken_store = _make_mock_store()
    broken_store.get_overview.side_effect = RuntimeError("DB_PASSWORD=supersecret")
    monkeypatch.setattr(web_server, "get_store", lambda: broken_store)

    resp = client.get("/api/overview")
    assert resp.status_code == 500
    assert resp.json() == {"detail": "Internal server error"}
    assert "supersecret" not in resp.text


def test_index_html_hides_internal_architecture_and_logic() -> None:
    client = TestClient(web_server.app)
    resp = client.get("/")

    assert resp.status_code == 200
    html = resp.text
    forbidden_terms = [
        "Neon Postgres",
        "Cloudflare R2",
        "dim_company",
        "Star-Schema",
        "Star Schema",
        "Gold 5-min",
        "Gold OHLCV",
        "Silver quotes",
        "GitHub Actions",
        "Medallion",
        "FINNHUB_API_KEY",
    ]
    for term in forbidden_terms:
        assert term not in html, f"Internal term leaked in UI HTML: {term}"


def test_refresh_records_pipeline_run_and_masks_missing_key(monkeypatch) -> None:
    client = TestClient(web_server.app)
    monkeypatch.setattr(web_server, "_last_refresh_monotonic", 0.0)

    # Missing API key must not leak env var name
    monkeypatch.delenv("FINNHUB_API_KEY", raising=False)
    resp_missing = client.post("/api/refresh")
    assert resp_missing.status_code == 503
    assert "FINNHUB_API_KEY" not in resp_missing.text

    # Successful refresh must record pipeline_runs timestamp
    monkeypatch.setenv("FINNHUB_API_KEY", "test-key")
    mock_store = _make_mock_store()
    monkeypatch.setattr(web_server, "get_store", lambda: mock_store)
    monkeypatch.setattr(web_server, "sync_dimensions_batch", lambda **kwargs: len(kwargs["symbols"]))
    monkeypatch.setattr(
        web_server,
        "ingest_quotes_batch",
        lambda **kwargs: {"symbols_fetched": 12, "candles_built": 12, "anomalies_detected": 1},
    )

    resp_ok = client.post("/api/refresh")
    assert resp_ok.status_code == 200
    assert resp_ok.json()["status"] == "refreshed"
    mock_store.record_pipeline_run.assert_called_once()

