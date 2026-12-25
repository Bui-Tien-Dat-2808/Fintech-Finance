from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from infrastructure.storage.s3_client import CloudS3Client
from scripts.run_cloud_pipeline import (
    CRYPTO_STATIC_PROFILES,
    DEFAULT_CLOUD_SYMBOLS,
    build_candle_from_quote,
    detect_quote_anomalies,
    ingest_quotes_batch,
    parse_symbols,
)


def test_parse_symbols_handles_whitespace() -> None:
    symbols = parse_symbols(" AAPL, MSFT , ,BINANCE:BTCUSDT ")
    assert symbols == ["AAPL", "MSFT", "BINANCE:BTCUSDT"]


def test_default_crypto_watchlist_and_profiles_complete() -> None:
    defaults = parse_symbols(DEFAULT_CLOUD_SYMBOLS)
    expected_crypto = {
        "BINANCE:BTCUSDT",
        "BINANCE:ETHUSDT",
        "BINANCE:SOLUSDT",
        "BINANCE:BNBUSDT",
        "BINANCE:XRPUSDT",
    }
    assert expected_crypto.issubset(set(defaults))
    for sym in expected_crypto:
        assert sym in CRYPTO_STATIC_PROFILES
        assert CRYPTO_STATIC_PROFILES[sym]["finnhub_industry"] == "Cryptocurrency"


def test_build_candle_from_quote_computes_ohlcv_and_vwap() -> None:
    quote = {
        "symbol": "AAPL",
        "current_price": 225.0,
        "open_price": 222.0,
        "high_price": 228.0,
        "low_price": 221.0,
        "volume": 12000.0,
        "quoted_at": datetime(2026, 12, 23, 14, 17, 35, tzinfo=timezone.utc),
    }

    candle = build_candle_from_quote(quote, window_minutes=5)

    assert candle["symbol"] == "AAPL"
    assert candle["window_start"] == datetime(2026, 12, 23, 14, 15, 0, tzinfo=timezone.utc)
    assert candle["window_end"] == datetime(2026, 12, 23, 14, 20, 0, tzinfo=timezone.utc)
    assert candle["high_price"] == 228.0
    assert candle["low_price"] == 221.0
    assert candle["close_price"] == 225.0
    assert candle["vwap"] == round((228.0 + 221.0 + 225.0) / 3.0, 4)


def test_detect_quote_anomalies_flags_price_volatility_and_block_trade() -> None:
    quote = {
        "symbol": "NVDA",
        "current_price": 150.0,
        "high_price": 156.0,
        "low_price": 144.0,
        "percent_change": 6.25,
        "volume": 75000.0,
        "quoted_at": datetime(2026, 12, 23, 15, 0, 0, tzinfo=timezone.utc),
    }

    anomalies = detect_quote_anomalies(quote)
    types = {a["anomaly_type"]: a["severity"] for a in anomalies}

    assert types["EXTREME_PRICE_MOVEMENT"] == "HIGH"
    assert types["HIGH_INTRADAY_VOLATILITY"] == "MEDIUM"
    assert types["LARGE_BLOCK_TRADE"] == "INFO"


def test_s3_client_skips_gracefully_when_unconfigured() -> None:
    client = CloudS3Client(
        endpoint_url="",
        access_key_id="",
        secret_access_key="",
        strict=False,
    )
    assert client.is_configured() is False
    assert client.put_json("finnhub-bronze", "test.json", {"ok": True}) is False


def test_s3_client_raises_in_strict_mode_when_unconfigured() -> None:
    client = CloudS3Client(
        endpoint_url="",
        access_key_id="",
        secret_access_key="",
        strict=True,
    )
    with pytest.raises(RuntimeError):
        client.put_json("finnhub-bronze", "test.json", {"ok": True})


def test_ingest_quotes_batch_dry_run_skips_writes(monkeypatch) -> None:
    fake_quote = {
        "symbol": "AAPL",
        "current_price": 230.5,
        "change_amount": 8.0,
        "percent_change": 3.6,
        "high_price": 231.0,
        "low_price": 225.0,
        "open_price": 226.0,
        "prev_close": 222.5,
        "volume": 1000.0,
        "quoted_at": datetime(2026, 12, 23, 15, 10, 0, tzinfo=timezone.utc),
    }
    monkeypatch.setattr("scripts.run_cloud_pipeline.fetch_quote", lambda *a, **kw: fake_quote)

    mock_store = MagicMock()
    result = ingest_quotes_batch(
        symbols=["AAPL"],
        api_key="dummy",
        store=mock_store,
        dry_run=True,
    )

    assert result["symbols_fetched"] == 1
    assert result["candles_built"] == 1
    assert result["anomalies_detected"] == 1
    mock_store.upsert_quotes.assert_not_called()
