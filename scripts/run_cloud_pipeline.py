"""Serverless Cloud Financial Pipeline for GitHub Actions + Cloudflare R2 + Neon Postgres.

Supports Dual-Mode architecture: runs 24/7 on GitHub Actions Free Tier while preserving
the Local Docker Kafka + Spark + Iceberg + Trino + Airflow stack.
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from domain.use_cases.detect_anomaly import DetectAnomalyUseCase
from infrastructure.database.postgres_store import NeonPostgresStore
from infrastructure.storage.s3_client import CloudS3Client
from shared.logging.logger import get_logger

DEFAULT_CLOUD_SYMBOLS = (
    "AAPL,MSFT,AMZN,GOOGL,NVDA,TSLA,META,"
    "BINANCE:BTCUSDT,BINANCE:ETHUSDT,BINANCE:SOLUSDT,BINANCE:BNBUSDT,BINANCE:XRPUSDT"
)
CRYPTO_STATIC_PROFILES: dict[str, dict[str, Any]] = {
    "BINANCE:BTCUSDT": {
        "company_name": "Bitcoin (BTC/USDT)",
        "country": "GLOBAL",
        "currency": "USDT",
        "exchange": "BINANCE",
        "ipo_date": "2009-01-03",
        "market_capitalization": 1650000.0,
        "finnhub_industry": "Cryptocurrency",
        "logo_url": "",
    },
    "BINANCE:ETHUSDT": {
        "company_name": "Ethereum (ETH/USDT)",
        "country": "GLOBAL",
        "currency": "USDT",
        "exchange": "BINANCE",
        "ipo_date": "2015-07-30",
        "market_capitalization": 380000.0,
        "finnhub_industry": "Cryptocurrency",
        "logo_url": "",
    },
    "BINANCE:SOLUSDT": {
        "company_name": "Solana (SOL/USDT)",
        "country": "GLOBAL",
        "currency": "USDT",
        "exchange": "BINANCE",
        "ipo_date": "2020-03-16",
        "market_capitalization": 85000.0,
        "finnhub_industry": "Cryptocurrency",
        "logo_url": "",
    },
    "BINANCE:BNBUSDT": {
        "company_name": "BNB (BNB/USDT)",
        "country": "GLOBAL",
        "currency": "USDT",
        "exchange": "BINANCE",
        "ipo_date": "2017-07-25",
        "market_capitalization": 95000.0,
        "finnhub_industry": "Cryptocurrency",
        "logo_url": "",
    },
    "BINANCE:XRPUSDT": {
        "company_name": "XRP (XRP/USDT)",
        "country": "GLOBAL",
        "currency": "USDT",
        "exchange": "BINANCE",
        "ipo_date": "2012-06-02",
        "market_capitalization": 130000.0,
        "finnhub_industry": "Cryptocurrency",
        "logo_url": "",
    },
}

logger = get_logger("cloud_pipeline")


def parse_symbols(raw_symbols: str | None = None) -> list[str]:
    source = raw_symbols or os.getenv("STOCK_SYMBOLS") or DEFAULT_CLOUD_SYMBOLS
    return [sym.strip() for sym in source.split(",") if sym.strip()]


def floor_to_window(ts: datetime, minutes: int = 5) -> datetime:
    utc_ts = ts.astimezone(timezone.utc)
    floored_minute = (utc_ts.minute // minutes) * minutes
    return utc_ts.replace(minute=floored_minute, second=0, microsecond=0)


def fetch_quote(
    symbol: str,
    api_key: str,
    rest_url: str = "https://finnhub.io/api/v1",
    session: requests.Session | None = None,
) -> dict[str, Any] | None:
    """Fetches a real-time quote from Finnhub REST /quote with Binance fallback for crypto."""
    http = session or requests
    now = datetime.now(tz=timezone.utc)

    # Finnhub REST /quote
    try:
        resp = http.get(
            f"{rest_url.rstrip('/')}/quote",
            params={"symbol": symbol, "token": api_key},
            timeout=10,
        )
        if resp.status_code == 200:
            data = resp.json()
            current = float(data.get("c") or 0.0)
            if current > 0:
                high = float(data.get("h") or current)
                low = float(data.get("l") or current)
                open_p = float(data.get("o") or current)
                prev_close = float(data.get("pc") or current)
                change_amt = float(data.get("d") if data.get("d") is not None else (current - prev_close))
                pct_change = float(
                    data.get("dp")
                    if data.get("dp") is not None
                    else (((current - prev_close) / prev_close * 100.0) if prev_close > 0 else 0.0)
                )
                raw_ts = data.get("t")
                quoted_at = (
                    datetime.fromtimestamp(float(raw_ts), tz=timezone.utc)
                    if raw_ts and float(raw_ts) > 0
                    else now
                )
                # Ensure high/low invariants hold cleanly
                high = max(high, open_p, current)
                low = min(low, open_p, current) if low > 0 else min(open_p, current)
                return {
                    "symbol": symbol,
                    "current_price": round(current, 4),
                    "change_amount": round(change_amt, 4),
                    "percent_change": round(pct_change, 4),
                    "high_price": round(high, 4),
                    "low_price": round(low, 4),
                    "open_price": round(open_p, 4),
                    "prev_close": round(prev_close, 4),
                    "volume": float(data.get("v") or 0.0),
                    "quoted_at": quoted_at,
                }
    except Exception as exc:
        logger.warning("Finnhub /quote request failed for %s: %s", symbol, exc)

    # Fallback for BINANCE:* crypto symbols when Finnhub free tier returns c=0
    if symbol.upper().startswith("BINANCE:"):
        pair = symbol.split(":", 1)[1].upper()
        try:
            resp = http.get(
                "https://api.binance.com/api/v3/ticker/24hr",
                params={"symbol": pair},
                timeout=10,
            )
            if resp.status_code == 200:
                data = resp.json()
                current = float(data.get("lastPrice") or 0.0)
                if current > 0:
                    open_p = float(data.get("openPrice") or current)
                    high = max(float(data.get("highPrice") or current), open_p, current)
                    low = min(float(data.get("lowPrice") or current), open_p, current)
                    prev_close = float(data.get("prevClosePrice") or open_p)
                    change_amt = float(data.get("priceChange") or (current - prev_close))
                    pct_change = float(data.get("priceChangePercent") or 0.0)
                    volume = float(data.get("volume") or 0.0)
                    return {
                        "symbol": symbol,
                        "current_price": round(current, 4),
                        "change_amount": round(change_amt, 4),
                        "percent_change": round(pct_change, 4),
                        "high_price": round(high, 4),
                        "low_price": round(low, 4),
                        "open_price": round(open_p, 4),
                        "prev_close": round(prev_close, 4),
                        "volume": round(volume, 4),
                        "quoted_at": now,
                    }
        except Exception as exc:
            logger.warning("Binance fallback ticker failed for %s: %s", symbol, exc)

    return None


def build_candle_from_quote(quote: dict[str, Any], window_minutes: int = 5) -> dict[str, Any]:
    """Constructs an OHLCV + VWAP 5-minute candle record from a normalized quote."""
    quoted_at = quote["quoted_at"]
    window_start = floor_to_window(quoted_at, minutes=window_minutes)
    window_end = window_start + timedelta(minutes=window_minutes)

    open_p = float(quote["open_price"] or quote["current_price"])
    close_p = float(quote["current_price"])
    high_p = max(float(quote["high_price"] or close_p), open_p, close_p)
    low_p = min(float(quote["low_price"] or close_p), open_p, close_p)
    # Typical-price VWAP approximation for REST quote snapshots
    vwap = round((high_p + low_p + close_p) / 3.0, 4)

    return {
        "symbol": quote["symbol"],
        "window_start": window_start,
        "window_end": window_end,
        "open_price": round(open_p, 4),
        "high_price": round(high_p, 4),
        "low_price": round(low_p, 4),
        "close_price": round(close_p, 4),
        "vwap": vwap,
        "total_volume": float(quote.get("volume") or 0.0),
        "trade_count": 1,
        "trade_date": window_start.date(),
    }


def detect_quote_anomalies(quote: dict[str, Any]) -> list[dict[str, Any]]:
    """Evaluates financial anomaly rules against a normalized quote snapshot."""
    anomalies: list[dict[str, Any]] = []
    symbol = quote["symbol"]
    price = float(quote["current_price"])
    volume = float(quote.get("volume") or 0.0)
    pct_change = float(quote.get("percent_change") or 0.0)
    high_p = float(quote.get("high_price") or price)
    low_p = float(quote.get("low_price") or price)
    detected_at = quote["quoted_at"]

    if abs(pct_change) >= 3.0:
        direction = "surged" if pct_change > 0 else "dropped"
        anomalies.append(
            {
                "symbol": symbol,
                "detected_at": detected_at,
                "price": price,
                "volume": volume,
                "anomaly_type": "EXTREME_PRICE_MOVEMENT",
                "description": f"{symbol} {direction} {abs(pct_change):.2f}% vs previous close (${price:.2f})",
                "severity": "HIGH" if abs(pct_change) >= 5.0 else "MEDIUM",
            }
        )

    if low_p > 0:
        intraday_spread_pct = ((high_p - low_p) / low_p) * 100.0
        if intraday_spread_pct >= 4.0:
            anomalies.append(
                {
                    "symbol": symbol,
                    "detected_at": detected_at,
                    "price": price,
                    "volume": volume,
                    "anomaly_type": "HIGH_INTRADAY_VOLATILITY",
                    "description": f"{symbol} intraday spread reached {intraday_spread_pct:.2f}% (H:${high_p:.2f} / L:${low_p:.2f})",
                    "severity": "MEDIUM",
                }
            )

    if volume >= DetectAnomalyUseCase.LARGE_BLOCK_TRADE_THRESHOLD:
        anomalies.append(
            {
                "symbol": symbol,
                "detected_at": detected_at,
                "price": price,
                "volume": volume,
                "anomaly_type": "LARGE_BLOCK_TRADE",
                "description": f"High volume activity detected for {symbol}: {volume:,.0f} units at ${price:.2f}",
                "severity": "INFO",
            }
        )

    return anomalies


def upload_quotes_to_s3(s3_client: CloudS3Client, quotes: list[dict[str, Any]]) -> dict[str, bool]:
    """Writes Bronze JSON and Silver Parquet to Cloudflare R2 / S3 when configured."""
    if not quotes or not s3_client.is_configured():
        return {"bronze_uploaded": False, "silver_uploaded": False}

    now = datetime.now(tz=timezone.utc)
    date_part = now.strftime("%Y-%m-%d")
    time_part = now.strftime("%H%M%S")

    bronze_key = f"bronze/quotes/date={date_part}/quotes_{time_part}.json"
    silver_key = f"silver/quotes/date={date_part}/quotes_{time_part}.parquet"

    bronze_ok = s3_client.put_json(s3_client.bucket_bronze, bronze_key, quotes)
    silver_ok = False
    try:
        import pandas as pd

        df = pd.DataFrame(quotes)
        silver_ok = s3_client.put_parquet(s3_client.bucket_silver, silver_key, df)
    except Exception as exc:
        logger.warning("Silver Parquet upload skipped/failed: %s", exc)

    return {"bronze_uploaded": bronze_ok, "silver_uploaded": silver_ok}


def ingest_quotes_batch(
    symbols: list[str],
    api_key: str,
    store: NeonPostgresStore | None,
    s3_client: CloudS3Client | None = None,
    rest_url: str = "https://finnhub.io/api/v1",
    dry_run: bool = False,
) -> dict[str, Any]:
    """Fetches quotes for all tracked symbols, archives to S3, and loads Postgres."""
    quotes: list[dict[str, Any]] = []
    candles: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []

    with requests.Session() as session:
        for symbol in symbols:
            quote = fetch_quote(symbol, api_key=api_key, rest_url=rest_url, session=session)
            if quote is None:
                continue
            quotes.append(quote)
            candles.append(build_candle_from_quote(quote))
            anomalies.extend(detect_quote_anomalies(quote))

    s3_status = {"bronze_uploaded": False, "silver_uploaded": False}
    if not dry_run:
        if s3_client is not None:
            s3_status = upload_quotes_to_s3(s3_client, quotes)
        if store is not None:
            store.upsert_quotes(quotes)
            store.upsert_candles(candles)
            store.upsert_anomalies(anomalies)

    return {
        "symbols_fetched": len(quotes),
        "candles_built": len(candles),
        "anomalies_detected": len(anomalies),
        "s3": s3_status,
        "quotes": quotes,
    }


def sync_dimensions_batch(
    symbols: list[str],
    api_key: str,
    store: NeonPostgresStore | None,
    rest_url: str = "https://finnhub.io/api/v1",
    dry_run: bool = False,
) -> int:
    """Syncs Finnhub /stock/profile2 company dimensions and static crypto metadata."""
    synced = 0
    with requests.Session() as session:
        for symbol in symbols:
            if symbol in CRYPTO_STATIC_PROFILES:
                record = {"symbol": symbol, **CRYPTO_STATIC_PROFILES[symbol]}
                if not dry_run and store is not None:
                    store.upsert_company(record)
                synced += 1
                continue

            if ":" in symbol:
                continue

            try:
                resp = session.get(
                    f"{rest_url.rstrip('/')}/stock/profile2",
                    params={"symbol": symbol, "token": api_key},
                    timeout=10,
                )
                if resp.status_code != 200:
                    continue
                profile = resp.json()
                if not profile or not profile.get("name"):
                    continue
                record = {
                    "symbol": symbol,
                    "company_name": str(profile.get("name") or symbol),
                    "country": str(profile.get("country") or ""),
                    "currency": str(profile.get("currency") or "USD"),
                    "exchange": str(profile.get("exchange") or ""),
                    "ipo_date": str(profile.get("ipo") or ""),
                    "market_capitalization": float(profile.get("marketCapitalization") or 0.0),
                    "finnhub_industry": str(profile.get("finnhubIndustry") or "Technology"),
                    "logo_url": str(profile.get("logo") or ""),
                }
                if not dry_run and store is not None:
                    store.upsert_company(record)
                synced += 1
            except Exception as exc:
                logger.warning("Failed to sync dimension for %s: %s", symbol, exc)
    return synced


def run_pipeline(mode: str = "auto", dry_run: bool = False) -> dict[str, Any]:
    load_dotenv()
    api_key = os.getenv("FINNHUB_API_KEY", "").strip()
    if not api_key:
        raise ValueError("FINNHUB_API_KEY environment variable is required.")

    rest_url = os.getenv("FINNHUB_REST_URL", "https://finnhub.io/api/v1").strip()
    symbols = parse_symbols()
    retention_days = int(os.getenv("RETENTION_DAYS", "7"))

    store = NeonPostgresStore() if not dry_run else None
    s3_client = CloudS3Client()

    started_at = datetime.now(tz=timezone.utc)
    run_id = f"{mode}-{started_at.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
    summary: dict[str, Any] = {
        "run_id": run_id,
        "mode": mode,
        "dry_run": dry_run,
        "symbols_count": len(symbols),
        "steps_executed": {},
    }

    if store is not None:
        store.ensure_schema()

    should_quotes = mode in {"auto", "full", "quotes"}
    should_dims = mode in {"full", "dimensions"}
    should_prune = mode in {"full", "prune"}

    # In auto mode, use DB watermarks (jitter-proof against GitHub Actions cron drift)
    missing_dim_symbols: list[str] = []
    if mode == "auto" and store is not None:
        now = datetime.now(tz=timezone.utc)
        last_dims = store.get_last_successful_run("dimensions")
        if last_dims is None or (now - last_dims) >= timedelta(hours=24):
            should_dims = True
        else:
            existing_dims = {c["symbol"] for c in store.get_companies()}
            missing_dim_symbols = [s for s in symbols if s not in existing_dims]

        last_prune = store.get_last_successful_run("prune")
        if last_prune is None or (now - last_prune) >= timedelta(hours=24):
            should_prune = True

    total_written = 0
    total_anomalies = 0
    symbols_processed = 0

    try:
        if should_dims or missing_dim_symbols:
            dim_targets = symbols if should_dims else missing_dim_symbols
            dims_count = sync_dimensions_batch(
                symbols=dim_targets,
                api_key=api_key,
                store=store,
                rest_url=rest_url,
                dry_run=dry_run,
            )
            summary["steps_executed"]["dimensions"] = dims_count
            total_written += dims_count

        if should_quotes:
            quote_res = ingest_quotes_batch(
                symbols=symbols,
                api_key=api_key,
                store=store,
                s3_client=s3_client,
                rest_url=rest_url,
                dry_run=dry_run,
            )
            summary["steps_executed"]["quotes"] = {
                "symbols_fetched": quote_res["symbols_fetched"],
                "candles_built": quote_res["candles_built"],
                "anomalies_detected": quote_res["anomalies_detected"],
                "s3": quote_res["s3"],
            }
            symbols_processed = quote_res["symbols_fetched"]
            total_written += quote_res["symbols_fetched"] + quote_res["candles_built"]
            total_anomalies = quote_res["anomalies_detected"]

        if should_prune and store is not None:
            pruned = store.prune_old_data(retention_days=retention_days)
            summary["steps_executed"]["prune"] = pruned

        if store is not None:
            store.record_pipeline_run(
                run_id=run_id,
                mode=mode,
                status="success",
                symbols_processed=symbols_processed,
                records_written=total_written,
                anomalies_detected=total_anomalies,
                started_at=started_at,
                finished_at=datetime.now(tz=timezone.utc),
                details=summary["steps_executed"],
            )
    except Exception as exc:
        if store is not None:
            try:
                store.record_pipeline_run(
                    run_id=run_id,
                    mode=mode,
                    status="failed",
                    symbols_processed=symbols_processed,
                    records_written=total_written,
                    anomalies_detected=total_anomalies,
                    started_at=started_at,
                    finished_at=datetime.now(tz=timezone.utc),
                    details={"error": str(exc)},
                )
            except Exception:
                pass
        raise
    finally:
        if store is not None:
            store.close()

    logger.info("Cloud pipeline completed: %s", summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Finnhub Cloud Serverless Data Pipeline")
    parser.add_argument(
        "--mode",
        choices=["auto", "full", "quotes", "dimensions", "prune"],
        default="auto",
        help="Execution mode (default: auto)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and compute without writing to Postgres or S3",
    )
    args = parser.parse_args()
    run_pipeline(mode=args.mode, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
