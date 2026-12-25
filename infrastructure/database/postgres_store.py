"""Neon / PostgreSQL Cloud Lakehouse Store with SSL, TCP keepalive, and auto-recovery."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Callable, TypeVar

import psycopg2
import psycopg2.extras

from shared.logging.logger import get_logger

T = TypeVar("T")

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS dim_company (
    symbol TEXT PRIMARY KEY,
    company_name TEXT,
    country TEXT,
    currency TEXT,
    exchange TEXT,
    ipo_date TEXT,
    market_capitalization DOUBLE PRECISION DEFAULT 0,
    finnhub_industry TEXT,
    logo_url TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stg_stock_quotes (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    current_price DOUBLE PRECISION NOT NULL,
    change_amount DOUBLE PRECISION DEFAULT 0,
    percent_change DOUBLE PRECISION DEFAULT 0,
    high_price DOUBLE PRECISION DEFAULT 0,
    low_price DOUBLE PRECISION DEFAULT 0,
    open_price DOUBLE PRECISION DEFAULT 0,
    prev_close DOUBLE PRECISION DEFAULT 0,
    volume DOUBLE PRECISION DEFAULT 0,
    quoted_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, quoted_at)
);
CREATE INDEX IF NOT EXISTS idx_stg_quotes_symbol_time
    ON stg_stock_quotes (symbol, quoted_at DESC);

CREATE TABLE IF NOT EXISTS fact_ohlcv_candles (
    symbol TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    open_price DOUBLE PRECISION NOT NULL,
    high_price DOUBLE PRECISION NOT NULL,
    low_price DOUBLE PRECISION NOT NULL,
    close_price DOUBLE PRECISION NOT NULL,
    vwap DOUBLE PRECISION NOT NULL,
    total_volume DOUBLE PRECISION NOT NULL,
    trade_count INTEGER NOT NULL,
    trade_date DATE NOT NULL,
    PRIMARY KEY (symbol, window_start)
);
CREATE INDEX IF NOT EXISTS idx_candles_symbol_window
    ON fact_ohlcv_candles (symbol, window_start DESC);

CREATE TABLE IF NOT EXISTS fact_market_anomalies (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    volume DOUBLE PRECISION NOT NULL,
    anomaly_type TEXT NOT NULL,
    description TEXT NOT NULL,
    severity TEXT NOT NULL,
    UNIQUE (symbol, detected_at, anomaly_type)
);
CREATE INDEX IF NOT EXISTS idx_anomalies_sev_time
    ON fact_market_anomalies (severity, detected_at DESC);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    status TEXT NOT NULL,
    symbols_processed INTEGER DEFAULT 0,
    records_written INTEGER DEFAULT 0,
    anomalies_detected INTEGER DEFAULT 0,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    details JSONB
);
"""


class NeonPostgresStore:
    """Manages resilient Postgres connections and Medallion cloud tables for Neon/Render."""

    def __init__(self, database_url: str | None = None, sslmode: str | None = None) -> None:
        self._logger = get_logger(self.__class__.__name__)
        self.database_url = (
            database_url if database_url is not None else os.getenv("DATABASE_URL", "").strip()
        )
        self.sslmode = (
            sslmode
            if sslmode is not None
            else os.getenv("POSTGRES_SSLMODE", "require" if self.database_url else "prefer").strip()
        )
        self._conn: Any = None

    def is_configured(self) -> bool:
        return bool(self.database_url or os.getenv("POSTGRES_HOST"))

    def _connect(self) -> Any:
        if self._conn is not None and self._conn.closed == 0:
            return self._conn

        keepalive_kwargs = {
            "connect_timeout": 10,
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 10,
            "keepalives_count": 5,
        }
        if self.database_url:
            conn_kwargs: dict[str, Any] = dict(keepalive_kwargs)
            if "sslmode=" not in self.database_url and self.sslmode:
                conn_kwargs["sslmode"] = self.sslmode
            self._conn = psycopg2.connect(self.database_url, **conn_kwargs)
        else:
            self._conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                port=int(os.getenv("POSTGRES_PORT", "5432")),
                dbname=os.getenv("POSTGRES_DB", "postgres"),
                user=os.getenv("POSTGRES_USER", "admin"),
                password=os.getenv("POSTGRES_PASSWORD", "admin"),
                sslmode=self.sslmode,
                **keepalive_kwargs,
            )
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _execute_with_retry(self, fn: Callable[[Any], T]) -> T:
        """Executes a DB operation with single-retry auto-recovery for Neon scale-to-zero."""
        last_exc: Exception | None = None
        for attempt in range(2):
            conn = None
            try:
                conn = self._connect()
                result = fn(conn)
                conn.commit()
                return result
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
                last_exc = exc
                self._logger.warning("Postgres connection dropped (attempt %d): %s", attempt + 1, exc)
                self.close()
                if attempt == 1:
                    raise
            except Exception:
                if conn is not None and conn.closed == 0:
                    try:
                        conn.rollback()
                    except Exception:
                        self.close()
                raise
        assert last_exc is not None
        raise last_exc

    def check_health(self) -> bool:
        def _ping(conn: Any) -> bool:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                return cur.fetchone() is not None

        return self._execute_with_retry(_ping)

    def ensure_schema(self) -> None:
        def _init(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_DDL)

        self._execute_with_retry(_init)
        self._logger.info("Cloud Postgres schema ensured.")

    def upsert_company(self, company: dict[str, Any]) -> None:
        sql = """
        INSERT INTO dim_company (
            symbol, company_name, country, currency, exchange, ipo_date,
            market_capitalization, finnhub_industry, logo_url, updated_at
        ) VALUES (
            %(symbol)s, %(company_name)s, %(country)s, %(currency)s, %(exchange)s,
            %(ipo_date)s, %(market_capitalization)s, %(finnhub_industry)s, %(logo_url)s, NOW()
        )
        ON CONFLICT (symbol) DO UPDATE SET
            company_name = EXCLUDED.company_name,
            country = EXCLUDED.country,
            currency = EXCLUDED.currency,
            exchange = EXCLUDED.exchange,
            ipo_date = EXCLUDED.ipo_date,
            market_capitalization = EXCLUDED.market_capitalization,
            finnhub_industry = EXCLUDED.finnhub_industry,
            logo_url = EXCLUDED.logo_url,
            updated_at = NOW()
        """

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(sql, company)

        self._execute_with_retry(_op)

    def upsert_quotes(self, quotes: list[dict[str, Any]]) -> int:
        if not quotes:
            return 0
        sql = """
        INSERT INTO stg_stock_quotes (
            symbol, current_price, change_amount, percent_change,
            high_price, low_price, open_price, prev_close, volume, quoted_at
        ) VALUES (
            %(symbol)s, %(current_price)s, %(change_amount)s, %(percent_change)s,
            %(high_price)s, %(low_price)s, %(open_price)s, %(prev_close)s, %(volume)s, %(quoted_at)s
        )
        ON CONFLICT (symbol, quoted_at) DO UPDATE SET
            current_price = EXCLUDED.current_price,
            change_amount = EXCLUDED.change_amount,
            percent_change = EXCLUDED.percent_change,
            high_price = GREATEST(stg_stock_quotes.high_price, EXCLUDED.high_price),
            low_price = LEAST(stg_stock_quotes.low_price, EXCLUDED.low_price),
            volume = GREATEST(stg_stock_quotes.volume, EXCLUDED.volume),
            ingested_at = NOW()
        """

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, quotes)
            return len(quotes)

        return self._execute_with_retry(_op)

    def upsert_candles(self, candles: list[dict[str, Any]]) -> int:
        if not candles:
            return 0
        sql = """
        INSERT INTO fact_ohlcv_candles (
            symbol, window_start, window_end, open_price, high_price,
            low_price, close_price, vwap, total_volume, trade_count, trade_date
        ) VALUES (
            %(symbol)s, %(window_start)s, %(window_end)s, %(open_price)s, %(high_price)s,
            %(low_price)s, %(close_price)s, %(vwap)s, %(total_volume)s, %(trade_count)s, %(trade_date)s
        )
        ON CONFLICT (symbol, window_start) DO UPDATE SET
            high_price = GREATEST(fact_ohlcv_candles.high_price, EXCLUDED.high_price),
            low_price = LEAST(fact_ohlcv_candles.low_price, EXCLUDED.low_price),
            close_price = EXCLUDED.close_price,
            vwap = EXCLUDED.vwap,
            total_volume = GREATEST(fact_ohlcv_candles.total_volume, EXCLUDED.total_volume),
            trade_count = fact_ohlcv_candles.trade_count + EXCLUDED.trade_count
        """

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, candles)
            return len(candles)

        return self._execute_with_retry(_op)

    def upsert_anomalies(self, anomalies: list[dict[str, Any]]) -> int:
        if not anomalies:
            return 0
        sql = """
        INSERT INTO fact_market_anomalies (
            symbol, detected_at, price, volume, anomaly_type, description, severity
        ) VALUES (
            %(symbol)s, %(detected_at)s, %(price)s, %(volume)s,
            %(anomaly_type)s, %(description)s, %(severity)s
        )
        ON CONFLICT (symbol, detected_at, anomaly_type) DO NOTHING
        """

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, anomalies)
            return len(anomalies)

        return self._execute_with_retry(_op)

    def record_pipeline_run(
        self,
        run_id: str,
        mode: str,
        status: str,
        symbols_processed: int,
        records_written: int,
        anomalies_detected: int,
        started_at: datetime,
        finished_at: datetime | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        sql = """
        INSERT INTO pipeline_runs (
            run_id, mode, status, symbols_processed, records_written,
            anomalies_detected, started_at, finished_at, details
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id) DO UPDATE SET
            status = EXCLUDED.status,
            symbols_processed = EXCLUDED.symbols_processed,
            records_written = EXCLUDED.records_written,
            anomalies_detected = EXCLUDED.anomalies_detected,
            finished_at = EXCLUDED.finished_at,
            details = EXCLUDED.details
        """

        def _op(conn: Any) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        run_id,
                        mode,
                        status,
                        symbols_processed,
                        records_written,
                        anomalies_detected,
                        started_at,
                        finished_at or datetime.now(tz=timezone.utc),
                        json.dumps(details or {}),
                    ),
                )

        self._execute_with_retry(_op)

    def get_last_successful_run(self, mode_prefix: str) -> datetime | None:
        def _op(conn: Any) -> datetime | None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT MAX(finished_at)
                    FROM pipeline_runs
                    WHERE status = 'success'
                      AND (mode = %s OR details ? %s)
                    """,
                    (mode_prefix, mode_prefix),
                )
                row = cur.fetchone()
                return row[0] if row and row[0] else None

        return self._execute_with_retry(_op)

    def prune_old_data(self, retention_days: int = 7) -> int:
        """Deletes raw quotes older than retention_days while preserving latest quote per symbol."""

        def _op(conn: Any) -> int:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH latest_per_symbol AS (
                        SELECT DISTINCT ON (symbol) id
                        FROM stg_stock_quotes
                        ORDER BY symbol, quoted_at DESC
                    )
                    DELETE FROM stg_stock_quotes
                    WHERE quoted_at < NOW() - (%s || ' days')::interval
                      AND id NOT IN (SELECT id FROM latest_per_symbol)
                    """,
                    (str(retention_days),),
                )
                deleted = cur.rowcount
            return deleted

        deleted_rows = self._execute_with_retry(_op)
        self._logger.info("Pruned %d old quote rows (> %d days).", deleted_rows, retention_days)
        return deleted_rows

    def get_overview(self) -> dict[str, Any]:
        def _op(conn: Any) -> dict[str, Any]:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT DISTINCT ON (q.symbol)
                        q.symbol,
                        q.current_price,
                        q.change_amount,
                        q.percent_change,
                        q.high_price,
                        q.low_price,
                        q.open_price,
                        q.prev_close,
                        q.volume,
                        q.quoted_at,
                        COALESCE(c.company_name, q.symbol) AS company_name,
                        COALESCE(c.finnhub_industry, 'Market Asset') AS industry,
                        COALESCE(c.market_capitalization, 0) AS market_capitalization
                    FROM stg_stock_quotes q
                    LEFT JOIN dim_company c ON q.symbol = c.symbol
                    ORDER BY q.symbol, q.quoted_at DESC
                    """
                )
                quotes = [dict(row) for row in cur.fetchall()]

                cur.execute("SELECT COUNT(*) AS cnt FROM fact_ohlcv_candles")
                candles_count = int(cur.fetchone()["cnt"])

                cur.execute("SELECT COUNT(*) AS cnt FROM fact_market_anomalies")
                anomalies_count = int(cur.fetchone()["cnt"])

                cur.execute(
                    """
                    SELECT run_id, mode, status, symbols_processed, records_written,
                           anomalies_detected, finished_at
                    FROM pipeline_runs
                    ORDER BY started_at DESC
                    LIMIT 1
                    """
                )
                latest_run_row = cur.fetchone()
                latest_run = dict(latest_run_row) if latest_run_row else None

            avg_change = (
                round(sum(float(q.get("percent_change") or 0) for q in quotes) / len(quotes), 2)
                if quotes
                else 0.0
            )
            gainers = sum(1 for q in quotes if float(q.get("percent_change") or 0) > 0)
            losers = sum(1 for q in quotes if float(q.get("percent_change") or 0) < 0)

            return {
                "kpis": {
                    "active_symbols": len(quotes),
                    "avg_percent_change": avg_change,
                    "gainers": gainers,
                    "losers": losers,
                    "total_candles": candles_count,
                    "total_anomalies": anomalies_count,
                },
                "quotes": quotes,
                "latest_run": latest_run,
            }

        return self._execute_with_retry(_op)

    def get_candles(self, symbol: str, limit: int = 120) -> list[dict[str, Any]]:
        def _op(conn: Any) -> list[dict[str, Any]]:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT symbol, window_start, window_end, open_price, high_price,
                           low_price, close_price, vwap, total_volume, trade_count, trade_date
                    FROM (
                        SELECT *
                        FROM fact_ohlcv_candles
                        WHERE symbol = %s
                        ORDER BY window_start DESC
                        LIMIT %s
                    ) sub
                    ORDER BY window_start ASC
                    """,
                    (symbol, limit),
                )
                return [dict(row) for row in cur.fetchall()]

        return self._execute_with_retry(_op)

    def get_candles_multi(self, limit_per_symbol: int = 60) -> dict[str, list[dict[str, Any]]]:
        def _op(conn: Any) -> dict[str, list[dict[str, Any]]]:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT symbol, window_start, window_end, open_price, high_price,
                           low_price, close_price, vwap, total_volume, trade_count, trade_date
                    FROM (
                        SELECT *,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY window_start DESC) AS rn
                        FROM fact_ohlcv_candles
                    ) ranked
                    WHERE rn <= %s
                    ORDER BY symbol ASC, window_start ASC
                    """,
                    (limit_per_symbol,),
                )
                grouped: dict[str, list[dict[str, Any]]] = {}
                for row in cur.fetchall():
                    item = dict(row)
                    grouped.setdefault(item["symbol"], []).append(item)
                return grouped

        return self._execute_with_retry(_op)

    def get_anomalies(self, severity: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        def _op(conn: Any) -> list[dict[str, Any]]:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                if severity:
                    cur.execute(
                        """
                        SELECT symbol, detected_at, price, volume, anomaly_type, description, severity
                        FROM fact_market_anomalies
                        WHERE severity = %s
                        ORDER BY detected_at DESC
                        LIMIT %s
                        """,
                        (severity.upper(), limit),
                    )
                else:
                    cur.execute(
                        """
                        SELECT symbol, detected_at, price, volume, anomaly_type, description, severity
                        FROM fact_market_anomalies
                        ORDER BY detected_at DESC
                        LIMIT %s
                        """,
                        (limit,),
                    )
                return [dict(row) for row in cur.fetchall()]

        return self._execute_with_retry(_op)

    def get_companies(self) -> list[dict[str, Any]]:
        def _op(conn: Any) -> list[dict[str, Any]]:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        c.symbol,
                        c.company_name,
                        c.country,
                        c.currency,
                        c.exchange,
                        c.ipo_date,
                        c.market_capitalization,
                        c.finnhub_industry,
                        c.updated_at,
                        q.current_price,
                        q.percent_change,
                        q.volume
                    FROM dim_company c
                    LEFT JOIN LATERAL (
                        SELECT current_price, percent_change, volume
                        FROM stg_stock_quotes
                        WHERE symbol = c.symbol
                        ORDER BY quoted_at DESC
                        LIMIT 1
                    ) q ON TRUE
                    ORDER BY c.market_capitalization DESC NULLS LAST, c.symbol ASC
                    """
                )
                return [dict(row) for row in cur.fetchall()]

        return self._execute_with_retry(_op)
