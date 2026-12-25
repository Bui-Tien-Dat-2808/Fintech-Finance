"""FastAPI Server for Finnhub Financial Streaming Lakehouse Web Dashboard (Render Cloud)."""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from infrastructure.database.postgres_store import NeonPostgresStore
from scripts.run_cloud_pipeline import ingest_quotes_batch, parse_symbols, sync_dimensions_batch

load_dotenv()

logger = logging.getLogger("FinnhubWebAPI")
BASE_DIR = Path(__file__).resolve().parent

app = FastAPI(
    title="Finnhub Financial Lakehouse API",
    description="Real-time stock & crypto analytics API backed by Neon Postgres and Cloudflare R2.",
    version="1.0.0",
)

cors_allow_origins = [
    origin.strip()
    for origin in os.getenv("CORS_ALLOW_ORIGINS", "").split(",")
    if origin.strip()
]
if "*" in cors_allow_origins:
    raise ValueError("CORS_ALLOW_ORIGINS must contain explicit origins, not '*'.")

if cors_allow_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_allow_origins,
        allow_credentials=False,
        allow_methods=["GET", "POST", "HEAD", "OPTIONS"],
        allow_headers=["*"],
    )

app.add_middleware(GZipMiddleware, minimum_size=1000)

_rate_lock = threading.Lock()
_rate_buckets: dict[str, deque[float]] = defaultdict(deque)
_LOCAL_EXEMPT_HOSTS = {"", "127.0.0.1", "::1", "localhost", "testclient"}

_refresh_lock = threading.Lock()
_last_refresh_monotonic: float = 0.0


def get_store() -> NeonPostgresStore:
    return NeonPostgresStore()


def _get_rate_limit_per_min() -> int:
    raw = os.getenv("API_RATE_LIMIT_PER_MIN", "60").strip()
    try:
        return int(raw)
    except ValueError:
        return 60


def _get_refresh_ttl_seconds() -> int:
    raw = os.getenv("REFRESH_CACHE_TTL_SECONDS", "120").strip()
    try:
        return max(10, int(raw))
    except ValueError:
        return 120


def _get_client_ip(request: Request | None) -> str:
    if request is None:
        return ""
    forwarded = request.headers.get("x-forwarded-for", "").strip()
    if forwarded:
        return forwarded.split(",")[0].strip()
    return str(request.client.host if request.client else "").strip()


def _enforce_rate_limit(request: Request | None) -> None:
    limit = _get_rate_limit_per_min()
    if limit <= 0:
        return
    client_ip = _get_client_ip(request)
    if client_ip in _LOCAL_EXEMPT_HOSTS:
        return

    now = time.monotonic()
    cutoff = now - 60.0
    with _rate_lock:
        bucket = _rate_buckets[client_ip]
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= limit:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded. Please try again later.",
            )
        bucket.append(now)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """Attach baseline browser security headers and CSP to all HTTP responses."""
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache, must-revalidate"
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; "
        "img-src 'self' data: https:; "
        "connect-src 'self';",
    )
    return response


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.exception("Unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


static_dir = BASE_DIR / "static"
if static_dir.exists():
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")


@app.get("/", include_in_schema=False)
def serve_index():
    index_path = BASE_DIR / "templates" / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="Dashboard template not found")
    return FileResponse(str(index_path))


@app.get("/api/health")
def health_liveness() -> dict[str, str]:
    """Zero-DB liveness probe for Render & UptimeRobot (preserves Neon auto-suspend)."""
    return {"status": "healthy", "service": "finnhub-lakehouse-web"}


@app.get("/api/health/db")
def health_readiness():
    """Readiness probe executing SELECT 1 against Postgres."""
    store = get_store()
    try:
        if not store.is_configured():
            return JSONResponse(
                status_code=503,
                content={
                    "status": "degraded",
                    "service": "finnhub-lakehouse-web",
                    "database": "not_configured",
                },
            )
        ok = store.check_health()
        if ok:
            return {
                "status": "healthy",
                "service": "finnhub-lakehouse-web",
                "database": "connected",
            }
        return JSONResponse(
            status_code=503,
            content={
                "status": "unhealthy",
                "service": "finnhub-lakehouse-web",
                "database": "unavailable",
            },
        )
    except Exception:
        logger.exception("Database readiness check failed")
        return JSONResponse(
            status_code=503,
            content={
                "status": "unhealthy",
                "service": "finnhub-lakehouse-web",
                "database": "unavailable",
            },
        )
    finally:
        store.close()


@app.get("/api/overview")
def api_overview(request: Request) -> dict[str, Any]:
    _enforce_rate_limit(request)
    store = get_store()
    try:
        store.ensure_schema()
        return store.get_overview()
    except Exception:
        logger.exception("Failed to fetch overview from Postgres")
        raise HTTPException(status_code=500, detail="Internal server error")
    finally:
        store.close()


@app.get("/api/candles")
def api_candles(
    request: Request,
    symbol: str = Query(..., min_length=1, max_length=32),
    limit: int = Query(120, ge=1, le=500),
) -> dict[str, Any]:
    _enforce_rate_limit(request)
    clean_symbol = symbol.strip().upper()
    store = get_store()
    try:
        if clean_symbol == "ALL":
            per_sym_limit = min(limit, 120)
            series = store.get_candles_multi(limit_per_symbol=per_sym_limit)
            return {"symbol": "ALL", "series": series}
        candles = store.get_candles(symbol=clean_symbol, limit=limit)
        return {"symbol": clean_symbol, "count": len(candles), "candles": candles}
    except Exception:
        logger.exception("Failed to fetch candles for symbol=%s", symbol)
        raise HTTPException(status_code=500, detail="Internal server error")
    finally:
        store.close()


@app.get("/api/anomalies")
def api_anomalies(
    request: Request,
    severity: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, Any]:
    _enforce_rate_limit(request)
    clean_severity = severity.strip().upper() if severity and severity.strip() else None
    if clean_severity and clean_severity not in {"HIGH", "MEDIUM", "INFO"}:
        raise HTTPException(status_code=400, detail="Invalid severity filter. Use HIGH, MEDIUM, or INFO.")

    store = get_store()
    try:
        rows = store.get_anomalies(severity=clean_severity, limit=limit)
        return {"count": len(rows), "anomalies": rows}
    except Exception:
        logger.exception("Failed to fetch anomalies")
        raise HTTPException(status_code=500, detail="Internal server error")
    finally:
        store.close()


@app.get("/api/companies")
def api_companies(request: Request) -> dict[str, Any]:
    _enforce_rate_limit(request)
    store = get_store()
    try:
        rows = store.get_companies()
        return {"count": len(rows), "companies": rows}
    except Exception:
        logger.exception("Failed to fetch companies")
        raise HTTPException(status_code=500, detail="Internal server error")
    finally:
        store.close()


@app.post("/api/refresh")
def api_refresh_live(request: Request) -> dict[str, Any]:
    """Rate-limited, TTL-cached on-demand Finnhub quote refresh into Neon Postgres."""
    global _last_refresh_monotonic
    _enforce_rate_limit(request)

    api_key = os.getenv("FINNHUB_API_KEY", "").strip()
    if not api_key:
        raise HTTPException(status_code=503, detail="Live refresh is temporarily unavailable.")

    ttl = _get_refresh_ttl_seconds()
    now = time.monotonic()

    with _refresh_lock:
        elapsed = now - _last_refresh_monotonic
        if _last_refresh_monotonic > 0 and elapsed < ttl:
            remaining = int(ttl - elapsed)
            return {
                "status": "cached",
                "message": f"Market data is up to date. Next live sync available in {remaining}s.",
                "retry_after_seconds": remaining,
            }

        started_at = datetime.now(tz=timezone.utc)
        store = get_store()
        try:
            store.ensure_schema()
            symbols = parse_symbols()
            companies = store.get_companies()
            existing_symbols = {c["symbol"] for c in companies}
            missing_symbols = [s for s in symbols if s not in existing_symbols]
            if missing_symbols:
                sync_dimensions_batch(symbols=missing_symbols, api_key=api_key, store=store)
            result = ingest_quotes_batch(symbols=symbols, api_key=api_key, store=store)
            finished_at = datetime.now(tz=timezone.utc)
            store.record_pipeline_run(
                run_id=f"live-{finished_at.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}",
                mode="live_refresh",
                status="success",
                symbols_processed=result["symbols_fetched"],
                records_written=result["symbols_fetched"] + result["candles_built"],
                anomalies_detected=result["anomalies_detected"],
                started_at=started_at,
                finished_at=finished_at,
                details={"source": "on_demand"},
            )
            _last_refresh_monotonic = time.monotonic()
            return {
                "status": "refreshed",
                "symbols_fetched": result["symbols_fetched"],
                "candles_built": result["candles_built"],
                "anomalies_detected": result["anomalies_detected"],
            }
        except Exception:
            logger.exception("On-demand live refresh failed")
            raise HTTPException(status_code=500, detail="Internal server error")
        finally:
            store.close()
