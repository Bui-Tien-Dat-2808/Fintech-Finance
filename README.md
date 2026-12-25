# Real-Time Financial Streaming Lakehouse Platform

**Live Production Dashboard:** [https://finnhub-financial-lakehouse.onrender.com/](https://finnhub-financial-lakehouse.onrender.com/)

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render-46E3B7.svg)](https://finnhub-financial-lakehouse.onrender.com/)
[![CI Pipeline](https://img.shields.io/badge/CI-24%20pytest%20passing-brightgreen)](https://github.com/Bui-Tien-Dat-2808/Fintech-Finance/actions)
[![Cloud Stack](https://img.shields.io/badge/Cloud-Render%20%7C%20Neon%20%7C%20R2-46E3B7)](render.yaml)
[![Orchestration](https://img.shields.io/badge/Orchestration-GH%20Actions%20%7C%20Airflow-teal)](.github/workflows/cloud_pipeline.yml)
[![Python](https://img.shields.io/badge/Python-3.11-blue)](https://www.python.org/)

A **Dual-Mode** real-time financial data platform serving live US equities and cryptocurrency analytics on **Render** (`0 VND` serverless cloud production), backed by **GitHub Actions**, **Cloudflare R2**, and **Neon Serverless Postgres**, with an optional local Docker streaming lakehouse stack (`Kafka + PySpark + Apache Iceberg + Trino + Airflow`).

---

## 🏛️ Cloud Production Architecture

```mermaid
flowchart LR
    API["Finnhub API & Binance Fallback<br/>(US Equities + 24/7 Crypto)"]

    subgraph CLOUD["Cloud 24/7 Serverless Production (Render — 0 VND)"]
        GHA["GitHub Actions Cron<br/>(5-min cadence + DB watermarks)"]
        R2["Cloudflare R2 (boto3 S3)<br/>Bronze JSON & Silver Parquet"]
        NEON["Neon Serverless Postgres<br/>(OHLCV/VWAP, Alerts, dim_company<br/>+ 7-Day Detail Retention)"]
        WEB["FastAPI + Chart.js Terminal<br/>(Render Free 512MB RAM)"]

        GHA --> R2
        GHA --> NEON
        NEON --> WEB
        WEB -. "On-Demand TTL Sync" .-> NEON
    end

    API --> GHA
    API -. "Live Refresh (120s TTL)" .-> WEB
```

---

## ⚡ Tech Stack Matrix

| Layer | Cloud Production (24/7 Live) | Local Docker Mode (Optional) |
| :--- | :--- | :--- |
| **Ingestion** | Finnhub REST `/quote` & `/stock/profile2` + Binance crypto fallback (`scripts/run_cloud_pipeline.py`) | Finnhub WebSocket Producer (fault-tolerant parser + crypto fractional volume) |
| **Messaging / Processing** | Serverless micro-batch Python / Pandas / PyArrow (5m OHLCV & VWAP + anomaly rules) | Apache Kafka 7.6.1 (+ DLQ `stock_trades_dlq`) & PySpark Structured Streaming 3.5.1 |
| **Object Storage** | **Cloudflare R2** (`boto3` S3 API, Bronze JSON + Silver Snappy Parquet) | MinIO S3 + Apache Iceberg v2 (Hive Metastore) |
| **Serving Warehouse** | **Neon Serverless Postgres** (SSL `require`, keepalive auto-recovery, composite indexes, 7-day retention) | Trino 480 federated SQL over Iceberg |
| **Orchestration** | **GitHub Actions Cron** (every 5 min, jitter-proof DB watermark for daily dim sync & pruning) | Apache Airflow 2.10.0 (compaction, dim sync, DQ, health monitor) |
| **Web & Visualization** | **FastAPI + Chart.js Terminal** deployed on **Render** (`web/Dockerfile`, `< 150 MB RAM`) | Apache Superset 4.0.0 (`localhost:8098`) |

---

## 💎 Core Engineering Highlights

- **Quantitative Financial Analytics (OHLCV & VWAP):** Computes Open, High, Low, Close, Volume, and Volume-Weighted Average Price ($\text{VWAP} = \frac{\sum P \times V}{\sum V}$) alongside rule-based market alert detection (price swings, intraday volatility, and heavy volume activity).
- **Resilient Serverless Pipeline:** DB-watermark scheduling in [`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py) prevents cron jitter from skipping daily dimension syncs or 7-day raw quote pruning, keeping Neon Postgres well under the 500 MB free limit.
- **Fault-Tolerant Streaming Core:** Edge schema validation with per-item Dead Letter Queue (`stock_trades_dlq`) isolation, fractional crypto volume support, and idempotent upserts across both cloud and local modes.
- **Hardened Render Web App:** Ultra-lean Docker image (`python:3.11-slim`, `< 150 MB RAM`), zero-DB liveness probe (`/api/health`) preserving Neon scale-to-zero, CSP security headers, per-IP rate limiting, and generic HTTP `500` error masking.

---

### REST API Endpoints

| Endpoint | Method | Purpose |
| :--- | :--- | :--- |
| `/` | `GET` | Live Financial Market Analytics Dashboard |
| `/api/health` | `GET` | Zero-DB liveness probe for Render & UptimeRobot (preserves Neon auto-suspend) |
| `/api/health/db` | `GET` | Database readiness probe executing `SELECT 1` (`200` / `503`) |
| `/api/overview` | `GET` | Watchlist KPIs, latest quotes, and sync status |
| `/api/candles` | `GET` | Chronological OHLCV & VWAP series (`?symbol=AAPL&limit=120`) |
| `/api/anomalies` | `GET` | Market alerts feed with optional `?severity=HIGH\|MEDIUM\|INFO` filter |
| `/api/companies` | `GET` | Asset profiles joined with latest prices and session returns |
| `/api/refresh` | `POST` | TTL-cached (`120s`) on-demand live quote sync |

---

## 📸 Live Web Dashboard

### 1. All Markets — Multi-Asset Relative Performance (`All` Filter)
Compare intraday relative returns across all 12 tracked equities and cryptocurrencies on one synchronized view.

<p align="center">
  <img src="images/dashboard-all-markets.png" alt="All Markets Multi-Asset Dashboard" width="900">
</p>

### 2. Crypto 24/7 Liquidity (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `BNBUSDT`, `XRPUSDT`)
Dedicated digital asset capital-flow view with real-time KPI recalculation and multi-coin performance comparison.

<p align="center">
  <img src="images/dashboard-crypto.png" alt="Crypto 24/7 Dashboard" width="900">
</p>

### 3. Single-Asset Price Action & VWAP Focus (`BTCUSDT`)
Clicking any individual symbol pill switches the primary chart to its dedicated Close Price vs. VWAP (or High/Low Band) view while keeping lower analytics panels intact.

<p align="center">
  <img src="images/dashboard-single-asset.png" alt="Single Asset Price and VWAP Chart" width="900">
</p>

### 4. Session Performance, Market Valuation Share & Alerts Feed
Cross-linked bar and donut charts paired with live market alerts and asset profiles.

<p align="center">
  <img src="images/dashboard-analytics.png" alt="Session Performance, Valuation Share, Alerts and Profiles" width="900">
</p>

---

## 📂 Project Structure

```text
.
├── .github/workflows/       # CI quality gate (ci.yml) & 24/7 cloud cron (cloud_pipeline.yml)
├── application/             # Streaming & health application services
├── domain/                  # Core entities & use cases (TradeEvent, StockCandle, DetectAnomaly)
├── infrastructure/
│   ├── database/            # Neon Postgres store (SSL, keepalive retry, retention prune)
│   ├── storage/             # Shared boto3 S3 client (Cloudflare R2 / S3-compatible)
│   ├── finnhub/             # WebSocket client & fault-tolerant parser
│   ├── kafka/, spark/, iceberg/  # Local streaming lakehouse adapters
├── interfaces/airflow/dags/ # Optional local Airflow maintenance & DQ DAGs
├── scripts/
│   ├── run_cloud_pipeline.py     # Cloud serverless orchestrator (R2 + Neon Postgres)
│   └── bootstrap_*.py            # Local Kafka / Iceberg bootstrap utilities
├── web/                     # Lean Render Web Service (FastAPI + Chart.js + Dockerfile)
├── tests/unit/              # Automated pytest unit suite (23 tests)
├── render.yaml              # Render Blueprint configuration
├── requirements-cloud.txt   # Lean GitHub Actions pipeline dependencies
├── docker-compose.yaml      # Optional local Docker stack
└── .env.example             # Environment variable template
```

---

## 🚀 Deployment & Local Quickstart

### Cloud Production (Render + Neon + Cloudflare R2 + GitHub Actions)
1. Configure GitHub Secrets: `FINNHUB_API_KEY`, `DATABASE_URL` (Neon `?sslmode=require`), and optionally `S3_ENDPOINT_URL`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` (Cloudflare R2).
2. Run **Actions → Cloud Financial Data Pipeline (`mode: full`)** to initialize tables and seed initial data.
3. Deploy on **Render** via **New → Blueprint** using [`render.yaml`](render.yaml) (set `DATABASE_URL` and `FINNHUB_API_KEY`).

### Local Run (Optional)
```bash
cp .env.example .env                    # Fill FINNHUB_API_KEY (and DATABASE_URL for cloud preview)
uvicorn web.server:app --port 8000      # Run web dashboard locally
docker compose up --build -d            # Or launch optional full local lakehouse stack
```

---

## 🧪 Automated Testing

```bash
pytest -v
```

```text
tests/unit/test_anomaly_detection.py    (3 passed)  # Block trade & price shock detection
tests/unit/test_cloud_pipeline.py       (7 passed)  # OHLCV/VWAP builder, 5-crypto watchlist, anomaly rules, S3 adapter
tests/unit/test_dead_letter.py          (1 passed)  # DLQ event serialization
tests/unit/test_finnhub_parser.py       (3 passed)  # Equity, fractional crypto volume, mixed malformed batches
tests/unit/test_settings.py             (1 passed)  # Env settings loader
tests/unit/test_stock_candle.py         (1 passed)  # Candle serialization
tests/unit/test_validate_trade.py       (2 passed)  # Domain trade validation
tests/unit/test_web_api.py              (6 passed)  # Health probes, multi-asset & single-asset API, error masking, UI security

============================= 24 passed in ~1.2s ==============================
```

---

## 📜 License

Distributed under the Apache 2.0 License.
