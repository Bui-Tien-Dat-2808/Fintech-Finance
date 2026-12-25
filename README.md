# Real-Time Financial Streaming Lakehouse Platform

An end-to-end **Dual-Mode Real-Time Financial Lakehouse & Market Analytics Platform** that ingests, validates, aggregates, and visualizes live equity and cryptocurrency market data (`AAPL`, `MSFT`, `AMZN`, `GOOGL`, `NVDA`, `TSLA`, `META`, `BINANCE:BTCUSDT`).

[![CI Pipeline](https://img.shields.io/badge/CI-pytest-brightgreen.svg)](.github/workflows/ci.yml)
[![Architecture](https://img.shields.io/badge/Architecture-Dual--Mode%20Lakehouse-017CEE.svg)](#architecture-dual-mode)
[![Cloud Deploy](https://img.shields.io/badge/Cloud-Render%20%7C%20Neon%20%7C%20R2-46E3B7.svg)](render.yaml)
[![Streaming](https://img.shields.io/badge/Streaming-PySpark%203.5-E25A1C.svg)](infrastructure/spark/streaming_job.py)
[![Query Engine](https://img.shields.io/badge/Query%20Engine-Trino%20480-DD00A1.svg)](docker/trino/catalog/iceberg.properties)
[![Orchestration](https://img.shields.io/badge/Orchestrator-Airflow%20%7C%20GH%20Actions-009688.svg)](interfaces/airflow/dags/dag_iceberg_lakehouse_maintenance.py)

---

## Architecture (Dual-Mode)

The platform runs in **Dual-Mode** from a single Clean Architecture codebase:
1. **Local Docker Mode (Enterprise Streaming Lakehouse):** Full containerized stack with Finnhub WebSocket ingestion, Apache Kafka (+ Dead Letter Queue), PySpark Structured Streaming, Apache Iceberg v2 on MinIO S3 (Hive Metastore), Trino, Apache Airflow, and Apache Superset.
2. **Cloud 24/7 Serverless Mode (Zero-Cost Production):** Scheduled GitHub Actions runner ([`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py)) ingesting Finnhub REST quotes (with Binance crypto fallback), archiving Bronze JSON & Silver Parquet to **Cloudflare R2**, loading OHLCV/VWAP candles & anomalies into **Neon Serverless Postgres** (with 7-day rolling retention), and serving a lean **FastAPI + Chart.js** financial dashboard on **Render** (`< 150 MB RAM`).

```mermaid
flowchart LR
    WS["Finnhub WebSocket<br/>(Real-Time Market Ticks)"]
    REST["Finnhub REST API<br/>(+ Binance Crypto Fallback)"]

    subgraph LOCAL["Mode 1: Local Docker (Enterprise Lakehouse)"]
        PROD["Idempotent Producer<br/>(Edge Validation)"] --> K["Kafka: stock_trades"]
        PROD -.-> DLQ["Kafka DLQ:<br/>stock_trades_dlq"]
        K --> SPK["PySpark Structured Streaming<br/>(1m OHLCV / VWAP + Anomalies)"]
        SPK --> ICE["Apache Iceberg v2 on MinIO S3<br/>(Hive Metastore Catalog)"]
        AF["Airflow 2.10<br/>(Compaction, Dim Sync, DQ, Health)"] -.-> ICE
        ICE --> TRI["Trino 480<br/>(Federated SQL)"]
        TRI --> SUP["Apache Superset<br/>(Live BI Dashboards)"]
    end

    subgraph CLOUD["Mode 2: Cloud 24/7 Serverless (0 VND)"]
        GHA["GitHub Actions Cron<br/>(scripts/run_cloud_pipeline.py)"] --> R2["Cloudflare R2<br/>(Bronze JSON / Silver Parquet)"]
        GHA --> NEON["Neon Serverless Postgres<br/>(OHLCV, Anomalies + 7d Retention)"]
        NEON --> WEB["FastAPI + Chart.js<br/>(Render Web Service < 150 MB RAM)"]
    end

    WS --> PROD
    REST --> GHA
```

| Layer | Local Docker Mode | Cloud 24/7 Serverless Mode |
| :--- | :--- | :--- |
| **Ingestion** | Finnhub WebSocket (`infrastructure/finnhub/`) | Finnhub REST `/quote` + Binance fallback (`scripts/run_cloud_pipeline.py`) |
| **Message Broker & DLQ** | Apache Kafka 7.6.1 (`stock_trades` + `stock_trades_dlq`) | Direct batch orchestration via GitHub Actions concurrency group |
| **Object Storage** | MinIO S3 (`s3a://warehouse/stock`) | **Cloudflare R2** (`boto3` S3 API, `$0` egress) |
| **Processing & Lakehouse** | PySpark 3.5.1 Structured Streaming + **Apache Iceberg v2** (Hive Metastore) | Python / PyArrow Silver Parquet + domain anomaly engine |
| **Warehouse & Query Engine** | **Trino 480** distributed SQL over Iceberg metadata | **Neon Serverless Postgres** (SSL, keepalive, 7-day rolling retention) |
| **Orchestration** | Apache Airflow 2.10 (`interfaces/airflow/dags/`) | GitHub Actions 5-min offset cron ([`cloud_pipeline.yml`](.github/workflows/cloud_pipeline.yml)) |
| **Serving & BI UI** | Apache Superset 4.0 + local FastAPI preview | **Render** Web Service ([`web/Dockerfile`](web/Dockerfile), FastAPI + Chart.js) |

---

## Key Features

- **Quantitative Streaming Analytics ([`infrastructure/spark/aggregator.py`](infrastructure/spark/aggregator.py), [`domain/use_cases/detect_anomaly.py`](domain/use_cases/detect_anomaly.py)):**
  - Processes continuous micro-batches with event-time watermarking and 1-minute tumbling windows to compute **OHLCV** candlesticks (`min_by`/`max_by` event timestamps) and continuous **VWAP** ($\sum(\text{Price} \times \text{Volume}) / \sum \text{Volume}$).
  - Rule-based anomaly detection flags institutional block trades ($\ge 50,000$ shares) and rapid price dislocations into dedicated Gold anomaly tables.
- **Resilient Ingestion & Zero-Loss Dead Letter Queue ([`domain/use_cases/validate_trade.py`](domain/use_cases/validate_trade.py), [`infrastructure/kafka/producer.py`](infrastructure/kafka/producer.py)):**
  - Enforces financial invariants at the edge (`price > 0`, `volume > 0`, valid timestamp) and operates an idempotent Kafka producer (`acks=all`, `enable.idempotence=true`).
  - Routes malformed JSON payloads and invariant violations to `stock_trades_dlq` alongside the original payload, failure reason, and ingestion timestamp—preventing streaming crashes without silent data drops.
- **Open Lakehouse Storage & Federated SQL ([`infrastructure/iceberg/table_manager.py`](infrastructure/iceberg/table_manager.py), [`docker/trino/catalog/iceberg.properties`](docker/trino/catalog/iceberg.properties)):**
  - Stores Silver cleaned ticks (`stock.raw_stream_data`), Gold 1m OHLCV/VWAP bars (`stock.aggregated_data`), Gold anomalies (`stock.market_anomalies`), and company dimensions (`stock.dim_company`) in **Apache Iceberg v2** with ACID transactions, snapshot isolation, and hidden partitioning (`day(trade_date)`, `symbol`).
  - Decouples storage from compute for concurrent PySpark writes and sub-second **Trino** analytical queries.
- **Autonomous Airflow Maintenance & Data Quality ([`interfaces/airflow/dags/`](interfaces/airflow/dags/)):**
  - `dag_iceberg_lakehouse_maintenance.py`: Eliminates the small-files problem via Trino `OPTIMIZE` compaction, snapshot expiration, and orphan file eviction.
  - `dag_finnhub_dimension_sync.py`: Syncs company profile and industry metadata from Finnhub REST into `stock.dim_company`.
  - `dag_data_quality_reconciliation.py`: Asserts financial constraints ($High \ge Low$, $High \ge Open$, $High \ge Close$, non-negative volumes).
  - `dag_pipeline_health_monitor.py`: Monitors connectivity across Kafka, Trino, Hive Metastore, and S3 storage.
- **Zero-Cost 24/7 Cloud Pipeline & Hardened Web API ([`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py), [`web/server.py`](web/server.py)):**
  - Runs every 5 minutes on an offset schedule (`2,304` calls/day across 8 symbols—under 3% of Finnhub's 60 calls/min free tier), archiving Bronze/Silver to Cloudflare R2 and applying 7-day rolling retention in Neon Postgres.
  - Serves a lightweight FastAPI + Chart.js dashboard (`< 150 MB RAM` on Render Free Tier) with `Content-Security-Policy` headers, per-IP rate limiting (`API_RATE_LIMIT_PER_MIN`), TTL-cached on-demand `/api/refresh`, and Neon SSL connection auto-recovery.
- **Clean Architecture & Automated CI Gate ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)):**
  - Separates framework-agnostic `domain/` entities and use cases from `application/`, `infrastructure/`, `interfaces/`, and `web/`.
  - Runs `pytest -v` on every push and pull request to `main`, covering domain validation, anomaly rules, DLQ serialization, Finnhub parsers, cloud pipeline orchestration, FastAPI endpoints, and Spark streaming transformations.

---

## Web API Endpoints

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/api/health` | `GET` | Zero-DB liveness probe for Render/UptimeRobot (preserves Neon auto-suspend) |
| `/api/health/db` | `GET` | Readiness probe executing `SELECT 1` against Postgres (`200` / `503`) |
| `/api/overview` | `GET` | Composite market KPIs, latest tracked asset summaries, and pipeline freshness |
| `/api/candles` | `GET` | OHLCV & VWAP candlestick series by `symbol` and `limit` (`1..500`) |
| `/api/anomalies` | `GET` | Detected block trades and price shocks filtered by `severity` (`HIGH`, `MEDIUM`, `INFO`) |
| `/api/companies` | `GET` | Company dimension profiles and industry metadata |
| `/api/refresh` | `POST` | Rate-limited, TTL-cached on-demand Finnhub quote refresh into Postgres |

---

## Repository Structure

```text
.
├── .github/workflows/
│   ├── ci.yml                               # Push/PR CI quality gate (pytest -v)
│   └── cloud_pipeline.yml                   # GitHub Actions 24/7 serverless cron pipeline
├── application/services/                    # StreamingService, PipelineHealthService
├── domain/
│   ├── entities/                            # TradeEvent, StockCandle, AnomalyEvent, DeadLetterEvent
│   └── use_cases/                           # IngestTrade, ValidateTrade, DetectAnomaly
├── infrastructure/
│   ├── database/postgres_store.py           # Neon Postgres Cloud Store (SSL, keepalive, auto-recovery)
│   ├── finnhub/                             # WebSocket client & fault-tolerant message parser
│   ├── kafka/                               # Idempotent KafkaTradeProducer (DLQ) & TopicAdmin
│   ├── spark/                               # SessionFactory (S3A), Transformer, OHLCV/VWAP Aggregator
│   ├── storage/s3_client.py                 # Shared boto3 S3 adapter (Cloudflare R2 / S3-compatible)
│   └── iceberg/                             # TableManager & IcebergStreamWriter
├── interfaces/airflow/dags/                 # Maintenance, Dim Sync, DQ Reconciliation, Health Monitor
├── docker/                                  # Service Dockerfiles & configs (Airflow, Hive, Spark, Trino, Superset, Producer, Postgres)
├── scripts/
│   ├── bootstrap_kafka_topic.py             # Provision Kafka data & DLQ topics
│   ├── bootstrap_iceberg.py                 # Provision Iceberg namespaces & Medallion tables
│   ├── run_producer.py & run_spark_streaming.py
│   ├── run_cloud_pipeline.py                # Serverless Cloud orchestrator (R2 + Neon Postgres)
│   ├── check_pipeline_health.py             # Multi-service health heartbeat
│   └── seed_demo_data.py                    # Historical OHLCV/VWAP & anomaly demo seeder
├── shared/                                  # Env-driven settings & structured logging
├── tests/
│   ├── unit/                                # Domain, parser, DLQ, cloud pipeline & FastAPI tests
│   └── integration/                         # Spark streaming transformation tests
├── web/
│   ├── Dockerfile & requirements-web.txt    # Slim Python 3.11 runtime (<150 MB RAM)
│   ├── server.py                            # FastAPI REST server & security middleware
│   ├── templates/index.html                 # Financial Terminal UI shell
│   └── static/                              # Responsive stylesheet & Chart.js dashboard controller
├── .env.example
├── docker-compose.yaml                      # Local enterprise multi-container topology
├── render.yaml                              # Render Blueprint for Cloud Web Service
├── pytest.ini
├── requirements.txt
└── requirements-cloud.txt
```

---

## Quick Start (Local Docker Mode)

### 1. Prerequisites
- Docker Engine & Docker Compose v2 (`v2.20+`)
- Python 3.10+ (for local development and running `pytest`)
- API Key: [Finnhub](https://finnhub.io/) (`FINNHUB_API_KEY`)

### 2. Configure Root `.env`
```bash
git clone https://github.com/Bui-Tien-Dat-2808/Fintech-Finance.git
cd Fintech-Finance
cp .env.example .env
```
Populate `FINNHUB_API_KEY` (and optional cloud credentials for R2/Neon) in `.env`. Never commit `.env` to Git.

### 3. Start Containers & Bootstrap Lakehouse
```bash
docker compose up -d --build

# Provision Kafka topics (stock_trades + stock_trades_dlq)
docker compose run --rm stock-producer python3 scripts/bootstrap_kafka_topic.py

# Provision Iceberg namespaces and Medallion tables
docker compose exec spark-master python3 scripts/bootstrap_iceberg.py

# (Optional) Seed historical demo candles and anomalies
python scripts/seed_demo_data.py
```

| Service | Local URL | Purpose |
| :--- | :--- | :--- |
| **Trino Query Engine** | `http://localhost:8080` | Distributed SQL over Iceberg (`user: trino`) |
| **Apache Superset** | `http://localhost:8098` | Real-time BI dashboards (`admin` / `admin`) |
| **Apache Airflow UI** | `http://localhost:8088` | Compaction, dimension sync, DQ & health DAGs (`admin` / `admin`) |
| **MinIO S3 Console** | `http://localhost:9001` | Inspect Iceberg warehouse buckets (`admin` / `admin12345`) |
| **MinIO S3 API** | `http://localhost:9000` | S3-compatible object storage endpoint |
| **Spark Master UI** | `http://localhost:8081` | PySpark Structured Streaming job monitoring |
| **Kafka Broker** | `localhost:29092` | External PLAINTEXT event streaming broker |
| **Local FastAPI Web UI** | `http://localhost:8000` | Run `uvicorn web.server:app --host 0.0.0.0 --port 8000` |

### 4. Run Automated Tests
```bash
pytest -v
```

### 5. Deploy 24/7 on Cloud (0 VND)
1. **GitHub Actions Pipeline:** Add repository secrets `FINNHUB_API_KEY` and `DATABASE_URL` (plus optional `S3_ENDPOINT_URL`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` for Cloudflare R2) and trigger **Cloud Financial Data Pipeline** (`mode: full`).
2. **Render Web Service:** Connect this repository via **New -> Blueprint** using [`render.yaml`](render.yaml) (builds [`web/Dockerfile`](web/Dockerfile), health check `/api/health`).

---

## License

This project is distributed under the Apache 2.0 License.
