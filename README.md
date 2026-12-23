# Real-Time Financial Streaming Lakehouse Platform

[![CI Pipeline](https://img.shields.io/badge/CI-pytest%20passing-brightgreen)](https://github.com/Bui-Tien-Dat-2808/Fintech-Finance/actions)
[![Architecture](https://img.shields.io/badge/Architecture-Dual--Mode%20Lakehouse-blue)](https://iceberg.apache.org/)
[![Cloud Deploy](https://img.shields.io/badge/Cloud-Render%20%7C%20Neon%20%7C%20R2-46E3B7)](render.yaml)
[![Streaming](https://img.shields.io/badge/Streaming-PySpark%203.5-critical)](https://spark.apache.org/)
[![Engine](https://img.shields.io/badge/Query%20Engine-Trino%20480-red)](https://trino.io/)
[![Orchestration](https://img.shields.io/badge/Orchestration-Airflow%20%7C%20GH%20Actions-teal)](https://airflow.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10%2B-blue)](https://www.python.org/)

An enterprise-grade, **Dual-Mode** real-time financial lakehouse platform running from a single codebase:
1. **Mode 1 — Local Docker Lakehouse:** Full streaming stack with **Finnhub WebSocket**, **Apache Kafka (+ DLQ)**, **PySpark Structured Streaming**, **Apache Iceberg v2**, **MinIO S3**, **Trino**, **Apache Airflow**, and **Apache Superset**.
2. **Mode 2 — Cloud 24/7 Serverless (0 VND on Render):** Scheduled **GitHub Actions** pipeline (`scripts/run_cloud_pipeline.py`) archiving Bronze JSON & Silver Parquet to **Cloudflare R2**, loading OHLCV/VWAP & anomalies into **Neon Serverless Postgres** (with 7-day detail retention), and serving a live **FastAPI Financial Dashboard** on **Render** (`render.yaml`, `< 150 MB RAM`).

---

## 🏛️ System Architecture

<p align="center">
  <img src="images/architecture.png" alt="Platform Architecture Diagram" width="850">
</p>

```text
  [ Finnhub WebSocket ] (Real-time Market Ticks)
           │
           ▼
  [ Ingestion Producer ] ────(Malformed / Invariant Violations)────► [ Kafka DLQ: stock_trades_dlq ]
           │ (Idempotent, acks=all)
           ▼
  [ Kafka Topic: stock_trades ]
           │
           ▼
  [ PySpark Structured Streaming ] (Event-time Watermarking & 1-min Windows)
     ├── Tier 1: Silver Cleaned Trades   ──► iceberg.stock.raw_stream_data
     ├── Tier 2: Gold OHLCV & VWAP Bars  ──► iceberg.stock.aggregated_data
     └── Tier 3: Gold Market Anomalies   ──► iceberg.stock.market_anomalies
           │
           ▼
  ┌────────────────────────────────────────────────────────────────────────┐
  │              Apache Iceberg v2 (Hive Metastore Catalog)                │
  │                  Storage Layer: MinIO S3 Object Store                  │
  │                                                                        │
  │   • stock.raw_stream_data    (Silver: Partitioned by Day, Symbol)      │
  │   • stock.aggregated_data    (Gold: 1m OHLCV & VWAP Metrics)           │
  │   • stock.market_anomalies   (Gold: Block trades & Price dislocations) │
  │   • stock.dim_company        (Dimension: Company Profile & Industry)   │
  └────────────────────────────────────────────────────────────────────────┘
           ▲                                                ▲
           │ (Sub-second Distributed SQL)                   │ (Compaction & Quality Maintenance)
     [ Trino 480 ]                                    [ Apache Airflow 2.10 ]
           │                                          • iceberg_lakehouse_maintenance
           ▼                                          • finnhub_dimension_sync
  [ Apache Superset ]                                 • data_quality_reconciliation
 (Live BI Dashboards)                                 • pipeline_health_monitor
```

---

## ⚡ Tech Stack & Component Matrix

| Layer | Technology | Version | Purpose & Technical Scope |
| :--- | :--- | :--- | :--- |
| **Ingestion** | Python / WebSockets | 3.11 | Non-blocking tick ingestion from Finnhub API; domain schema validation |
| **Message Broker** | Apache Kafka | 7.6.1 | Event streaming backbone; idempotent producer (`acks=all`), Snappy compression |
| **DLQ Isolation** | Kafka Topic (`dlq`) | 7.6.1 | Dead Letter Queue capturing schema violations with failure stack traces |
| **Stream Processing** | PySpark Structured Streaming | 3.5.1 | Event-time watermarking, 1-minute tumbling windows, OHLCV/VWAP computation |
| **Lakehouse Format** | Apache Iceberg | v2 Spec | ACID transactions, hidden partitioning, schema evolution, snapshot isolation |
| **Object Storage** | MinIO | Latest | S3-compatible cloud object storage (`s3a://warehouse/stock`) |
| **Metastore** | Hive Metastore + PostgreSQL | 3.1.3 | Centralized ACID metadata catalog for Spark and Trino engines |
| **Query Engine** | Trino | 480 | Distributed federated SQL engine over Iceberg metadata |
| **Workflow Engine** | Apache Airflow | 2.10.0 | Table compaction (`OPTIMIZE`), snapshot pruning, dimension REST sync, DQ tests |
| **Visualization** | Apache Superset | 4.0.0 | Real-time BI dashboards, trendlines, and institutional anomaly monitoring |

---

## 💎 Core Engineering Highlights

### 1. Quantitative Financial Analytics (OHLCV & VWAP)
Processes continuous micro-batches using event-time tumbling windows with watermarking to eliminate late-arriving trade skew:
- **Open / Close**: Price determined by event timestamp boundaries (`min_by(price, trade_timestamp)`, `max_by(...)`).
- **High / Low**: Maximum and minimum executed tick price in the window.
- **VWAP (Volume-Weighted Average Price)**: Continuous formula computed in-stream:
  $$\text{VWAP} = \frac{\sum (\text{Price} \times \text{Volume})}{\sum \text{Volume}}$$
- **Rule-based Anomaly Engine**: Detects institutional block trades ($\ge 50,000$ shares) and rapid price dislocations into a dedicated Gold anomaly table.

### 2. Resilient Ingestion & Zero-Loss Dead Letter Queue (DLQ)
- **Invariant Validation**: Enforces financial integrity at the edge (`price > 0`, `volume > 0`, valid ISO timestamp).
- **Dead Letter Routing**: Invalid JSON payloads or invariant violations are routed immediately to `stock_trades_dlq` alongside original payload, failure reason, and ingestion timestamp. Prevents streaming job crashes without silent data drops.
- **Idempotency**: Kafka producer operates with `enable.idempotence=true` to guarantee exactly-once delivery semantics to the broker.

### 3. Open Lakehouse Architecture (Iceberg v2 on MinIO S3)
- Replaces legacy Hive tables and POSIX file paths with **Apache Iceberg v2 format** backed by **MinIO S3 Object Storage**.
- Decouples storage from compute, allowing concurrent read/write operations from PySpark and Trino without table lock contention.
- Uses **Hidden Partitioning** (`day(trade_date)`, `symbol`) to prune file scans during query execution.

### 4. Production Airflow Orchestration & Autonomous Maintenance
Eliminates the "Small Files Problem" inherent to streaming ingestion via automated maintenance DAGs:
1. **`iceberg_lakehouse_maintenance`**: Executes Trino table compaction (`ALTER TABLE ... EXECUTE optimize`), expires old snapshots, and evicts orphan data files.
2. **`finnhub_dimension_sync`**: Ingests company profile and industry metadata from Finnhub REST into `stock.dim_company` (Star Schema enrichment).
3. **`data_quality_reconciliation`**: Asserts financial constraints ($High \ge Low$, $High \ge Open$, $High \ge Close$, non-negative volumes).
4. **`pipeline_health_monitor`**: Monitors connection health across Kafka, Trino, Hive Metastore, and MinIO.

---

## 📂 Project Structure

```text
.
├── application/             # Application orchestration & streaming runners
│   └── services/            # StreamingService, PipelineHealthService
├── domain/                  # Pure domain logic (independent of frameworks)
│   ├── entities/            # TradeEvent, StockCandle, AnomalyEvent, DeadLetterEvent
│   └── use_cases/           # IngestTrade, ValidateTrade, DetectAnomaly
├── infrastructure/          # Adapters and external integrations
│   ├── database/            # Neon Postgres Cloud Store (SSL, keepalive, auto-recovery)
│   ├── finnhub/             # Finnhub WebSocket client & fault-tolerant message parser
│   ├── kafka/               # KafkaTradeProducer (DLQ enabled), TopicAdmin
│   ├── spark/               # SessionFactory (S3A), Transformer, TradeAggregator (OHLCV/VWAP)
│   ├── storage/             # Shared boto3 S3 client (Cloudflare R2 / S3-compatible)
│   └── iceberg/             # TableManager, IcebergStreamWriter
├── interfaces/              # Orchestration & boundary layers
│   └── airflow/dags/        # Production DAGs: Maintenance, Dim Sync, DQ, Monitor
├── web/                     # Lean Render Cloud Web App (FastAPI + Financial Dashboard)
│   ├── Dockerfile           # Python 3.11-slim (<150MB RAM, Render Free Tier ready)
│   ├── requirements-web.txt # Minimal web runtime dependencies
│   ├── server.py            # REST API (/api/health, /api/overview, /api/candles, /api/anomalies)
│   ├── templates/index.html # Real-time Financial Terminal UI
│   └── static/              # Stylesheet and Chart.js dashboard controller
├── .github/workflows/       # CI quality gate & 24/7 Cloud Serverless cron pipeline
├── docker/                  # Service Dockerfiles & configuration
│   ├── airflow/             # Airflow image with Trino & Requests providers
│   ├── hive/                # Hive Metastore with PostgreSQL JDBC & S3A jars
│   ├── minio/               # S3 bucket initialization scripts
│   ├── spark/               # PySpark streaming worker & master images
│   ├── trino/               # Trino with Iceberg S3 catalog configuration
│   └── superset/            # Superset image with Trino driver & bootstrap scripts
├── scripts/                 # Operations, bootstrap, and cloud CLI utilities
│   ├── bootstrap_kafka_topic.py   # Kafka topic provisioner
│   ├── bootstrap_iceberg.py       # Iceberg schema & table DDL provisioner
│   ├── check_pipeline_health.py   # Multi-service health heartbeat
│   ├── run_cloud_pipeline.py      # Serverless Cloud orchestrator (R2 + Neon Postgres)
│   └── seed_demo_data.py          # Realistic historical candle & anomaly generator
├── tests/                   # Automated test suites
│   ├── unit/                # Domain, parser, cloud pipeline, and FastAPI endpoint tests
│   └── integration/         # Spark streaming transformation & DLQ tests
├── docker-compose.yaml      # Local enterprise multi-container topology
├── render.yaml              # Render Blueprint for Cloud Web Service
├── requirements-cloud.txt   # Lean GitHub Actions cloud pipeline dependencies
├── pytest.ini               # Pytest configuration
└── .env.example             # Environment template (Local + Cloud)
```

---

## 🚀 Quickstart

### 1. Prerequisites
- **Docker Engine** & **Docker Compose v2** (v2.20+)
- **Python 3.10+**
- **Finnhub API Key** (Free tier from [finnhub.io](https://finnhub.io))

### 2. Configure Environment
```bash
cp .env.example .env
# Edit .env and supply your FINNHUB_API_KEY
```

### 3. Start Infrastructure Stack
```bash
docker compose up --build -d
```

### 4. Bootstrap Lakehouse Schema & Topics
```bash
# Provision Kafka topics (data topic + DLQ topic)
docker compose run --rm stock-producer python3 scripts/bootstrap_kafka_topic.py

# Provision Iceberg namespaces and Medallion tables
docker compose exec spark-master python3 scripts/bootstrap_iceberg.py
```

### 5. (Optional) Populate Demo Data
For offline presentation or immediate BI dashboard visualization with historical OHLCV/VWAP candles:
```bash
python scripts/seed_demo_data.py
```

### 6. Cloud 24/7 Deployment (Render + Neon Postgres + Cloudflare R2 + GitHub Actions)
- **Pipeline Runner:** Configure GitHub Actions Secrets (`FINNHUB_API_KEY`, `DATABASE_URL`, and optionally `S3_ENDPOINT_URL`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`) and trigger **Cloud Financial Data Pipeline** (`mode: full`).
- **Render Web Service:** Connect this repository via **New -> Blueprint** using [`render.yaml`](render.yaml) (Dockerfile: `web/Dockerfile`, Health Check: `/api/health`).
- **Local Web Preview:**
  ```bash
  uvicorn web.server:app --host 0.0.0.0 --port 8000
  ```

---

## 🌐 Service Catalog & Endpoints

| Service | Port | Endpoint URL | Default Credentials |
| :--- | :--- | :--- | :--- |
| **Trino Query Engine** | `8080` | [http://localhost:8080](http://localhost:8080) | User: `trino` |
| **MinIO S3 Console** | `9001` | [http://localhost:9001](http://localhost:9001) | `admin` / `admin12345` |
| **MinIO S3 API** | `9000` | `http://localhost:9000` | Access key / Secret key |
| **Apache Airflow** | `8088` | [http://localhost:8088](http://localhost:8088) | `admin` / `admin` |
| **Apache Superset** | `8098` | [http://localhost:8098](http://localhost:8098) | `admin` / `admin` |
| **Spark Master UI** | `8081` | [http://localhost:8081](http://localhost:8081) | None |
| **Kafka Broker** | `9092` / `29092` | `localhost:29092` | Internal PLAINTEXT |

---

## 📊 Analytical Queries (Trino SQL)

Connect to Trino (`docker compose exec trino trino`) or run queries in Apache Superset SQL Lab:

### 1. Real-Time OHLCV & VWAP Candlestick Bars
```sql
SELECT
    symbol,
    window_start,
    open_price,
    high_price,
    low_price,
    close_price,
    vwap,
    total_volume,
    trade_count
FROM iceberg.stock.aggregated_data
ORDER BY window_start DESC
LIMIT 20;
```

### 2. Star Schema Analysis: Aggregated Fact Trades Joined with Dim Company
```sql
SELECT
    c.company_name,
    c.finnhub_industry,
    c.market_capitalization,
    a.symbol,
    a.window_start,
    a.close_price,
    a.vwap,
    a.total_volume
FROM iceberg.stock.aggregated_data a
JOIN iceberg.stock.dim_company c ON a.symbol = c.symbol
WHERE a.trade_date = CURRENT_DATE
ORDER BY a.total_volume DESC
LIMIT 50;
```

### 3. Market Anomalies (Institutional Block Trades & Price Shocks)
```sql
SELECT
    symbol,
    trade_timestamp,
    price,
    volume,
    anomaly_type,
    description,
    severity
FROM iceberg.stock.market_anomalies
ORDER BY trade_timestamp DESC
LIMIT 25;
```

---

## 📈 Real-Time BI Dashboards & Analytical Results

The platform delivers production-grade analytical dashboards connected directly to the **Trino** distributed SQL engine (`trino://trino@trino:8080/iceberg/stock`), visualizing streaming metrics processed through the Medallion Lakehouse tiers in **Apache Superset**:

### 1. Market Liquidity & Trading Volume by Symbol
Visualizes real-time aggregated trading volumes across active assets (`AAPL`, `GOOGL`, `MSFT`, `AMZN`, `BINANCE:BTCUSDT`), enabling rapid detection of high-activity periods and market depth across 1-minute event windows.

<p align="center">
  <img src="images/image-1.jpg" alt="Trading Volume by Stock Symbol" width="850">
</p>

### 2. Capital Turnover & Market Share Breakdown
A dynamic donut visualization displaying proportional trade value and liquidity allocation across tracked equities and cryptocurrency pairs.

<p align="center">
  <img src="images/image-2.jpg" alt="Traded Value Distribution" width="850">
</p>

### 3. Real-Time Silver Stream Ingestion Audit
A live tabular micro-batch inspection view in Superset displaying raw execution timestamps, symbols, tick prices, and deduplicated volumes queried directly from the Iceberg Silver layer (`iceberg.stock.raw_stream_data`).

<p align="center">
  <img src="images/image.jpg" alt="Real-Time Trade Feed Table" width="850">
</p>

---

## 🧪 Automated Testing

Execute the test suite with `pytest`:

```bash
pytest -v
```

```text
tests/unit/test_anomaly_detection.py::test_detect_large_block_trade PASSED
tests/unit/test_anomaly_detection.py::test_detect_extreme_price_movement PASSED
tests/unit/test_anomaly_detection.py::test_normal_trade_has_no_anomaly PASSED
tests/unit/test_dead_letter.py::test_dead_letter_serialization PASSED
tests/unit/test_finnhub_parser.py::test_finnhub_message_parser_parses_trade_events PASSED
tests/unit/test_settings.py::test_settings_from_env PASSED
tests/unit/test_stock_candle.py::test_stock_candle_serialization PASSED
tests/unit/test_validate_trade.py::test_validate_trade_accepts_valid_trade PASSED
tests/unit/test_validate_trade.py::test_validate_trade_rejects_non_positive_price PASSED

============================== 9 passed in 0.11s ==============================
```

---

## 📜 License

Distributed under the Apache 2.0 License.
