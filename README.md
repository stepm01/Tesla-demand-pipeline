# Tesla Demand Pipeline

An end-to-end demand planning data pipeline built with **Apache Airflow**, **ClickHouse**, and **Claude AI**. Demonstrates ETL orchestration, columnar database optimization, AI-powered data quality checks, and automated LLM-ready metadata generation.

## Architecture

```
Raw CSV Data
     │
     ▼
┌─────────────────────────────────────────┐
│           Apache Airflow                │
│                                         │
│  DAG 1: ingest_demand_data              │
│  ┌─────────┐  ┌──────────┐  ┌────────┐ │
│  │ Load    │  │ Load     │  │ Clean  │ │
│  │ Stores  │─▶│ Products │─▶│ & Load │ │
│  └─────────┘  └──────────┘  │ Sales  │ │
│                              └───┬────┘ │
│                                  │      │
│  DAG 2: data_quality_ai          ▼      │
│  ┌──────────┐  ┌───────────┐  ┌──────┐ │
│  │ Collect  │─▶│ Claude AI │─▶│Store │ │
│  │ Stats    │  │ Analysis  │  │Report│ │
│  └──────────┘  └───────────┘  └──────┘ │
│                                         │
│  DAG 3: generate_metadata               │
│  ┌──────────┐  ┌───────────┐  ┌──────┐ │
│  │ Extract  │─▶│ Claude AI │─▶│Save  │ │
│  │ Schema   │  │ Catalog   │  │JSON  │ │
│  └──────────┘  └───────────┘  └──────┘ │
└─────────────────────────────────────────┘
     │                              │
     ▼                              ▼
┌──────────┐                ┌──────────────┐
│ClickHouse│                │ catalog.json │
│ (OLAP)   │                │ (LLM-ready)  │
└──────────┘                └──────────────┘
     │
     ▼
┌──────────────────┐
│ Apache Iceberg   │
│ (Migration Demo) │
└──────────────────┘
```

## What This Demonstrates

| Capability | Implementation |
|---|---|
| **ETL Orchestration** | 3 Airflow DAGs with task dependencies, retries, XCom data passing |
| **Data Cleaning** | Deduplication, null imputation, type validation, anomaly flagging |
| **Columnar DB Optimization** | ClickHouse partitioning, ordering keys, materialized views |
| **AI Data Quality** | Claude analyzes table statistics and catches anomalies humans miss |
| **LLM-Ready Metadata** | Auto-generated semantic catalog any LLM can use as context |
| **Migration Planning** | ClickHouse → Apache Iceberg export with detailed migration plan |
| **Optimized SQL** | 6 analytical queries with ClickHouse-specific performance tuning |

## Quick Start
## Pipeline in Action

### All 3 DAGs Running Successfully
![Airflow DAGs](screenshots/airflow_dags.png)

### ClickHouse Query Output
![ClickHouse Query](screenshots/clickhouse_query.png)

### AI-Powered Data Quality Findings
![AI Quality](screenshots/ai_quality.png)

### Auto-Generated LLM-Ready Metadata Catalog
![Metadata Catalog](screenshots/metadata_catalog.png)

### Prerequisites
- Docker and Docker Compose
- An Anthropic API key (for AI quality checks and metadata generation)

### Setup

```bash
# Clone the repo
git clone https://github.com/stepm01/tesla-demand-pipeline.git
cd tesla-demand-pipeline

# Set your API
cp .env.example .env
# Edit .env and add your ANTHROPIC_API_KEY

# Generate seed data
python scripts/seed_data.py

# Start everything
docker-compose up -d

# Wait ~60 seconds for services to initialize
# Airflow UI: http://localhost:8080 (admin/admin)
# ClickHouse: http://localhost:8123
```

### Run the Pipeline

1. Open Airflow at `http://localhost:8080`
2. Login with `admin` / `admin`
3. Enable and trigger DAGs in this order:
   - `ingest_demand_data` — loads and cleans the data
   - `data_quality_ai` — runs AI quality checks
   - `generate_metadata` — creates the LLM-ready catalog

### Verify It Works

```bash
# Check ClickHouse data
docker exec -it tesla-demand-pipeline-clickhouse-1 \
  clickhouse-client --query "SELECT count() FROM daily_sales"

# Check quality reports
docker exec -it tesla-demand-pipeline-clickhouse-1 \
  clickhouse-client --query "SELECT severity, description FROM data_quality_reports ORDER BY run_date DESC"

# Check metadata catalog
cat metadata/catalog.json | python -m json.tool | head -50
```

## Project Structure

```
tesla-demand-pipeline/
├── docker-compose.yml          # Full stack: Airflow + ClickHouse + PostgreSQL + MinIO
├── .env.example                # API key template
├── dags/
│   ├── ingest_demand_data.py   # DAG 1: ETL pipeline
│   ├── data_quality_ai.py      # DAG 2: AI quality checks (Claude)
│   └── generate_metadata.py    # DAG 3: LLM-ready metadata (Claude)
├── sql/
│   ├── create_tables.sql       # ClickHouse schema with partitioning + materialized views
│   └── optimized_queries.sql   # 6 analytical queries with performance notes
├── scripts/
│   ├── seed_data.py            # Generates realistic demand data with intentional anomalies
│   └── iceberg_migration_demo.py  # Apache Iceberg migration prototype
├── data/                       # Generated CSV files (not committed)
├── metadata/
│   └── catalog.json            # AI-generated metadata catalog (created by DAG 3)
└── README.md
```

## The AI Differentiator

Most data pipelines stop at "load data into database." This pipeline goes further:

**AI Data Quality (DAG 2):** Sends table statistics to Claude, which catches anomalies that rule-based checks miss. For example, it detects that Store 13 has zero sales for 3 consecutive weeks in March 2024 — something a simple null check wouldn't catch but a human analyst would notice.

**LLM-Ready Metadata (DAG 3):** Auto-generates a semantic catalog that describes every table and column in business terms. Any LLM can read `catalog.json` and understand the warehouse without a human explaining it. This is what "AI/LLM-ready data" actually means: not just clean data, but data with enough context for an AI to use it correctly.

## ClickHouse Optimizations

The schema uses several ClickHouse-specific features:

- **Partitioning by month** (`PARTITION BY toYYYYMM(sale_date)`): Enables partition pruning for date-range queries
- **Ordering key** (`ORDER BY (store_id, sale_date, product_id)`): Matches common query patterns for fast sequential reads
- **Materialized views**: Pre-aggregate weekly and monthly rollups so dashboards read pre-computed data
- **SummingMergeTree**: Automatically merges rows with the same key, ideal for incremental aggregation

See `sql/optimized_queries.sql` for annotated examples including a slow vs. fast query comparison.

## Apache Iceberg Migration

The job description mentions exploring Apache Iceberg. The `scripts/iceberg_migration_demo.py` script:

1. Exports a ClickHouse table to Parquet
2. Defines the equivalent Iceberg schema
3. Analyzes tradeoffs (ClickHouse for hot data, Iceberg for cold/archive)
4. Generates a detailed migration plan with steps, timeline, and risks

**Recommended architecture:** Keep ClickHouse for real-time dashboards (last 90 days, sub-second queries) and use Iceberg on S3 for historical analysis, ML training data, and multi-engine access.

## What I'd Do With More Time

- Add a monitoring dashboard (Grafana or Metabase) connected to ClickHouse
- Implement incremental loads (only process new data, not full reload)
- Add dbt for transformation layer management
- Set up Slack alerts from the AI quality check DAG
- Build a simple query interface where users ask questions in natural language and the LLM uses `catalog.json` to write and execute SQL

## Tech Stack

- **Orchestration:** Apache Airflow 2.8
- **OLAP Database:** ClickHouse 24.1
- **AI/LLM:** Claude (Anthropic API)
- **Storage:** MinIO (S3-compatible, for Iceberg demo)
- **Containerization:** Docker Compose
- **Language:** Python
- **Data Format:** Apache Iceberg (migration prototype)

## Author

**Stepan Muradkhanyan**
- GitHub: [stepm01](https://github.com/stepm01)
- LinkedIn: [Stepan](https://linkedin.com/in/Stepan)
- Email: smuradkh@gmail.com