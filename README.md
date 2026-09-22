# Automated E-Commerce ETL & Star Schema Data Warehouse

A production-style **Python 3.11+ & PostgreSQL 18** incremental ETL pipeline, Star Schema data warehouse, and lightweight read-only FastAPI analytics service.

## Architecture Overview

```text
  Messy Raw Batches (CSV / JSON)
        │
        ▼
  [src/etl.py] ── SHA-256 Watermark Check (etl_watermarks)
        │
        ▼
  [src/validators.py] (Pydantic v2)
        ├── Invalid rows ──────────► quarantine_records (JSONB payload + error_category)
        └── Clean & deduplicated ──► stg_raw_orders
                                          │
                                          ▼  (Transactional Idempotent UPSERTs)
                              ┌───────────────────────────┐
                              │  PostgreSQL 18 Warehouse  │
                              │  • dim_date               │
                              │  • dim_customer           │
                              │  • dim_product            │
                              │  • fact_sales             │
                              └─────────────┬─────────────┘
                                            │
                                            ▼  (Analytical SQL Views)
                              [src/api.py] FastAPI KPI Service
```

## Key Features

- **Star Schema Data Warehouse (`sql/01_schema.sql`)**: Normalized `dim_date`, `dim_customer`, `dim_product`, and `fact_sales` with generated `gross_amount` / `net_amount` columns, strict check constraints, and composite uniqueness `(order_id, order_item_id)` for idempotent loads.
- **Analytical SQL Views (`sql/02_analytics.sql`)**: Ready-to-query views for monthly revenue & MoM growth (`vw_monthly_revenue`), customer cohort retention (`vw_cohort_retention`), top products (`vw_top_products`), category return rates (`vw_return_rates`), and quarantine metrics (`vw_quarantine_summary`).
- **Strict Pydantic v2 Validation & Quarantine (`src/validators.py`)**: Normalizes messy casing/whitespace/timestamps, deduplicates replays within a batch (last-write-wins), and routes bad rows (null IDs, negative prices, zero/negative quantities, bad timestamps, invalid currencies/statuses, excessive discounts) to `quarantine_records`.
- **Watermarked Incremental Loading (`src/etl.py`)**: Tracks per-file SHA-256 checksums and execution metrics in `etl_watermarks`. Unchanged completed batches are skipped; modified or previously failed batches replay cleanly via transactional `ON CONFLICT DO UPDATE` UPSERTs.
- **Read-Only Analytics API (`src/api.py`)**: FastAPI + Uvicorn service enforcing read-only PostgreSQL connections (`conn.read_only = True`) and exposing KPI endpoints backed directly by the warehouse views.

## Project Structure

```text
ecommerce-etl-warehouse/
├── data/
│   └── raw/                  # Generated messy CSV/JSON batches
├── sql/
│   ├── 01_schema.sql         # Star Schema DDL + staging, quarantine, & watermark tables
│   └── 02_analytics.sql      # Analytical SQL views
├── src/
│   ├── __init__.py
│   ├── config.py             # Environment-driven DB & pipeline settings
│   ├── generate_data.py      # Messy synthetic CSV/JSON batch generator
│   ├── validators.py         # Pydantic v2 models, deduplication, & quarantine routing
│   ├── etl.py                # Incremental watermarked ETL runner
│   └── api.py                # Lightweight read-only FastAPI KPI service
├── tests/
│   └── test_validators.py    # Unit tests for validation, deduplication, & quarantine
├── .github/
│   └── workflows/
│       └── ci.yml            # GitHub Actions pytest workflow
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Quick Start (Docker Compose)

1. Copy the example environment file:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL 18, run the ETL loader (auto-generates synthetic messy batches if `data/raw/` is empty), and launch the FastAPI analytics service:
   ```bash
   docker compose up --build
   ```
3. Query the Analytics API (interactive Swagger docs at `http://localhost:8000/docs`):
   ```bash
   curl http://localhost:8000/health
   curl http://localhost:8000/kpis/revenue
   curl http://localhost:8000/kpis/cohorts
   curl http://localhost:8000/kpis/quarantine-summary
   ```

To drop in fresh batches and trigger another incremental ETL run:
```bash
docker compose run --rm etl python -m src.generate_data --seed 99
docker compose run --rm etl python -m src.etl
```

## Local Development & Testing

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Run unit tests (no database required)
python -m pytest -v

# Generate synthetic messy CSV & JSON batches into data/raw/
python -m src.generate_data --rows-per-batch 250 --anomaly-rate 0.12

# Validate batches locally without touching PostgreSQL
python -m src.etl --dry-run
```

## Analytics API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Verifies PostgreSQL connectivity and reports completed ETL batch count |
| `GET` | `/kpis/revenue` | Monthly revenue, orders, AOV, return rate, and MoM growth (`?year=&limit=`) |
| `GET` | `/kpis/cohorts` | Monthly customer acquisition cohort retention (`?max_months=`) |
| `GET` | `/kpis/quarantine-summary` | Quarantined row totals, quarantine rate, and breakdown by error category |
| `GET` | `/kpis/top-products` | Top products ranked by net revenue (`?category=&limit=`) |
| `GET` | `/kpis/return-rates` | Monthly return rates by product category (`?category=&limit=`) |
