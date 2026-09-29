# ecommerce-etl-warehouse

Incremental e-commerce ETL pipeline and PostgreSQL 18 star schema warehouse with a read-only FastAPI layer for KPI queries.

Raw CSV/JSON order batches land in `data/raw/`, get validated and deduplicated in Python (Pydantic v2), bulk-staged via PostgreSQL `COPY`, and promoted transactionally into `dim_date`, `dim_customer`, `dim_product`, and `fact_sales`. Bad rows are routed to `quarantine_records` with the original `JSONB` payload and an error category rather than halting clean rows—unless the batch exceeds the quarantine ratio circuit breaker (`ETL_MAX_QUARANTINE_RATIO`, default 35%).

## Running with Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

On startup:
1. `postgres` (`postgres:18-alpine`) initializes the schema and views from `sql/`.
2. `etl` generates sample CSV/JSON batches if `data/raw/` is empty and runs an incremental load.
3. `api` starts on `http://localhost:8000` (OpenAPI docs at `/docs`).

```bash
curl http://localhost:8000/health
curl http://localhost:8000/kpis/revenue
curl http://localhost:8000/kpis/cohorts
curl http://localhost:8000/kpis/quarantine-summary
```

To simulate a second incremental drop:

```bash
docker compose run --rm etl python -m src.generate_data --seed 99
docker compose run --rm etl python -m src.etl
```

## Local Setup & Tests

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Validation, deduplication, and dry-run unit tests (no DB needed)
python -m pytest tests/test_validators.py -v

# Dry-run extraction & validation locally
python -m src.etl --generate-if-empty --dry-run
```

Sample dry-run output on 4 generated batches (1,032 rows total, ~12% injected defects):

```text
[DRY-RUN] orders_batch_2026_05.csv  | extracted=256 valid=223 quarantined=27 deduplicated=6
[DRY-RUN] orders_batch_2026_06.json | extracted=262 valid=222 quarantined=28 deduplicated=12
[DRY-RUN] orders_batch_2026_07.csv  | extracted=253 valid=215 quarantined=35 deduplicated=3
[DRY-RUN] orders_batch_2026_08.json | extracted=261 valid=220 quarantined=30 deduplicated=11
```

Integration tests in `tests/test_integration.py` run against a real PostgreSQL instance (and automatically in GitHub Actions via a `postgres:18-alpine` service container):

```bash
TEST_DATABASE_URL=postgresql://dw_admin:changeme_dev_password@localhost:5432/ecommerce_dw \
  python -m pytest tests/test_integration.py -v
```

## API Endpoints

| Endpoint | Backing View / Table | Query Params |
| :--- | :--- | :--- |
| `GET /health` | `etl_watermarks` | — |
| `GET /kpis/revenue` | `vw_monthly_revenue` | `year`, `limit` |
| `GET /kpis/cohorts` | `vw_cohort_retention` | `max_months` |
| `GET /kpis/quarantine-summary` | `vw_quarantine_summary`, `etl_watermarks` | — |
| `GET /kpis/top-products` | `vw_top_products` | `category`, `limit` |
| `GET /kpis/return-rates` | `vw_return_rates` | `category`, `limit` |

All API connections come from a `psycopg_pool.ConnectionPool` configured with `conn.read_only = True`.

## Design Notes & Tradeoffs

- **Staging via `COPY` instead of `executemany`**: `src/etl.py` streams validated rows into `stg_raw_orders` using `cur.copy(... FROM STDIN)` and then runs set-based `INSERT ... ON CONFLICT DO UPDATE` queries to populate dimensions and `fact_sales`. Staging rows for a batch are deleted inside the same transaction after promotion.
- **Idempotency & watermarks**: Each file is tracked by `(pipeline_name, source_file)` + SHA-256 checksum in `etl_watermarks`. Unchanged completed files are skipped. If a file is modified (e.g., an upstream replay updates an order from `processing` to `returned`), the checksum changes and `fact_sales` updates in place on `(order_id, order_item_id)`.
- **Quarantine circuit breaker**: Individual malformed rows go to `quarantine_records`, but if a batch's invalid ratio exceeds `ETL_MAX_QUARANTINE_RATIO`, the load aborts before writing to `fact_sales` and marks the watermark `failed` so a broken export doesn't silently pollute KPIs.
- **Known limitations**:
  - `dim_customer` and `dim_product` use SCD Type 1 (overwrite with latest attributes, preserving earliest `first_order_date`). Historical customer segment or list-price changes aren't versioned.
  - Revenue views aggregate `net_amount` directly without multi-currency FX conversion; mixed-currency feeds would need a daily FX rates table before summing across currencies.
  - PostgreSQL 18 Docker images store cluster data under `/var/lib/postgresql/<major>/docker`, so `docker-compose.yml` mounts the named volume at `/var/lib/postgresql` rather than the older `/var/lib/postgresql/data` path.

## Layout

```text
ecommerce-etl-warehouse/
├── data/raw/                 # Incoming CSV/JSON batches
├── sql/
│   ├── 01_schema.sql         # Star schema, staging, quarantine, watermarks
│   └── 02_analytics.sql      # KPI SQL views
├── src/
│   ├── config.py
│   ├── generate_data.py
│   ├── validators.py
│   ├── etl.py
│   └── api.py
├── tests/
│   ├── test_validators.py    # Unit tests (no DB required)
│   └── test_integration.py   # Postgres 18 ETL + API integration tests
├── .github/workflows/ci.yml
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
