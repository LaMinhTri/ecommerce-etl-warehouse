"""End-to-end integration tests against a real PostgreSQL instance.

Skipped automatically when TEST_DATABASE_URL is not set. Executed in CI against
postgres:18-alpine to verify DDL, COPY staging, idempotent UPSERTs, analytical
views, and FastAPI KPI endpoints.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys
from typing import Iterator

from fastapi.testclient import TestClient
import psycopg
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.api import app
from src.etl import DataQualityThresholdError, apply_sql_scripts, process_batch_file
from src.generate_data import generate_batches

TEST_DSN = os.getenv("TEST_DATABASE_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="Set TEST_DATABASE_URL to run PostgreSQL integration tests",
)


@pytest.fixture
def db_conn() -> Iterator[psycopg.Connection]:
    assert TEST_DSN is not None
    with psycopg.connect(TEST_DSN) as conn:
        apply_sql_scripts(conn, PROJECT_ROOT / "sql")
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    fact_sales,
                    dim_customer,
                    dim_product,
                    stg_raw_orders,
                    quarantine_records,
                    etl_watermarks
                RESTART IDENTITY CASCADE
                """
            )
        conn.commit()
        yield conn


def _sample_record(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "order_id": "ORD-202607-90001",
        "order_item_id": "ORD-202607-90001-1",
        "order_timestamp": "2026-07-18T12:00:00Z",
        "customer_id": "CUST-90001",
        "customer_name": "Jordan Patel",
        "customer_email": "jordan.patel@example.com",
        "customer_country": "US",
        "customer_city": "Austin",
        "customer_segment": "standard",
        "product_id": "PROD-9001",
        "product_sku": "ELE-90001",
        "product_name": "USB-C GaN 100W Charger",
        "product_category": "Electronics",
        "product_brand": "Anker",
        "quantity": 2,
        "unit_price": "59.99",
        "discount_amount": "5.00",
        "currency": "USD",
        "order_status": "processing",
        "payment_method": "credit_card",
    }
    row.update(overrides)
    return row


def test_etl_load_is_watermarked_and_idempotent(
    db_conn: psycopg.Connection,
    tmp_path: Path,
) -> None:
    summaries = generate_batches(
        output_dir=tmp_path,
        months=[(2026, 7), (2026, 8)],
        rows_per_batch=60,
        anomaly_rate=0.10,
        duplicate_rate=0.05,
        seed=7,
    )

    first_metrics = [process_batch_file(db_conn, s.file_path) for s in summaries]
    assert all(m.status == "completed" and not m.skipped for m in first_metrics)

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), SUM(net_amount) FROM fact_sales")
        initial_count, initial_net = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM stg_raw_orders")
        assert cur.fetchone()[0] == 0

    assert initial_count == sum(m.rows_loaded for m in first_metrics)

    # Re-running without --force skips unchanged files via SHA-256 watermark.
    second_metrics = [process_batch_file(db_conn, s.file_path) for s in summaries]
    assert all(m.skipped for m in second_metrics)

    # Re-running with --force replays UPSERTs without duplicating facts or revenue.
    forced_metrics = [process_batch_file(db_conn, s.file_path, force=True) for s in summaries]
    assert all(m.status == "completed" for m in forced_metrics)

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), SUM(net_amount) FROM fact_sales")
        after_count, after_net = cur.fetchone()

    assert after_count == initial_count
    assert after_net == initial_net


def test_modified_batch_replays_status_update_in_place(
    db_conn: psycopg.Connection,
    tmp_path: Path,
) -> None:
    batch_file = tmp_path / "orders_patch.json"
    batch_file.write_text(json.dumps([_sample_record(order_status="processing")]), encoding="utf-8")

    process_batch_file(db_conn, batch_file)

    # Same order_item arrives later marked as returned; checksum changes so ETL replays it.
    batch_file.write_text(json.dumps([_sample_record(order_status="returned")]), encoding="utf-8")
    metrics = process_batch_file(db_conn, batch_file)
    assert metrics.status == "completed" and not metrics.skipped

    with db_conn.cursor() as cur:
        cur.execute("SELECT order_status, is_returned FROM fact_sales")
        rows = cur.fetchall()
        assert rows == [("returned", True)]

        cur.execute("SELECT line_return_rate_pct FROM vw_return_rates WHERE category = 'Electronics'")
        assert float(cur.fetchone()[0]) == 100.0


def test_quarantine_threshold_marks_watermark_failed(
    db_conn: psycopg.Connection,
    tmp_path: Path,
) -> None:
    bad_file = tmp_path / "corrupted_export.json"
    bad_file.write_text(
        json.dumps(
            [
                _sample_record(order_id=""),
                _sample_record(unit_price=-10.0),
                _sample_record(),
            ]
        ),
        encoding="utf-8",
    )

    with pytest.raises(DataQualityThresholdError):
        process_batch_file(db_conn, bad_file, max_quarantine_ratio=0.35)

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM fact_sales")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT status FROM etl_watermarks WHERE source_file = %s", (bad_file.name,))
        assert cur.fetchone()[0] == "failed"


def test_fastapi_kpi_endpoints_query_real_warehouse(
    db_conn: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert TEST_DSN is not None
    summaries = generate_batches(
        output_dir=tmp_path,
        months=[(2026, 6), (2026, 7), (2026, 8)],
        rows_per_batch=80,
        anomaly_rate=0.10,
        duplicate_rate=0.05,
        seed=11,
    )
    for summary in summaries:
        process_batch_file(db_conn, summary.file_path)

    monkeypatch.setenv("DATABASE_URL", TEST_DSN)
    with TestClient(app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["loaded_batches"] == 3

        revenue = client.get("/kpis/revenue")
        assert revenue.status_code == 200
        assert len(revenue.json()) == 3

        cohorts = client.get("/kpis/cohorts")
        assert cohorts.status_code == 200
        assert len(cohorts.json()) > 0

        quarantine = client.get("/kpis/quarantine-summary")
        assert quarantine.status_code == 200
        q_body = quarantine.json()
        assert q_body["total_quarantined"] > 0
        assert len(q_body["by_category"]) > 0

        top_products = client.get("/kpis/top-products?limit=5")
        assert top_products.status_code == 200
        assert len(top_products.json()) <= 5

        return_rates = client.get("/kpis/return-rates")
        assert return_rates.status_code == 200
        assert len(return_rates.json()) > 0
