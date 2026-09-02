"""Lightweight read-only FastAPI service exposing warehouse KPI endpoints."""

from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Iterator

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from psycopg.rows import dict_row
from pydantic import BaseModel

from src.config import configure_logging, load_settings

settings = load_settings()
configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="E-Commerce Data Warehouse Analytics API",
    description="Read-only KPI endpoints backed by the PostgreSQL Star Schema warehouse.",
    version="1.0.0",
)


def get_db() -> Iterator[psycopg.Connection[dict[str, Any]]]:
    """Yield a short-lived, read-only PostgreSQL connection."""
    try:
        conn = psycopg.connect(
            settings.database_url,
            row_factory=dict_row,
            connect_timeout=5,
        )
        conn.read_only = True
    except psycopg.Error as exc:
        logger.error("Database connection failed: %s", exc)
        raise HTTPException(status_code=503, detail="Data warehouse is unavailable") from exc

    try:
        yield conn
    finally:
        conn.close()


# -----------------------------------------------------------------------------
# Response Schemas
# -----------------------------------------------------------------------------


class HealthResponse(BaseModel):
    status: str
    database: str
    loaded_batches: int
    last_etl_completed_at: datetime | None


class MonthlyRevenueItem(BaseModel):
    revenue_month: date
    year: int
    month: int
    total_orders: int
    total_line_items: int
    active_customers: int
    gross_revenue: Decimal
    total_discounts: Decimal
    net_revenue: Decimal
    returned_revenue: Decimal
    avg_order_value: Decimal
    return_rate_pct: Decimal
    mom_revenue_growth_pct: Decimal | None


class CohortRetentionItem(BaseModel):
    cohort_month: date
    order_month: date
    months_since_acquisition: int
    cohort_size: int
    active_customers: int
    retention_rate_pct: Decimal
    cohort_revenue: Decimal


class QuarantineCategoryItem(BaseModel):
    error_category: str
    record_count: int
    affected_files: int
    first_seen_at: datetime
    last_seen_at: datetime


class QuarantineSummaryResponse(BaseModel):
    total_quarantined: int
    total_extracted: int
    total_loaded: int
    total_deduplicated: int
    quarantine_rate_pct: Decimal
    by_category: list[QuarantineCategoryItem]


class TopProductItem(BaseModel):
    revenue_rank: int
    product_id: str
    sku: str | None
    product_name: str
    category: str
    brand: str | None
    order_count: int
    units_sold: int
    gross_revenue: Decimal
    net_revenue: Decimal
    returned_units: int
    return_rate_pct: Decimal


class ReturnRateItem(BaseModel):
    sales_month: date
    category: str
    total_line_items: int
    returned_line_items: int
    line_return_rate_pct: Decimal
    total_units: int
    returned_units: int
    returned_revenue: Decimal


# -----------------------------------------------------------------------------
# Endpoints
# -----------------------------------------------------------------------------


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health_check(
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> HealthResponse:
    """Verify PostgreSQL connectivity and report recent ETL watermark status."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'completed') AS loaded_batches,
                    MAX(completed_at) FILTER (WHERE status = 'completed') AS last_etl_completed_at
                FROM etl_watermarks
                """
            )
            row = cur.fetchone() or {"loaded_batches": 0, "last_etl_completed_at": None}
    except psycopg.Error as exc:
        logger.error("Health check query failed: %s", exc)
        raise HTTPException(status_code=503, detail="Warehouse schema not ready") from exc

    return HealthResponse(
        status="ok",
        database="connected",
        loaded_batches=int(row["loaded_batches"] or 0),
        last_etl_completed_at=row["last_etl_completed_at"],
    )


@app.get("/kpis/revenue", response_model=list[MonthlyRevenueItem], tags=["KPIs"])
def get_monthly_revenue(
    year: int | None = Query(default=None, ge=2000, le=2100, description="Filter by calendar year"),
    limit: int = Query(default=12, ge=1, le=120, description="Maximum months to return"),
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> list[dict[str, Any]]:
    """Return monthly revenue, order volume, AOV, return rate, and MoM growth."""
    sql = """
        SELECT
            revenue_month, year, month, total_orders, total_line_items,
            active_customers, gross_revenue, total_discounts, net_revenue,
            returned_revenue, avg_order_value, return_rate_pct, mom_revenue_growth_pct
        FROM vw_monthly_revenue
        WHERE (%s::SMALLINT IS NULL OR year = %s::SMALLINT)
        ORDER BY revenue_month DESC
        LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (year, year, limit))
        return cur.fetchall()


@app.get("/kpis/cohorts", response_model=list[CohortRetentionItem], tags=["KPIs"])
def get_cohort_retention(
    max_months: int = Query(
        default=12,
        ge=0,
        le=60,
        description="Maximum months since acquisition to include",
    ),
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> list[dict[str, Any]]:
    """Return monthly customer acquisition cohort retention metrics."""
    sql = """
        SELECT
            cohort_month, order_month, months_since_acquisition,
            cohort_size, active_customers, retention_rate_pct, cohort_revenue
        FROM vw_cohort_retention
        WHERE months_since_acquisition <= %s
        ORDER BY cohort_month DESC, months_since_acquisition ASC
    """
    with conn.cursor() as cur:
        cur.execute(sql, (max_months,))
        return cur.fetchall()


@app.get("/kpis/quarantine-summary", response_model=QuarantineSummaryResponse, tags=["Data Quality"])
def get_quarantine_summary(
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> QuarantineSummaryResponse:
    """Return quarantined row counts by error category alongside overall ETL volume."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COALESCE(SUM(rows_extracted), 0) AS total_extracted,
                COALESCE(SUM(rows_loaded), 0) AS total_loaded,
                COALESCE(SUM(rows_quarantined), 0) AS total_quarantined_wm,
                COALESCE(SUM(rows_deduplicated), 0) AS total_deduplicated
            FROM etl_watermarks
            WHERE status = 'completed'
            """
        )
        wm_totals = cur.fetchone() or {}

        cur.execute(
            """
            SELECT
                error_category,
                record_count,
                affected_files,
                first_seen_at,
                last_seen_at
            FROM vw_quarantine_summary
            """
        )
        categories = cur.fetchall()

    total_quarantined = sum(int(row["record_count"]) for row in categories)
    total_extracted = int(wm_totals.get("total_extracted") or 0)
    total_loaded = int(wm_totals.get("total_loaded") or 0)
    total_deduplicated = int(wm_totals.get("total_deduplicated") or 0)

    quarantine_rate = (
        (Decimal(total_quarantined) * Decimal("100") / Decimal(total_extracted)).quantize(
            Decimal("0.01")
        )
        if total_extracted > 0
        else Decimal("0.00")
    )

    return QuarantineSummaryResponse(
        total_quarantined=total_quarantined,
        total_extracted=total_extracted,
        total_loaded=total_loaded,
        total_deduplicated=total_deduplicated,
        quarantine_rate_pct=quarantine_rate,
        by_category=[QuarantineCategoryItem(**row) for row in categories],
    )


@app.get("/kpis/top-products", response_model=list[TopProductItem], tags=["KPIs"])
def get_top_products(
    category: str | None = Query(default=None, description="Optional product category filter"),
    limit: int = Query(default=10, ge=1, le=100, description="Number of top products to return"),
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> list[dict[str, Any]]:
    """Return top-performing products ranked by net revenue."""
    sql = """
        SELECT
            revenue_rank, product_id, sku, product_name, category, brand,
            order_count, units_sold, gross_revenue, net_revenue,
            returned_units, return_rate_pct
        FROM vw_top_products
        WHERE (%s::TEXT IS NULL OR LOWER(category) = LOWER(%s::TEXT))
        ORDER BY revenue_rank ASC, product_id ASC
        LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (category, category, limit))
        return cur.fetchall()


@app.get("/kpis/return-rates", response_model=list[ReturnRateItem], tags=["KPIs"])
def get_return_rates(
    category: str | None = Query(default=None, description="Optional product category filter"),
    limit: int = Query(default=50, ge=1, le=200),
    conn: psycopg.Connection[dict[str, Any]] = Depends(get_db),
) -> list[dict[str, Any]]:
    """Return monthly product category return rates."""
    sql = """
        SELECT
            sales_month, category, total_line_items, returned_line_items,
            line_return_rate_pct, total_units, returned_units, returned_revenue
        FROM vw_return_rates
        WHERE (%s::TEXT IS NULL OR LOWER(category) = LOWER(%s::TEXT))
        ORDER BY sales_month DESC, line_return_rate_pct DESC
        LIMIT %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (category, category, limit))
        return cur.fetchall()
