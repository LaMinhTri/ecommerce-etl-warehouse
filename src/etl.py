"""Automated incremental E-Commerce ETL pipeline.

Pipeline stages per raw batch file:
    1. Watermark check (skip unchanged files already marked `completed`)
    2. Extract rows from CSV, JSON, or JSONL files
    3. Validate & deduplicate rows using Pydantic v2 (`src.validators`)
    4. Stage valid rows into `stg_raw_orders`
    5. Idempotent UPSERT into `dim_date`, `dim_customer`, `dim_product`, and `fact_sales`
    6. Persist rejected rows with structured diagnostics into `quarantine_records`
    7. Commit watermark metadata into `etl_watermarks`
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator

import psycopg
from psycopg.types.json import Jsonb

from src.config import Settings, configure_logging, load_settings
from src.generate_data import generate_batches
from src.validators import QuarantinedRecord, ValidatedOrderItem, validate_and_deduplicate

logger = logging.getLogger(__name__)

PIPELINE_NAME = "ecommerce_orders_etl"
SUPPORTED_EXTENSIONS = {".csv", ".json", ".jsonl"}


class DataQualityThresholdError(RuntimeError):
    """Raised when a batch's quarantine ratio exceeds the configured circuit breaker."""


@dataclass
class FileRunMetrics:
    """Summary of ETL execution for a single batch file."""

    source_file: str
    status: str
    rows_extracted: int = 0
    rows_loaded: int = 0
    rows_quarantined: int = 0
    rows_deduplicated: int = 0
    skipped: bool = False


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 hex digest of a file for watermark change detection."""
    hasher = hashlib.sha256()
    with file_path.open("rb") as fp:
        for chunk in iter(lambda: fp.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def discover_batch_files(raw_dir: Path) -> list[Path]:
    """Return sorted raw batch files in `raw_dir`."""
    if not raw_dir.exists():
        return []
    return sorted(
        (
            path
            for path in raw_dir.iterdir()
            if path.is_file() and path.suffix.lower() in SUPPORTED_EXTENSIONS
        ),
        key=lambda p: p.name,
    )


def extract_raw_rows(file_path: Path) -> Iterator[dict[str, Any]]:
    """Stream raw record dictionaries from a CSV, JSON, or JSONL file."""
    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        with file_path.open("r", encoding="utf-8", newline="") as fp:
            reader = csv.DictReader(fp)
            for row in reader:
                yield dict(row)
        return

    if suffix == ".json":
        with file_path.open("r", encoding="utf-8") as fp:
            payload = json.load(fp)
        if isinstance(payload, dict) and isinstance(payload.get("records"), list):
            payload = payload["records"]
        if not isinstance(payload, list):
            raise ValueError(f"Expected JSON array in {file_path.name}")
        for item in payload:
            yield item
        return

    if suffix == ".jsonl":
        with file_path.open("r", encoding="utf-8") as fp:
            for line in fp:
                stripped = line.strip()
                if stripped:
                    yield json.loads(stripped)
        return

    raise ValueError(f"Unsupported file format: {file_path.suffix}")


def wait_for_database(dsn: str, max_attempts: int = 15, delay_seconds: float = 2.0) -> None:
    """Block until PostgreSQL accepts connections or raise on timeout."""
    for attempt in range(1, max_attempts + 1):
        try:
            with psycopg.connect(dsn, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
            logger.info("Connected to PostgreSQL warehouse.")
            return
        except psycopg.OperationalError as exc:
            if attempt == max_attempts:
                logger.error("PostgreSQL unreachable after %d attempts.", max_attempts)
                raise
            logger.warning(
                "Waiting for PostgreSQL (%d/%d): %s", attempt, max_attempts, exc
            )
            time.sleep(delay_seconds)


def apply_sql_scripts(conn: psycopg.Connection, sql_dir: Path) -> None:
    """Execute DDL and analytical view scripts in lexical order."""
    scripts = sorted(sql_dir.glob("*.sql"))
    if not scripts:
        logger.warning("No SQL scripts found in %s", sql_dir)
        return

    with conn.cursor() as cur:
        for script in scripts:
            logger.info("Applying SQL script: %s", script.name)
            cur.execute(script.read_text(encoding="utf-8"))
    conn.commit()


def _should_skip_file(
    conn: psycopg.Connection,
    source_file: str,
    checksum: str,
    force: bool,
) -> bool:
    if force:
        return False
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT file_checksum, status
            FROM etl_watermarks
            WHERE pipeline_name = %s AND source_file = %s
            """,
            (PIPELINE_NAME, source_file),
        )
        row = cur.fetchone()
    return bool(row and row[0] == checksum and row[1] == "completed")


def _mark_watermark_running(
    conn: psycopg.Connection,
    source_file: str,
    checksum: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_watermarks (
                pipeline_name, source_file, file_checksum, status, error_message, started_at, completed_at
            )
            VALUES (%s, %s, %s, 'running', NULL, NOW(), NULL)
            ON CONFLICT (pipeline_name, source_file) DO UPDATE SET
                file_checksum = EXCLUDED.file_checksum,
                status = 'running',
                error_message = NULL,
                started_at = NOW(),
                completed_at = NULL
            """,
            (PIPELINE_NAME, source_file, checksum),
        )
    conn.commit()


def _mark_watermark_failed(
    conn: psycopg.Connection,
    source_file: str,
    checksum: str,
    error_message: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_watermarks (
                pipeline_name, source_file, file_checksum, status, error_message, completed_at
            )
            VALUES (%s, %s, %s, 'failed', %s, NOW())
            ON CONFLICT (pipeline_name, source_file) DO UPDATE SET
                file_checksum = EXCLUDED.file_checksum,
                status = 'failed',
                error_message = EXCLUDED.error_message,
                completed_at = NOW()
            """,
            (PIPELINE_NAME, source_file, checksum, error_message[:2000]),
        )
    conn.commit()


def _stage_valid_rows(
    cur: psycopg.Cursor,
    batch_id: str,
    source_file: str,
    valid_records: list[tuple[int, ValidatedOrderItem]],
) -> None:
    if not valid_records:
        return

    cur.execute("DELETE FROM stg_raw_orders WHERE source_file = %s", (source_file,))
    copy_sql = """
        COPY stg_raw_orders (
            batch_id, source_file, source_row_number,
            order_id, order_item_id, order_timestamp,
            customer_id, customer_name, customer_email,
            customer_country, customer_city, customer_segment,
            product_id, product_sku, product_name, product_category, product_brand,
            quantity, unit_price, discount_amount, currency, order_status, payment_method
        ) FROM STDIN
    """
    with cur.copy(copy_sql) as copy:
        for row_number, item in valid_records:
            copy.write_row(
                (
                    batch_id,
                    source_file,
                    row_number,
                    item.order_id,
                    item.order_item_id,
                    item.order_timestamp,
                    item.customer_id,
                    item.customer_name,
                    item.customer_email,
                    item.customer_country,
                    item.customer_city,
                    item.customer_segment,
                    item.product_id,
                    item.product_sku,
                    item.product_name,
                    item.product_category,
                    item.product_brand,
                    item.quantity,
                    item.unit_price,
                    item.discount_amount,
                    item.currency,
                    item.order_status,
                    item.payment_method,
                )
            )


def _promote_staging_to_warehouse(cur: psycopg.Cursor, batch_id: str) -> int:
    """Idempotently UPSERT dimensions and facts from `stg_raw_orders` for `batch_id`."""
    # 1. Ensure all referenced dates exist in dim_date
    cur.execute(
        """
        INSERT INTO dim_date (
            date_key, full_date, year, quarter, month, month_name,
            day_of_month, day_of_week, day_name, week_of_year, is_weekend
        )
        SELECT DISTINCT
            TO_CHAR(d, 'YYYYMMDD')::INTEGER,
            d,
            EXTRACT(YEAR FROM d)::SMALLINT,
            EXTRACT(QUARTER FROM d)::SMALLINT,
            EXTRACT(MONTH FROM d)::SMALLINT,
            TRIM(TO_CHAR(d, 'Month')),
            EXTRACT(DAY FROM d)::SMALLINT,
            EXTRACT(DOW FROM d)::SMALLINT,
            TRIM(TO_CHAR(d, 'Day')),
            EXTRACT(WEEK FROM d)::SMALLINT,
            (EXTRACT(DOW FROM d) IN (0, 6))
        FROM (
            SELECT DISTINCT (order_timestamp AT TIME ZONE 'UTC')::DATE AS d
            FROM stg_raw_orders
            WHERE batch_id = %s
        ) dates
        ON CONFLICT (date_key) DO NOTHING
        """,
        (batch_id,),
    )

    # 2. Upsert dim_customer (latest attributes + earliest first_order_date)
    cur.execute(
        """
        WITH latest_customers AS (
            SELECT DISTINCT ON (customer_id)
                customer_id,
                customer_name,
                customer_email,
                customer_country,
                customer_city,
                customer_segment,
                MIN((order_timestamp AT TIME ZONE 'UTC')::DATE) OVER (PARTITION BY customer_id) AS batch_first_order_date
            FROM stg_raw_orders
            WHERE batch_id = %s
            ORDER BY customer_id, order_timestamp DESC, stage_id DESC
        )
        INSERT INTO dim_customer (
            customer_id, customer_name, email, country, city, segment, first_order_date
        )
        SELECT
            customer_id, customer_name, customer_email,
            customer_country, customer_city, customer_segment, batch_first_order_date
        FROM latest_customers
        ON CONFLICT (customer_id) DO UPDATE SET
            customer_name = COALESCE(EXCLUDED.customer_name, dim_customer.customer_name),
            email = COALESCE(EXCLUDED.email, dim_customer.email),
            country = COALESCE(EXCLUDED.country, dim_customer.country),
            city = COALESCE(EXCLUDED.city, dim_customer.city),
            segment = EXCLUDED.segment,
            first_order_date = LEAST(
                COALESCE(dim_customer.first_order_date, EXCLUDED.first_order_date),
                EXCLUDED.first_order_date
            ),
            updated_at = NOW()
        """,
        (batch_id,),
    )

    # 3. Upsert dim_product (latest product attributes per product_id)
    cur.execute(
        """
        WITH latest_products AS (
            SELECT DISTINCT ON (product_id)
                product_id,
                product_sku,
                product_name,
                product_category,
                product_brand,
                unit_price AS list_price
            FROM stg_raw_orders
            WHERE batch_id = %s
            ORDER BY product_id, order_timestamp DESC, stage_id DESC
        )
        INSERT INTO dim_product (
            product_id, sku, product_name, category, brand, list_price
        )
        SELECT
            product_id, product_sku, product_name, product_category, product_brand, list_price
        FROM latest_products
        ON CONFLICT (product_id) DO UPDATE SET
            sku = COALESCE(EXCLUDED.sku, dim_product.sku),
            product_name = EXCLUDED.product_name,
            category = EXCLUDED.category,
            brand = COALESCE(EXCLUDED.brand, dim_product.brand),
            list_price = EXCLUDED.list_price,
            updated_at = NOW()
        """,
        (batch_id,),
    )

    # 4. Idempotent UPSERT into fact_sales
    cur.execute(
        """
        INSERT INTO fact_sales (
            order_id,
            order_item_id,
            date_key,
            customer_key,
            product_key,
            order_timestamp,
            order_status,
            payment_method,
            currency,
            quantity,
            unit_price,
            discount_amount,
            is_returned,
            source_file
        )
        SELECT
            s.order_id,
            s.order_item_id,
            TO_CHAR((s.order_timestamp AT TIME ZONE 'UTC')::DATE, 'YYYYMMDD')::INTEGER AS date_key,
            c.customer_key,
            p.product_key,
            s.order_timestamp,
            s.order_status,
            s.payment_method,
            s.currency,
            s.quantity,
            s.unit_price,
            s.discount_amount,
            (s.order_status IN ('returned', 'refunded')) AS is_returned,
            s.source_file
        FROM stg_raw_orders s
        JOIN dim_customer c ON c.customer_id = s.customer_id
        JOIN dim_product p ON p.product_id = s.product_id
        WHERE s.batch_id = %s
        ON CONFLICT (order_id, order_item_id) DO UPDATE SET
            date_key = EXCLUDED.date_key,
            customer_key = EXCLUDED.customer_key,
            product_key = EXCLUDED.product_key,
            order_timestamp = EXCLUDED.order_timestamp,
            order_status = EXCLUDED.order_status,
            payment_method = EXCLUDED.payment_method,
            currency = EXCLUDED.currency,
            quantity = EXCLUDED.quantity,
            unit_price = EXCLUDED.unit_price,
            discount_amount = EXCLUDED.discount_amount,
            is_returned = EXCLUDED.is_returned,
            source_file = EXCLUDED.source_file,
            loaded_at = NOW()
        """,
        (batch_id,),
    )
    loaded_count = cur.rowcount

    # 5. Clear promoted rows from staging
    cur.execute("DELETE FROM stg_raw_orders WHERE batch_id = %s", (batch_id,))
    return loaded_count


def _persist_quarantine_records(
    cur: psycopg.Cursor,
    batch_id: str,
    source_file: str,
    quarantined_records: list[QuarantinedRecord],
) -> None:
    if not quarantined_records:
        return

    sql = """
        INSERT INTO quarantine_records (
            batch_id, source_file, source_row_number,
            error_category, error_details, raw_payload
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, source_row_number) DO UPDATE SET
            batch_id = EXCLUDED.batch_id,
            error_category = EXCLUDED.error_category,
            error_details = EXCLUDED.error_details,
            raw_payload = EXCLUDED.raw_payload,
            quarantined_at = NOW()
    """
    params = [
        (
            batch_id,
            source_file,
            rec.source_row_number,
            rec.error_category,
            rec.error_details,
            Jsonb(rec.raw_payload),
        )
        for rec in quarantined_records
    ]
    cur.executemany(sql, params)


def process_batch_file(
    conn: psycopg.Connection | None,
    file_path: Path,
    *,
    force: bool = False,
    dry_run: bool = False,
    max_quarantine_ratio: float = 0.35,
) -> FileRunMetrics:
    """Process a single raw batch file end-to-end."""
    source_file = file_path.name
    checksum = compute_sha256(file_path)

    if not dry_run and conn is not None and _should_skip_file(conn, source_file, checksum, force):
        logger.info("Skipping %s (already loaded with matching checksum).", source_file)
        return FileRunMetrics(source_file=source_file, status="skipped", skipped=True)

    validation = validate_and_deduplicate(extract_raw_rows(file_path))

    if validation.total_processed > 0:
        quarantine_ratio = len(validation.quarantined_records) / validation.total_processed
        if quarantine_ratio > max_quarantine_ratio:
            msg = (
                f"Batch {source_file} quarantine ratio {quarantine_ratio:.2%} "
                f"exceeds threshold {max_quarantine_ratio:.2%} "
                f"({len(validation.quarantined_records)}/{validation.total_processed} rows)"
            )
            if not dry_run and conn is not None:
                _mark_watermark_failed(conn, source_file, checksum, msg)
            raise DataQualityThresholdError(msg)

    if dry_run or conn is None:
        logger.info(
            "[DRY-RUN] %s | extracted=%d valid=%d quarantined=%d deduplicated=%d",
            source_file,
            validation.total_processed,
            len(validation.valid_records),
            len(validation.quarantined_records),
            validation.duplicate_count,
        )
        return FileRunMetrics(
            source_file=source_file,
            status="dry_run",
            rows_extracted=validation.total_processed,
            rows_loaded=len(validation.valid_records),
            rows_quarantined=len(validation.quarantined_records),
            rows_deduplicated=validation.duplicate_count,
        )

    batch_id = f"{file_path.stem}-{uuid.uuid4().hex[:8]}"
    _mark_watermark_running(conn, source_file, checksum)

    last_event_ts: datetime | None = (
        max(item.order_timestamp for _, item in validation.valid_records)
        if validation.valid_records
        else None
    )

    try:
        with conn.transaction():
            with conn.cursor() as cur:
                _stage_valid_rows(cur, batch_id, source_file, validation.valid_records)
                loaded_count = (
                    _promote_staging_to_warehouse(cur, batch_id)
                    if validation.valid_records
                    else 0
                )
                if loaded_count != len(validation.valid_records):
                    raise RuntimeError(
                        f"Reconciliation mismatch for {source_file}: "
                        f"staged={len(validation.valid_records)} vs loaded={loaded_count}"
                    )
                _persist_quarantine_records(
                    cur, batch_id, source_file, validation.quarantined_records
                )
                cur.execute(
                    """
                    UPDATE etl_watermarks
                    SET
                        last_event_timestamp = %s,
                        rows_extracted = %s,
                        rows_loaded = %s,
                        rows_quarantined = %s,
                        rows_deduplicated = %s,
                        status = 'completed',
                        error_message = NULL,
                        completed_at = NOW()
                    WHERE pipeline_name = %s AND source_file = %s
                    """,
                    (
                        last_event_ts,
                        validation.total_processed,
                        loaded_count,
                        len(validation.quarantined_records),
                        validation.duplicate_count,
                        PIPELINE_NAME,
                        source_file,
                    ),
                )
    except Exception as exc:
        logger.exception("Failed loading batch %s: %s", source_file, exc)
        _mark_watermark_failed(conn, source_file, checksum, str(exc))
        raise

    logger.info(
        "Loaded %s | extracted=%d loaded=%d quarantined=%d deduplicated=%d",
        source_file,
        validation.total_processed,
        loaded_count,
        len(validation.quarantined_records),
        validation.duplicate_count,
    )
    return FileRunMetrics(
        source_file=source_file,
        status="completed",
        rows_extracted=validation.total_processed,
        rows_loaded=loaded_count,
        rows_quarantined=len(validation.quarantined_records),
        rows_deduplicated=validation.duplicate_count,
    )


def run_pipeline(
    settings: Settings,
    *,
    init_schema: bool = False,
    generate_if_empty: bool = False,
    force: bool = False,
    dry_run: bool = False,
    max_quarantine_ratio: float | None = None,
) -> list[FileRunMetrics]:
    """Run one full incremental ETL cycle across `settings.raw_data_dir`."""
    threshold = (
        max_quarantine_ratio
        if max_quarantine_ratio is not None
        else settings.etl_max_quarantine_ratio
    )
    files = discover_batch_files(settings.raw_data_dir)
    if not files and generate_if_empty:
        logger.info("No raw batch files found in %s; generating sample batches.", settings.raw_data_dir)
        generate_batches(output_dir=settings.raw_data_dir)
        files = discover_batch_files(settings.raw_data_dir)

    if not files:
        logger.info("No batch files found in %s.", settings.raw_data_dir)
        return []

    if dry_run:
        return [
            process_batch_file(
                None,
                f,
                force=force,
                dry_run=True,
                max_quarantine_ratio=threshold,
            )
            for f in files
        ]

    wait_for_database(settings.database_url)
    results: list[FileRunMetrics] = []

    with psycopg.connect(settings.database_url) as conn:
        if init_schema:
            apply_sql_scripts(conn, settings.sql_dir)
        for file_path in files:
            results.append(
                process_batch_file(
                    conn,
                    file_path,
                    force=force,
                    dry_run=False,
                    max_quarantine_ratio=threshold,
                )
            )

    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Automated E-Commerce ETL pipeline.")
    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Apply SQL schema and analytics view scripts before loading batches.",
    )
    parser.add_argument(
        "--generate-if-empty",
        action="store_true",
        help="Generate synthetic messy batches automatically if RAW_DATA_DIR has no data files.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Reprocess batch files even if their checksum is already marked completed.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Extract and validate batches without connecting to PostgreSQL.",
    )
    parser.add_argument(
        "--max-quarantine-ratio",
        type=float,
        default=None,
        help="Abort batch load if invalid row fraction exceeds this ratio (0.0 - 1.0).",
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=None,
        help="Optional polling interval in seconds for continuous incremental ingestion.",
    )
    return parser.parse_args()


def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    args = parse_args()
    poll_interval = (
        args.poll_interval if args.poll_interval is not None else settings.etl_poll_interval_seconds
    )

    first_run = True
    while True:
        run_pipeline(
            settings,
            init_schema=args.init_schema and first_run,
            generate_if_empty=args.generate_if_empty and first_run,
            force=args.force,
            dry_run=args.dry_run,
            max_quarantine_ratio=args.max_quarantine_ratio,
        )
        first_run = False
        if poll_interval <= 0:
            break
        logger.info("Sleeping %d seconds before next incremental scan...", poll_interval)
        time.sleep(poll_interval)


if __name__ == "__main__":
    main()
