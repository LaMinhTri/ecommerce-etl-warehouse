"""Unit tests for Pydantic v2 validation, deduplication, and quarantine routing."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys
from typing import Any

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.etl import DataQualityThresholdError, extract_raw_rows, process_batch_file
from src.generate_data import generate_batches
from src.validators import ValidatedOrderItem, validate_and_deduplicate


def _make_valid_row(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "order_id": "ORD-202607-10001",
        "order_item_id": "ORD-202607-10001-1",
        "order_timestamp": "2026-07-15T14:30:00Z",
        "customer_id": "CUST-00042",
        "customer_name": "  Hannah Brooks  ",
        "customer_email": " HANNAH.BROOKS@Example.COM ",
        "customer_country": "us",
        "customer_city": "Seattle",
        "customer_segment": "VIP",
        "product_id": "PROD-0007",
        "product_sku": "ELE-00007",
        "product_name": "Mechanical Ergonomic Keyboard",
        "product_category": "Electronics",
        "product_brand": "Keychron",
        "quantity": "2",
        "unit_price": "149.99",
        "discount_amount": "15.00",
        "currency": "usd",
        "order_status": "  COMPLETED ",
        "payment_method": "Credit_Card",
    }
    base.update(overrides)
    return base


class TestValidatedOrderItem:
    """Direct validation and field normalization checks."""

    def test_valid_row_normalizes_fields_and_computes_derived_properties(self) -> None:
        item = ValidatedOrderItem.model_validate(_make_valid_row())

        assert item.order_id == "ORD-202607-10001"
        assert item.customer_name == "Hannah Brooks"
        assert item.customer_email == "hannah.brooks@example.com"
        assert item.customer_country == "US"
        assert item.customer_segment == "vip"
        assert item.currency == "USD"
        assert item.order_status == "completed"
        assert item.payment_method == "credit_card"
        assert item.quantity == 2
        assert item.unit_price == Decimal("149.99")
        assert item.discount_amount == Decimal("15.00")
        assert item.order_timestamp == datetime(2026, 7, 15, 14, 30, 0, tzinfo=timezone.utc)
        assert item.date_key == 20260715
        assert item.dedup_key == ("ORD-202607-10001", "ORD-202607-10001-1")
        assert item.is_returned is False

    def test_naive_timestamp_defaults_to_utc_and_blank_discount_defaults_to_zero(self) -> None:
        item = ValidatedOrderItem.model_validate(
            _make_valid_row(
                order_timestamp="2026-08-03 09:15:00",
                discount_amount="",
                order_status="returned",
            )
        )

        assert item.order_timestamp == datetime(2026, 8, 3, 9, 15, 0, tzinfo=timezone.utc)
        assert item.discount_amount == Decimal("0.00")
        assert item.is_returned is True

    def test_currency_formatted_price_strings_are_parsed(self) -> None:
        item = ValidatedOrderItem.model_validate(
            _make_valid_row(unit_price="$1,249.50", discount_amount="$49.50")
        )

        assert item.unit_price == Decimal("1249.50")
        assert item.discount_amount == Decimal("49.50")


class TestQuarantineRouting:
    """Invalid records are quarantined with accurate categories and diagnostics."""

    @pytest.mark.parametrize(
        ("field", "bad_value", "expected_category"),
        [
            ("order_id", None, "missing_required_id"),
            ("order_id", "   ", "missing_required_id"),
            ("order_item_id", "", "missing_required_id"),
            ("customer_id", "N/A", "missing_required_id"),
            ("product_id", "null", "missing_required_id"),
            ("unit_price", -19.99, "invalid_price"),
            ("unit_price", "not-a-price", "invalid_price"),
            ("quantity", 0, "invalid_quantity"),
            ("quantity", -3, "invalid_quantity"),
            ("quantity", 1.5, "invalid_quantity"),
            ("quantity", True, "invalid_quantity"),
            ("discount_amount", -5.00, "invalid_discount"),
            ("discount_amount", 9999.99, "invalid_discount"),
            ("order_timestamp", "not-a-timestamp", "invalid_timestamp"),
            ("order_timestamp", "2026-13-45 99:99:99", "invalid_timestamp"),
            ("order_timestamp", "1995-01-01T00:00:00Z", "invalid_timestamp"),
            ("order_status", "lost_in_transit", "invalid_order_status"),
            ("currency", "USDD", "invalid_currency"),
            ("currency", "12$", "invalid_currency"),
        ],
    )
    def test_invalid_row_is_quarantined_with_expected_category(
        self,
        field: str,
        bad_value: Any,
        expected_category: str,
    ) -> None:
        bad_row = _make_valid_row(**{field: bad_value})
        result = validate_and_deduplicate([bad_row])

        assert result.total_processed == 1
        assert len(result.valid_records) == 0
        assert len(result.quarantined_records) == 1

        quarantined = result.quarantined_records[0]
        assert quarantined.source_row_number == 1
        assert quarantined.error_category == expected_category
        assert quarantined.raw_payload[field] == bad_value
        assert quarantined.error_details

    def test_malformed_non_dict_row_is_quarantined(self) -> None:
        result = validate_and_deduplicate(["not-a-mapping"])  # type: ignore[list-item]

        assert len(result.valid_records) == 0
        assert len(result.quarantined_records) == 1
        assert result.quarantined_records[0].error_category == "malformed_record"


class TestDeduplicationAndMixedBatch:
    """Batch deduplication and clean/quarantine splitting semantics."""

    def test_deduplication_keeps_latest_record_for_same_order_item(self) -> None:
        first = _make_valid_row(order_status="processing")
        second = _make_valid_row(order_status="completed")
        distinct = _make_valid_row(
            order_id="ORD-202607-10002",
            order_item_id="ORD-202607-10002-1",
            order_status="shipped",
        )

        result = validate_and_deduplicate([first, distinct, second])

        assert result.total_processed == 3
        assert result.duplicate_count == 1
        assert len(result.quarantined_records) == 0
        assert len(result.valid_records) == 2

        by_key = {item.dedup_key: (row_num, item) for row_num, item in result.valid_records}
        row_num, winning_item = by_key[("ORD-202607-10001", "ORD-202607-10001-1")]
        assert row_num == 3
        assert winning_item.order_status == "completed"

    def test_mixed_batch_preserves_row_numbers_and_splits_clean_vs_quarantined(self) -> None:
        rows = [
            _make_valid_row(order_id="ORD-1", order_item_id="ORD-1-1"),
            _make_valid_row(order_id="", order_item_id="ORD-2-1"),
            _make_valid_row(order_id="ORD-3", order_item_id="ORD-3-1", unit_price=-10.0),
            _make_valid_row(order_id="ORD-1", order_item_id="ORD-1-1", order_status="shipped"),
            _make_valid_row(order_id="ORD-4", order_item_id="ORD-4-1", order_timestamp="bad-ts"),
        ]

        result = validate_and_deduplicate(rows)

        assert result.total_processed == 5
        assert len(result.valid_records) == 1
        assert result.duplicate_count == 1
        assert len(result.quarantined_records) == 3
        assert [q.source_row_number for q in result.quarantined_records] == [2, 3, 5]
        assert [q.error_category for q in result.quarantined_records] == [
            "missing_required_id",
            "invalid_price",
            "invalid_timestamp",
        ]


class TestGeneratedBatchesDryRun:
    """Verify synthetic CSV & JSON batch generation + dry-run ETL extraction."""

    def test_generated_csv_and_json_batches_split_clean_anomalies_and_duplicates(
        self, tmp_path: Path
    ) -> None:
        summaries = generate_batches(
            output_dir=tmp_path,
            months=[(2026, 7), (2026, 8)],
            rows_per_batch=80,
            anomaly_rate=0.15,
            duplicate_rate=0.10,
            seed=123,
        )

        assert len(summaries) == 2
        assert summaries[0].file_format == "csv"
        assert summaries[1].file_format == "json"

        for summary in summaries:
            raw_rows = list(extract_raw_rows(summary.file_path))
            assert len(raw_rows) == summary.total_rows

            metrics = process_batch_file(None, summary.file_path, dry_run=True)
            assert metrics.status == "dry_run"
            assert metrics.rows_extracted == summary.total_rows
            assert metrics.rows_quarantined == summary.injected_anomalies
            assert metrics.rows_deduplicated == summary.injected_duplicates
            assert (
                metrics.rows_loaded + metrics.rows_quarantined + metrics.rows_deduplicated
                == metrics.rows_extracted
            )

    def test_batch_aborts_when_quarantine_ratio_exceeds_threshold(self, tmp_path: Path) -> None:
        bad_batch = tmp_path / "broken_dump.json"
        import json

        bad_batch.write_text(
            json.dumps(
                [
                    _make_valid_row(order_id=""),
                    _make_valid_row(unit_price=-5),
                    _make_valid_row(),
                ]
            ),
            encoding="utf-8",
        )

        with pytest.raises(DataQualityThresholdError, match="exceeds threshold"):
            process_batch_file(None, bad_batch, dry_run=True, max_quarantine_ratio=0.35)
