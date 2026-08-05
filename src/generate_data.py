"""Synthetic messy e-commerce batch generator (CSV & JSON).

Generates realistic multi-month e-commerce order line items with intentional
data-quality anomalies (null IDs, negative prices, invalid quantities, bad
timestamps, malformed statuses/currencies, and duplicate rows) to exercise the
Pydantic validation, deduplication, and quarantine routing pipeline.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from faker import Faker

from src.config import configure_logging, load_settings

logger = logging.getLogger(__name__)

FIELDNAMES: tuple[str, ...] = (
    "order_id",
    "order_item_id",
    "order_timestamp",
    "customer_id",
    "customer_name",
    "customer_email",
    "customer_country",
    "customer_city",
    "customer_segment",
    "product_id",
    "product_sku",
    "product_name",
    "product_category",
    "product_brand",
    "quantity",
    "unit_price",
    "discount_amount",
    "currency",
    "order_status",
    "payment_method",
)

CATEGORIES_AND_BRANDS: dict[str, tuple[list[str], list[str], tuple[float, float]]] = {
    "Electronics": (
        ["VoltEdge", "AetherTech", "SoundPulse", "NordicByte"],
        [
            "Wireless Noise-Cancelling Headphones",
            "USB-C GaN 100W Charger",
            "Mechanical Ergonomic Keyboard",
            "4K Webcam Pro",
            "Portable SSD 2TB",
        ],
        (29.99, 449.99),
    ),
    "Apparel": (
        ["UrbanLoom", "PeakThread", "CinderWear", "Coastline"],
        [
            "Merino Wool Crewneck Sweater",
            "Waterproof Commuter Jacket",
            "Organic Cotton Chino Pants",
            "Lightweight Running Sneakers",
        ],
        (24.00, 189.00),
    ),
    "Home & Kitchen": (
        ["HearthCraft", "BrewForm", "PureNest", "KansoHome"],
        [
            "Precision Pour-Over Kettle",
            "Cast Iron Dutch Oven 5.5Qt",
            "Ceramic Burr Coffee Grinder",
            "Bamboo Drawer Organizer Set",
        ],
        (19.50, 229.00),
    ),
    "Fitness": (
        ["ApexGrip", "StrideLab", "CoreForm"],
        [
            "Adjustable Dumbbell Pair",
            "High-Density Cork Yoga Mat",
            "Insulated Titanium Water Bottle",
            "Resistance Band Pro Kit",
        ],
        (18.00, 175.00),
    ),
    "Beauty": (
        ["LumiBotanica", "VelaSkin", "SolisCare"],
        [
            "Vitamin C Brightening Serum",
            "Mineral Daily SPF 50 Sunscreen",
            "Hydrating Ceramide Cleanser",
        ],
        (14.00, 88.00),
    ),
}

PAYMENT_METHODS = ("credit_card", "debit_card", "paypal", "apple_pay", "bank_transfer")
CUSTOMER_SEGMENTS = ("standard", "standard", "standard", "vip", "enterprise")
COUNTRIES = ("US", "CA", "GB", "DE", "AU", "SG", "JP")
ORDER_STATUSES = (
    "completed",
    "completed",
    "completed",
    "completed",
    "shipped",
    "shipped",
    "processing",
    "returned",
    "refunded",
    "cancelled",
)


@dataclass
class BatchSummary:
    """Metadata describing a generated raw batch file."""

    file_path: Path
    file_format: str
    total_rows: int
    injected_anomalies: int
    injected_duplicates: int


def _build_catalog(rng: random.Random) -> list[dict[str, Any]]:
    products: list[dict[str, Any]] = []
    idx = 1
    for category, (brands, names, (min_p, max_p)) in CATEGORIES_AND_BRANDS.items():
        for name in names:
            brand = rng.choice(brands)
            price = round(rng.uniform(min_p, max_p), 2)
            products.append(
                {
                    "product_id": f"PROD-{idx:04d}",
                    "product_sku": f"{category[:3].upper()}-{idx:05d}",
                    "product_name": name,
                    "product_category": category,
                    "product_brand": brand,
                    "list_price": price,
                }
            )
            idx += 1
    return products


def _build_customers(faker: Faker, rng: random.Random, count: int) -> list[dict[str, Any]]:
    customers: list[dict[str, Any]] = []
    for idx in range(1, count + 1):
        name = faker.name()
        customers.append(
            {
                "customer_id": f"CUST-{idx:05d}",
                "customer_name": name,
                "customer_email": faker.email(),
                "customer_country": rng.choice(COUNTRIES),
                "customer_city": faker.city(),
                "customer_segment": rng.choice(CUSTOMER_SEGMENTS),
            }
        )
    return customers


def _random_timestamp_in_month(rng: random.Random, year: int, month: int) -> datetime:
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    if month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    delta_seconds = int((end - start).total_seconds()) - 1
    return start + timedelta(seconds=rng.randint(0, delta_seconds))


def _format_timestamp_messy(dt: datetime, rng: random.Random) -> str:
    """Return valid ISO-8601 timestamps in a few common real-world variants."""
    choice = rng.random()
    if choice < 0.65:
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    if choice < 0.85:
        return dt.strftime("%Y-%m-%d %H:%M:%S+00:00")
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _inject_anomaly(row: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    """Mutate a copy of `row` with a realistic data-quality defect."""
    mutated = dict(row)
    defect = rng.choice(
        (
            "null_order_id",
            "null_customer_id",
            "null_product_id",
            "negative_price",
            "invalid_quantity",
            "bad_timestamp",
            "invalid_status",
            "invalid_currency",
            "negative_discount",
        )
    )

    if defect == "null_order_id":
        mutated["order_id"] = rng.choice(["", None, "   "])
    elif defect == "null_customer_id":
        mutated["customer_id"] = rng.choice(["", None])
    elif defect == "null_product_id":
        mutated["product_id"] = ""
    elif defect == "negative_price":
        mutated["unit_price"] = round(-abs(float(mutated["unit_price"])), 2)
    elif defect == "invalid_quantity":
        mutated["quantity"] = rng.choice([0, -1, -3])
    elif defect == "bad_timestamp":
        mutated["order_timestamp"] = rng.choice(
            ["not-a-timestamp", "2026-13-45 99:99:99", "32/07/2026", ""]
        )
    elif defect == "invalid_status":
        mutated["order_status"] = rng.choice(["unknown_state", "lost", "pending_review"])
    elif defect == "invalid_currency":
        mutated["currency"] = rng.choice(["USDD", "12$", ""])
    elif defect == "negative_discount":
        mutated["discount_amount"] = -round(rng.uniform(1.0, 25.0), 2)

    return mutated


def generate_batches(
    output_dir: Path,
    months: list[tuple[int, int]] | None = None,
    rows_per_batch: int = 250,
    anomaly_rate: float = 0.12,
    duplicate_rate: float = 0.05,
    seed: int = 42,
) -> list[BatchSummary]:
    """Generate alternating CSV and JSON raw e-commerce batches."""
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    faker = Faker()
    Faker.seed(seed)

    if months is None:
        months = [(2026, 5), (2026, 6), (2026, 7), (2026, 8)]

    catalog = _build_catalog(rng)
    customers = _build_customers(faker, rng, count=max(60, rows_per_batch // 3))

    summaries: list[BatchSummary] = []
    global_order_seq = 10000

    for idx, (year, month) in enumerate(months):
        file_format = "csv" if idx % 2 == 0 else "json"
        filename = f"orders_batch_{year}_{month:02d}.{file_format}"
        file_path = output_dir / filename

        # Gradually unlock newer customers across months to produce natural cohorts
        active_pool_size = min(len(customers), max(25, int(len(customers) * (0.45 + 0.18 * idx))))
        active_customers = customers[:active_pool_size]

        rows: list[dict[str, Any]] = []
        injected_anomalies = 0
        injected_duplicates = 0

        for _ in range(rows_per_batch):
            global_order_seq += 1
            order_id = f"ORD-{year}{month:02d}-{global_order_seq}"
            customer = rng.choice(active_customers)
            product = rng.choice(catalog)
            order_dt = _random_timestamp_in_month(rng, year, month)
            quantity = rng.choices([1, 2, 3, 4, 5], weights=[55, 25, 10, 6, 4], k=1)[0]
            unit_price = round(product["list_price"] * rng.uniform(0.92, 1.05), 2)
            gross = quantity * unit_price
            discount_amount = (
                round(gross * rng.uniform(0.05, 0.20), 2) if rng.random() < 0.30 else 0.00
            )
            status = rng.choice(ORDER_STATUSES)
            currency = "USD"

            # Add harmless formatting inconsistencies to exercise validator normalization
            if rng.random() < 0.15:
                status = f"  {status.upper()} "
            if rng.random() < 0.15:
                currency = "usd"

            row: dict[str, Any] = {
                "order_id": order_id,
                "order_item_id": f"{order_id}-1",
                "order_timestamp": _format_timestamp_messy(order_dt, rng),
                "customer_id": customer["customer_id"],
                "customer_name": customer["customer_name"],
                "customer_email": customer["customer_email"],
                "customer_country": customer["customer_country"],
                "customer_city": customer["customer_city"],
                "customer_segment": customer["customer_segment"],
                "product_id": product["product_id"],
                "product_sku": product["product_sku"],
                "product_name": product["product_name"],
                "product_category": product["product_category"],
                "product_brand": product["product_brand"],
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_amount": discount_amount,
                "currency": currency,
                "order_status": status,
                "payment_method": rng.choice(PAYMENT_METHODS),
            }

            if rng.random() < anomaly_rate:
                rows.append(_inject_anomaly(row, rng))
                injected_anomalies += 1
            else:
                rows.append(row)
                if rng.random() < duplicate_rate:
                    dup_row = dict(row)
                    # Occasionally simulate an updated status on a duplicate replay
                    if rng.random() < 0.35:
                        dup_row["order_status"] = "completed"
                    rows.append(dup_row)
                    injected_duplicates += 1

        rng.shuffle(rows)

        if file_format == "csv":
            with file_path.open("w", newline="", encoding="utf-8") as fp:
                writer = csv.DictWriter(fp, fieldnames=FIELDNAMES)
                writer.writeheader()
                for record in rows:
                    writer.writerow({k: ("" if record.get(k) is None else record.get(k)) for k in FIELDNAMES})
        else:
            with file_path.open("w", encoding="utf-8") as fp:
                json.dump(rows, fp, indent=2)

        summary = BatchSummary(
            file_path=file_path,
            file_format=file_format,
            total_rows=len(rows),
            injected_anomalies=injected_anomalies,
            injected_duplicates=injected_duplicates,
        )
        summaries.append(summary)
        logger.info(
            "Generated %s (%s): %d rows (%d anomalies, %d duplicates)",
            file_path.name,
            file_format.upper(),
            summary.total_rows,
            summary.injected_anomalies,
            summary.injected_duplicates,
        )

    return summaries


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic messy e-commerce raw batches.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Destination directory for generated CSV/JSON files (defaults to RAW_DATA_DIR).",
    )
    parser.add_argument(
        "--rows-per-batch",
        type=int,
        default=250,
        help="Base number of order items generated per monthly batch.",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=0.12,
        help="Fraction of rows mutated with intentional data-quality defects (0.0 - 1.0).",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.05,
        help="Fraction of valid rows duplicated inside the same batch (0.0 - 1.0).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible batch generation.",
    )
    return parser.parse_args()


def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    args = parse_args()
    target_dir = args.output_dir or settings.raw_data_dir
    generate_batches(
        output_dir=target_dir,
        rows_per_batch=args.rows_per_batch,
        anomaly_rate=args.anomaly_rate,
        duplicate_rate=args.duplicate_rate,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
