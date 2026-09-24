"""Pydantic v2 validation models, batch deduplication, and quarantine routing."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Iterable, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

OrderStatus = Literal[
    "completed",
    "shipped",
    "processing",
    "returned",
    "refunded",
    "cancelled",
]

CURRENCY_PATTERN = re.compile(r"^[A-Z]{3}$")
NULL_LIKE_VALUES = {"", "null", "none", "nan", "n/a", "na"}
TWO_PLACES = Decimal("0.01")


def _clean_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in NULL_LIKE_VALUES:
        return None
    return text


def _clean_required_id(value: Any, field_name: str) -> str:
    cleaned = _clean_optional_str(value)
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty identifier")
    return cleaned


def _parse_decimal(value: Any, field_name: str, default_if_empty: Decimal | None = None) -> Decimal:
    if value is None or (isinstance(value, str) and value.strip().lower() in NULL_LIKE_VALUES):
        if default_if_empty is not None:
            return default_if_empty
        raise ValueError(f"{field_name} is required")
    if isinstance(value, bool):
        raise ValueError(f"{field_name} cannot be a boolean")
    cleaned = str(value).strip()
    # Upstream CSV exports occasionally include currency symbols or thousands separators.
    if cleaned.startswith("$"):
        cleaned = cleaned[1:].strip()
    cleaned = cleaned.replace(",", "")
    try:
        dec = Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(f"{field_name} must be a valid decimal number") from exc
    if not dec.is_finite():
        raise ValueError(f"{field_name} must be finite")
    return dec.quantize(TWO_PLACES, rounding=ROUND_HALF_UP)


class ValidatedOrderItem(BaseModel):
    """Strict, normalized representation of a single e-commerce order line item."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")

    order_id: str
    order_item_id: str
    order_timestamp: datetime

    customer_id: str
    customer_name: str | None = None
    customer_email: str | None = None
    customer_country: str | None = None
    customer_city: str | None = None
    customer_segment: str = "standard"

    product_id: str
    product_sku: str | None = None
    product_name: str
    product_category: str
    product_brand: str | None = None

    quantity: int = Field(gt=0)
    unit_price: Decimal = Field(ge=Decimal("0.00"))
    discount_amount: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0.00"))
    currency: str = "USD"
    order_status: OrderStatus
    payment_method: str

    @field_validator("order_id", "order_item_id", "customer_id", "product_id", mode="before")
    @classmethod
    def validate_required_ids(cls, value: Any, info: Any) -> str:
        return _clean_required_id(value, info.field_name)

    @field_validator("product_name", "product_category", "payment_method", mode="before")
    @classmethod
    def validate_required_text(cls, value: Any, info: Any) -> str:
        cleaned = _clean_optional_str(value)
        if not cleaned:
            raise ValueError(f"{info.field_name} must not be empty")
        return cleaned.lower() if info.field_name == "payment_method" else cleaned

    @field_validator(
        "customer_name",
        "customer_city",
        "product_sku",
        "product_brand",
        mode="before",
    )
    @classmethod
    def normalize_optional_strings(cls, value: Any) -> str | None:
        return _clean_optional_str(value)

    @field_validator("customer_email", mode="before")
    @classmethod
    def normalize_email(cls, value: Any) -> str | None:
        cleaned = _clean_optional_str(value)
        return cleaned.lower() if cleaned else None

    @field_validator("customer_country", mode="before")
    @classmethod
    def normalize_country(cls, value: Any) -> str | None:
        cleaned = _clean_optional_str(value)
        return cleaned.upper() if cleaned else None

    @field_validator("customer_segment", mode="before")
    @classmethod
    def normalize_segment(cls, value: Any) -> str:
        cleaned = _clean_optional_str(value)
        return cleaned.lower() if cleaned else "standard"

    @field_validator("order_timestamp", mode="before")
    @classmethod
    def parse_timestamp(cls, value: Any) -> datetime:
        if isinstance(value, datetime):
            dt = value
        else:
            raw = _clean_optional_str(value)
            if not raw:
                raise ValueError("order_timestamp is required")
            normalized = raw.replace("Z", "+00:00")
            try:
                dt = datetime.fromisoformat(normalized)
            except ValueError as exc:
                raise ValueError(f"invalid ISO-8601 timestamp: {raw!r}") from exc

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)

        if not (2000 <= dt.year <= 2100):
            raise ValueError(f"order_timestamp year out of valid range: {dt.year}")
        return dt

    @field_validator("quantity", mode="before")
    @classmethod
    def parse_quantity(cls, value: Any) -> int:
        if isinstance(value, bool):
            raise ValueError("quantity cannot be a boolean")
        if value is None or (isinstance(value, str) and value.strip().lower() in NULL_LIKE_VALUES):
            raise ValueError("quantity is required")
        if isinstance(value, float) and not value.is_integer():
            raise ValueError("quantity must be an integer")
        try:
            qty = int(str(value).strip())
        except ValueError as exc:
            raise ValueError(f"quantity must be an integer: {value!r}") from exc
        return qty

    @field_validator("unit_price", mode="before")
    @classmethod
    def parse_unit_price(cls, value: Any) -> Decimal:
        return _parse_decimal(value, "unit_price")

    @field_validator("discount_amount", mode="before")
    @classmethod
    def parse_discount_amount(cls, value: Any) -> Decimal:
        return _parse_decimal(value, "discount_amount", default_if_empty=Decimal("0.00"))

    @field_validator("currency", mode="before")
    @classmethod
    def normalize_currency(cls, value: Any) -> str:
        cleaned = _clean_optional_str(value)
        if not cleaned:
            raise ValueError("currency is required")
        upper = cleaned.upper()
        if not CURRENCY_PATTERN.match(upper):
            raise ValueError(f"currency must be a 3-letter ISO code, got {value!r}")
        return upper

    @field_validator("order_status", mode="before")
    @classmethod
    def normalize_order_status(cls, value: Any) -> str:
        cleaned = _clean_optional_str(value)
        if not cleaned:
            raise ValueError("order_status is required")
        return cleaned.lower()

    @model_validator(mode="after")
    def validate_financial_consistency(self) -> ValidatedOrderItem:
        gross = (self.unit_price * self.quantity).quantize(TWO_PLACES, rounding=ROUND_HALF_UP)
        if self.discount_amount > gross:
            raise ValueError(
                f"discount_amount ({self.discount_amount}) exceeds gross amount ({gross})"
            )
        return self

    @property
    def dedup_key(self) -> tuple[str, str]:
        """Natural composite key identifying an order line item."""
        return (self.order_id, self.order_item_id)

    @property
    def date_key(self) -> int:
        """Integer YYYYMMDD key referencing dim_date."""
        return int(self.order_timestamp.astimezone(timezone.utc).strftime("%Y%m%d"))

    @property
    def is_returned(self) -> bool:
        """True if the line item was returned or refunded."""
        return self.order_status in {"returned", "refunded"}


@dataclass(frozen=True)
class QuarantinedRecord:
    """Invalid raw record routed to the quarantine table with structured diagnostics."""

    source_row_number: int
    error_category: str
    error_details: str
    raw_payload: dict[str, Any]


@dataclass
class ValidationResult:
    """Output of validating and deduplicating a batch of raw records."""

    valid_records: list[tuple[int, ValidatedOrderItem]] = field(default_factory=list)
    quarantined_records: list[QuarantinedRecord] = field(default_factory=list)
    duplicate_count: int = 0
    total_processed: int = 0


def classify_validation_error(exc: ValidationError) -> str:
    """Map a Pydantic ValidationError into a stable quarantine error category."""
    errors = exc.errors()
    if not errors:
        return "schema_validation_error"

    first_loc = errors[0].get("loc", ())
    first_field = str(first_loc[0]) if first_loc else ""
    first_msg = str(errors[0].get("msg", "")).lower()

    if first_field in {"order_id", "order_item_id", "customer_id", "product_id"}:
        return "missing_required_id"
    if first_field == "order_timestamp":
        return "invalid_timestamp"
    if first_field == "unit_price":
        return "invalid_price"
    if first_field == "quantity":
        return "invalid_quantity"
    if first_field == "discount_amount" or "discount_amount" in first_msg:
        return "invalid_discount"
    if first_field == "order_status":
        return "invalid_order_status"
    if first_field == "currency":
        return "invalid_currency"
    return "schema_validation_error"


def _format_validation_errors(exc: ValidationError) -> str:
    parts: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(item) for item in err.get("loc", ())) or "record"
        parts.append(f"{loc}: {err.get('msg', 'invalid value')}")
    return "; ".join(parts)


def _sanitize_payload(raw_row: Any) -> dict[str, Any]:
    if isinstance(raw_row, dict):
        return {str(k): v for k, v in raw_row.items()}
    return {"raw_value": raw_row}


def validate_and_deduplicate(
    raw_rows: Iterable[dict[str, Any]],
    start_row: int = 1,
) -> ValidationResult:
    """Validate raw rows, split clean vs quarantined, and deduplicate by `(order_id, order_item_id)`.

    Deduplication follows last-write-wins semantics within the batch so that
    updated status replays overwrite earlier occurrences cleanly.
    """
    deduped: dict[tuple[str, str], tuple[int, ValidatedOrderItem]] = {}
    quarantined: list[QuarantinedRecord] = []
    duplicate_count = 0
    total_processed = 0

    for row_number, raw_row in enumerate(raw_rows, start=start_row):
        total_processed += 1
        if not isinstance(raw_row, dict):
            quarantined.append(
                QuarantinedRecord(
                    source_row_number=row_number,
                    error_category="malformed_record",
                    error_details="Expected a JSON object or CSV row mapping",
                    raw_payload=_sanitize_payload(raw_row),
                )
            )
            continue

        try:
            validated = ValidatedOrderItem.model_validate(raw_row)
        except ValidationError as exc:
            quarantined.append(
                QuarantinedRecord(
                    source_row_number=row_number,
                    error_category=classify_validation_error(exc),
                    error_details=_format_validation_errors(exc),
                    raw_payload=_sanitize_payload(raw_row),
                )
            )
            continue

        key = validated.dedup_key
        if key in deduped:
            duplicate_count += 1
        deduped[key] = (row_number, validated)

    return ValidationResult(
        valid_records=list(deduped.values()),
        quarantined_records=quarantined,
        duplicate_count=duplicate_count,
        total_processed=total_processed,
    )
