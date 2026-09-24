"""Application configuration loaded from environment variables."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_path(raw_path: str, base_dir: Path = PROJECT_ROOT) -> Path:
    path = Path(raw_path)
    return path if path.is_absolute() else (base_dir / path).resolve()


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings for the ETL pipeline and Analytics API."""

    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    database_url_override: str | None
    raw_data_dir: Path
    sql_dir: Path
    etl_batch_size: int
    etl_max_quarantine_ratio: float
    etl_poll_interval_seconds: int
    log_level: str
    api_host: str
    api_port: int

    @property
    def database_url(self) -> str:
        """Return a PostgreSQL DSN compatible with psycopg 3."""
        if self.database_url_override:
            return self.database_url_override
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        return (
            f"postgresql://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def load_settings(env_file: Path | str | None = None) -> Settings:
    """Load settings from `.env` (if present) and process environment."""
    dotenv_path = Path(env_file) if env_file else PROJECT_ROOT / ".env"
    load_dotenv(dotenv_path=dotenv_path, override=False)

    return Settings(
        postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_db=os.getenv("POSTGRES_DB", "ecommerce_dw"),
        postgres_user=os.getenv("POSTGRES_USER", "dw_admin"),
        postgres_password=os.getenv("POSTGRES_PASSWORD", "changeme_dev_password"),
        database_url_override=os.getenv("DATABASE_URL") or None,
        raw_data_dir=_resolve_path(os.getenv("RAW_DATA_DIR", "data/raw")),
        sql_dir=_resolve_path(os.getenv("SQL_DIR", "sql")),
        etl_batch_size=int(os.getenv("ETL_BATCH_SIZE", "500")),
        etl_max_quarantine_ratio=float(os.getenv("ETL_MAX_QUARANTINE_RATIO", "0.35")),
        etl_poll_interval_seconds=int(os.getenv("ETL_POLL_INTERVAL_SECONDS", "0")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        api_host=os.getenv("API_HOST", "0.0.0.0"),
        api_port=int(os.getenv("API_PORT", "8000")),
    )


def configure_logging(level: str = "INFO") -> None:
    """Configure structured, consistent console logging."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )
