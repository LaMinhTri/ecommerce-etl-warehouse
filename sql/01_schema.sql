-- =============================================================================
-- 01_schema.sql
-- Star Schema Data Warehouse DDL + Staging, Quarantine, and Watermark Tables
-- Target Engine: PostgreSQL 18
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. Dimension Tables
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dim_date (
    date_key      INTEGER PRIMARY KEY,                        -- YYYYMMDD
    full_date     DATE NOT NULL UNIQUE,
    year          SMALLINT NOT NULL,
    quarter       SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month         SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name    VARCHAR(16) NOT NULL,
    day_of_month  SMALLINT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week   SMALLINT NOT NULL CHECK (day_of_week BETWEEN 0 AND 6), -- 0 = Sunday
    day_name      VARCHAR(16) NOT NULL,
    week_of_year  SMALLINT NOT NULL CHECK (week_of_year BETWEEN 1 AND 53),
    is_weekend    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id       VARCHAR(64) NOT NULL UNIQUE,            -- Natural business key
    customer_name     VARCHAR(200),
    email             VARCHAR(255),
    country           VARCHAR(64),
    city              VARCHAR(120),
    segment           VARCHAR(32) NOT NULL DEFAULT 'standard',
    first_order_date  DATE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id    VARCHAR(64) NOT NULL UNIQUE,                -- Natural business key
    sku           VARCHAR(64),
    product_name  VARCHAR(255) NOT NULL,
    category      VARCHAR(100) NOT NULL,
    brand         VARCHAR(100),
    list_price    NUMERIC(12, 2) NOT NULL CHECK (list_price >= 0),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- -----------------------------------------------------------------------------
-- 2. Fact Table
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_sales (
    sales_key        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id         VARCHAR(64) NOT NULL,
    order_item_id    VARCHAR(64) NOT NULL,
    date_key         INTEGER NOT NULL REFERENCES dim_date(date_key),
    customer_key     BIGINT NOT NULL REFERENCES dim_customer(customer_key),
    product_key      BIGINT NOT NULL REFERENCES dim_product(product_key),
    order_timestamp  TIMESTAMPTZ NOT NULL,
    order_status     VARCHAR(32) NOT NULL
        CHECK (order_status IN ('completed', 'shipped', 'processing', 'returned', 'refunded', 'cancelled')),
    payment_method   VARCHAR(32) NOT NULL,
    currency         CHAR(3) NOT NULL DEFAULT 'USD',
    quantity         INTEGER NOT NULL CHECK (quantity > 0),
    unit_price       NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    discount_amount  NUMERIC(12, 2) NOT NULL DEFAULT 0.00 CHECK (discount_amount >= 0),
    gross_amount     NUMERIC(14, 2) GENERATED ALWAYS AS (ROUND(quantity * unit_price, 2)) STORED,
    net_amount       NUMERIC(14, 2) GENERATED ALWAYS AS (GREATEST(ROUND((quantity * unit_price) - discount_amount, 2), 0)) STORED,
    is_returned      BOOLEAN NOT NULL DEFAULT FALSE,
    source_file      VARCHAR(255) NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_sales_order_item UNIQUE (order_id, order_item_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_date_key ON fact_sales (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer_key ON fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product_key ON fact_sales (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_order_timestamp ON fact_sales (order_timestamp);
CREATE INDEX IF NOT EXISTS idx_fact_sales_order_status ON fact_sales (order_status);

-- -----------------------------------------------------------------------------
-- 3. Operational Tables (Staging, Quarantine, & Incremental Watermarks)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS stg_raw_orders (
    stage_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id          VARCHAR(128) NOT NULL,
    source_file       VARCHAR(255) NOT NULL,
    source_row_number INTEGER NOT NULL,
    order_id          VARCHAR(64) NOT NULL,
    order_item_id     VARCHAR(64) NOT NULL,
    order_timestamp   TIMESTAMPTZ NOT NULL,
    customer_id       VARCHAR(64) NOT NULL,
    customer_name     VARCHAR(200),
    customer_email    VARCHAR(255),
    customer_country  VARCHAR(64),
    customer_city     VARCHAR(120),
    customer_segment  VARCHAR(32) NOT NULL DEFAULT 'standard',
    product_id        VARCHAR(64) NOT NULL,
    product_sku       VARCHAR(64),
    product_name      VARCHAR(255) NOT NULL,
    product_category  VARCHAR(100) NOT NULL,
    product_brand     VARCHAR(100),
    quantity          INTEGER NOT NULL,
    unit_price        NUMERIC(12, 2) NOT NULL,
    discount_amount   NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    currency          CHAR(3) NOT NULL DEFAULT 'USD',
    order_status      VARCHAR(32) NOT NULL,
    payment_method    VARCHAR(32) NOT NULL,
    staged_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stg_raw_orders_batch_id ON stg_raw_orders (batch_id);

CREATE TABLE IF NOT EXISTS quarantine_records (
    quarantine_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id          VARCHAR(128) NOT NULL,
    source_file       VARCHAR(255) NOT NULL,
    source_row_number INTEGER NOT NULL,
    error_category    VARCHAR(64) NOT NULL,
    error_details     TEXT NOT NULL,
    raw_payload       JSONB NOT NULL,
    quarantined_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_quarantine_file_row UNIQUE (source_file, source_row_number)
);

CREATE INDEX IF NOT EXISTS idx_quarantine_error_category ON quarantine_records (error_category);
CREATE INDEX IF NOT EXISTS idx_quarantine_source_file ON quarantine_records (source_file);
CREATE INDEX IF NOT EXISTS idx_quarantine_quarantined_at ON quarantine_records (quarantined_at DESC);

CREATE TABLE IF NOT EXISTS etl_watermarks (
    pipeline_name         VARCHAR(100) NOT NULL,
    source_file           VARCHAR(255) NOT NULL,
    file_checksum         VARCHAR(64) NOT NULL,
    last_event_timestamp  TIMESTAMPTZ,
    rows_extracted        INTEGER NOT NULL DEFAULT 0,
    rows_loaded           INTEGER NOT NULL DEFAULT 0,
    rows_quarantined      INTEGER NOT NULL DEFAULT 0,
    rows_deduplicated     INTEGER NOT NULL DEFAULT 0,
    status                VARCHAR(32) NOT NULL
        CHECK (status IN ('running', 'completed', 'failed')),
    error_message         TEXT,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at          TIMESTAMPTZ,
    PRIMARY KEY (pipeline_name, source_file)
);

CREATE INDEX IF NOT EXISTS idx_etl_watermarks_status_completed
    ON etl_watermarks (status, completed_at DESC);

-- -----------------------------------------------------------------------------
-- 4. Pre-populate dim_date (2023-01-01 through 2028-12-31)
-- -----------------------------------------------------------------------------

INSERT INTO dim_date (
    date_key,
    full_date,
    year,
    quarter,
    month,
    month_name,
    day_of_month,
    day_of_week,
    day_name,
    week_of_year,
    is_weekend
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER AS date_key,
    d::DATE                         AS full_date,
    EXTRACT(YEAR FROM d)::SMALLINT  AS year,
    EXTRACT(QUARTER FROM d)::SMALLINT AS quarter,
    EXTRACT(MONTH FROM d)::SMALLINT AS month,
    TRIM(TO_CHAR(d, 'Month'))       AS month_name,
    EXTRACT(DAY FROM d)::SMALLINT   AS day_of_month,
    EXTRACT(DOW FROM d)::SMALLINT   AS day_of_week,
    TRIM(TO_CHAR(d, 'Day'))         AS day_name,
    EXTRACT(WEEK FROM d)::SMALLINT  AS week_of_year,
    (EXTRACT(DOW FROM d) IN (0, 6)) AS is_weekend
FROM generate_series('2023-01-01'::DATE, '2028-12-31'::DATE, '1 day'::INTERVAL) AS gs(d)
ON CONFLICT (date_key) DO NOTHING;

COMMIT;
