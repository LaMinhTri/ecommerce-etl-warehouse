-- =============================================================================
-- 02_analytics.sql
-- Analytical SQL Views for KPI Reporting & FastAPI Read-Only Endpoints
-- Target Engine: PostgreSQL 18
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. Monthly Revenue & Order KPIs (with Month-over-Month Growth)
-- -----------------------------------------------------------------------------

CREATE OR REPLACE VIEW vw_monthly_revenue AS
WITH monthly_base AS (
    SELECT
        DATE_TRUNC('month', d.full_date)::DATE AS revenue_month,
        d.year,
        d.month,
        COUNT(DISTINCT f.order_id) FILTER (
            WHERE f.order_status <> 'cancelled'
        ) AS total_orders,
        COUNT(*) FILTER (
            WHERE f.order_status <> 'cancelled'
        ) AS total_line_items,
        COUNT(DISTINCT f.customer_key) FILTER (
            WHERE f.order_status <> 'cancelled'
        ) AS active_customers,
        COALESCE(SUM(f.gross_amount) FILTER (
            WHERE f.order_status <> 'cancelled'
        ), 0.00)::NUMERIC(14, 2) AS gross_revenue,
        COALESCE(SUM(f.discount_amount) FILTER (
            WHERE f.order_status <> 'cancelled'
        ), 0.00)::NUMERIC(14, 2) AS total_discounts,
        COALESCE(SUM(f.net_amount) FILTER (
            WHERE f.order_status IN ('completed', 'shipped', 'processing')
        ), 0.00)::NUMERIC(14, 2) AS net_revenue,
        COALESCE(SUM(f.net_amount) FILTER (
            WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
        ), 0.00)::NUMERIC(14, 2) AS returned_revenue,
        COUNT(*) FILTER (
            WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
        ) AS returned_line_items
    FROM fact_sales f
    JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY DATE_TRUNC('month', d.full_date)::DATE, d.year, d.month
)
SELECT
    revenue_month,
    year,
    month,
    total_orders,
    total_line_items,
    active_customers,
    gross_revenue,
    total_discounts,
    net_revenue,
    returned_revenue,
    COALESCE(
        ROUND(net_revenue / NULLIF(total_orders, 0), 2),
        0.00
    )::NUMERIC(12, 2) AS avg_order_value,
    COALESCE(
        ROUND((returned_line_items::NUMERIC * 100.0) / NULLIF(total_line_items, 0), 2),
        0.00
    )::NUMERIC(6, 2) AS return_rate_pct,
    ROUND(
        ((net_revenue - LAG(net_revenue) OVER (ORDER BY revenue_month)) * 100.0)
        / NULLIF(LAG(net_revenue) OVER (ORDER BY revenue_month), 0),
        2
    )::NUMERIC(8, 2) AS mom_revenue_growth_pct
FROM monthly_base
ORDER BY revenue_month DESC;

-- -----------------------------------------------------------------------------
-- 2. Monthly Customer Cohort Retention
-- -----------------------------------------------------------------------------

CREATE OR REPLACE VIEW vw_cohort_retention AS
WITH customer_orders AS (
    SELECT
        f.customer_key,
        DATE_TRUNC('month', d.full_date)::DATE AS order_month,
        f.net_amount
    FROM fact_sales f
    JOIN dim_date d ON d.date_key = f.date_key
    WHERE f.order_status <> 'cancelled'
),
customer_cohorts AS (
    SELECT
        customer_key,
        MIN(order_month) AS cohort_month
    FROM customer_orders
    GROUP BY customer_key
),
cohort_sizes AS (
    SELECT
        cohort_month,
        COUNT(DISTINCT customer_key) AS cohort_size
    FROM customer_cohorts
    GROUP BY cohort_month
),
cohort_activity AS (
    SELECT
        cc.cohort_month,
        co.order_month,
        (
            (EXTRACT(YEAR FROM co.order_month)::INT - EXTRACT(YEAR FROM cc.cohort_month)::INT) * 12
            + (EXTRACT(MONTH FROM co.order_month)::INT - EXTRACT(MONTH FROM cc.cohort_month)::INT)
        ) AS months_since_acquisition,
        COUNT(DISTINCT co.customer_key) AS active_customers,
        COALESCE(SUM(co.net_amount), 0.00)::NUMERIC(14, 2) AS cohort_revenue
    FROM customer_orders co
    JOIN customer_cohorts cc ON cc.customer_key = co.customer_key
    GROUP BY cc.cohort_month, co.order_month
)
SELECT
    ca.cohort_month,
    ca.order_month,
    ca.months_since_acquisition,
    cs.cohort_size,
    ca.active_customers,
    ROUND(
        (ca.active_customers::NUMERIC * 100.0) / NULLIF(cs.cohort_size, 0),
        2
    )::NUMERIC(6, 2) AS retention_rate_pct,
    ca.cohort_revenue
FROM cohort_activity ca
JOIN cohort_sizes cs ON cs.cohort_month = ca.cohort_month
ORDER BY ca.cohort_month DESC, ca.months_since_acquisition ASC;

-- -----------------------------------------------------------------------------
-- 3. Top Performing Products
-- -----------------------------------------------------------------------------

CREATE OR REPLACE VIEW vw_top_products AS
WITH product_metrics AS (
    SELECT
        p.product_id,
        p.sku,
        p.product_name,
        p.category,
        p.brand,
        COUNT(DISTINCT f.order_id) FILTER (
            WHERE f.order_status <> 'cancelled'
        ) AS order_count,
        COALESCE(SUM(f.quantity) FILTER (
            WHERE f.order_status <> 'cancelled'
        ), 0) AS units_sold,
        COALESCE(SUM(f.gross_amount) FILTER (
            WHERE f.order_status <> 'cancelled'
        ), 0.00)::NUMERIC(14, 2) AS gross_revenue,
        COALESCE(SUM(f.net_amount) FILTER (
            WHERE f.order_status IN ('completed', 'shipped', 'processing')
        ), 0.00)::NUMERIC(14, 2) AS net_revenue,
        COALESCE(SUM(f.quantity) FILTER (
            WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
        ), 0) AS returned_units
    FROM dim_product p
    LEFT JOIN fact_sales f ON f.product_key = p.product_key
    GROUP BY p.product_id, p.sku, p.product_name, p.category, p.brand
)
SELECT
    DENSE_RANK() OVER (ORDER BY net_revenue DESC, units_sold DESC) AS revenue_rank,
    product_id,
    sku,
    product_name,
    category,
    brand,
    order_count,
    units_sold,
    gross_revenue,
    net_revenue,
    returned_units,
    COALESCE(
        ROUND((returned_units::NUMERIC * 100.0) / NULLIF(units_sold, 0), 2),
        0.00
    )::NUMERIC(6, 2) AS return_rate_pct
FROM product_metrics
ORDER BY revenue_rank ASC, product_id ASC;

-- -----------------------------------------------------------------------------
-- 4. Return Rates by Category & Month
-- -----------------------------------------------------------------------------

CREATE OR REPLACE VIEW vw_return_rates AS
SELECT
    DATE_TRUNC('month', d.full_date)::DATE AS sales_month,
    p.category,
    COUNT(*) FILTER (
        WHERE f.order_status <> 'cancelled'
    ) AS total_line_items,
    COUNT(*) FILTER (
        WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
    ) AS returned_line_items,
    COALESCE(
        ROUND(
            (COUNT(*) FILTER (WHERE f.is_returned OR f.order_status IN ('returned', 'refunded'))::NUMERIC * 100.0)
            / NULLIF(COUNT(*) FILTER (WHERE f.order_status <> 'cancelled'), 0),
            2
        ),
        0.00
    )::NUMERIC(6, 2) AS line_return_rate_pct,
    COALESCE(SUM(f.quantity) FILTER (
        WHERE f.order_status <> 'cancelled'
    ), 0) AS total_units,
    COALESCE(SUM(f.quantity) FILTER (
        WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
    ), 0) AS returned_units,
    COALESCE(SUM(f.net_amount) FILTER (
        WHERE f.is_returned OR f.order_status IN ('returned', 'refunded')
    ), 0.00)::NUMERIC(14, 2) AS returned_revenue
FROM fact_sales f
JOIN dim_date d ON d.date_key = f.date_key
JOIN dim_product p ON p.product_key = f.product_key
GROUP BY DATE_TRUNC('month', d.full_date)::DATE, p.category
ORDER BY sales_month DESC, line_return_rate_pct DESC;

-- -----------------------------------------------------------------------------
-- 5. Quarantine & Data Quality Summary
-- -----------------------------------------------------------------------------

CREATE OR REPLACE VIEW vw_quarantine_summary AS
SELECT
    error_category,
    COUNT(*) AS record_count,
    COUNT(DISTINCT source_file) AS affected_files,
    MIN(quarantined_at) AS first_seen_at,
    MAX(quarantined_at) AS last_seen_at
FROM quarantine_records
GROUP BY error_category
ORDER BY record_count DESC, error_category ASC;

COMMIT;
