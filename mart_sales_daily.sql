-- mart_sales_daily.sql
-- Daily sales summary joined with product and customer dimensions.
-- Business-ready table for dashboards and reporting.

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    WHERE status = 'completed'
),

products AS (
    SELECT * FROM {{ ref('stg_products') }}
),

customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

enriched AS (
    SELECT
        o.order_date,
        o.order_year,
        o.order_month,
        o.order_dow,

        -- Product dimension
        p.category,
        p.product_name,

        -- Customer dimension
        c.country_code,
        c.is_premium AS customer_is_premium,

        -- Order metrics
        o.order_id,
        o.quantity,
        o.unit_price,
        o.net_amount,
        o.discount_pct,
        p.gross_margin                              AS unit_margin,
        ROUND(p.gross_margin * o.quantity, 2)       AS order_margin,
        p.margin_pct

    FROM orders o
    LEFT JOIN products  p ON o.product_id  = p.product_id
    LEFT JOIN customers c ON o.customer_id = c.customer_id
),

daily_summary AS (
    SELECT
        order_date,
        order_year,
        order_month,
        category,
        country_code,
        customer_is_premium,

        COUNT(DISTINCT order_id)            AS order_count,
        SUM(quantity)                       AS total_units,
        ROUND(SUM(net_amount), 2)           AS total_revenue,
        ROUND(AVG(net_amount), 2)           AS avg_order_value,
        ROUND(SUM(order_margin), 2)         AS total_margin,
        ROUND(AVG(margin_pct), 2)           AS avg_margin_pct,
        ROUND(AVG(discount_pct), 2)         AS avg_discount_pct,
        CURRENT_TIMESTAMP                   AS dbt_loaded_at

    FROM enriched
    GROUP BY 1, 2, 3, 4, 5, 6
)

SELECT * FROM daily_summary
