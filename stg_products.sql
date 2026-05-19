-- stg_products.sql
-- Cleans the raw products table, computes margin, flags anomalies.

WITH source AS (
    SELECT * FROM raw.products
),

cleaned AS (
    SELECT
        product_id,
        TRIM(name)                          AS product_name,
        COALESCE(TRIM(category), 'Unknown') AS category,
        ROUND(CAST(unit_price AS DOUBLE), 2) AS unit_price,
        ROUND(CAST(cost_price AS DOUBLE), 2) AS cost_price,
        CAST(stock_qty AS INTEGER)           AS stock_qty,
        CAST(is_active AS BOOLEAN)           AS is_active,
        CAST(extracted_at AS TIMESTAMP)      AS extracted_at,

        -- Derived metrics
        ROUND(unit_price - cost_price, 2)                          AS gross_margin,
        ROUND((unit_price - cost_price) / NULLIF(unit_price, 0) * 100, 2) AS margin_pct,

        -- Quality flags
        CASE WHEN unit_price > cost_price THEN TRUE ELSE FALSE END AS margin_is_positive,
        CASE WHEN unit_price > 0          THEN TRUE ELSE FALSE END AS price_is_valid,
        CASE WHEN stock_qty  >= 0         THEN TRUE ELSE FALSE END AS stock_is_valid,

        MD5(product_id)     AS product_sk,
        CURRENT_TIMESTAMP   AS dbt_loaded_at

    FROM source
    WHERE product_id IS NOT NULL
)

SELECT * FROM cleaned
