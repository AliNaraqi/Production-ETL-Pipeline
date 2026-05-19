-- stg_orders.sql
-- Cleans orders: filters invalid rows, recomputes totals, adds date parts.

WITH source AS (
    SELECT * FROM raw.orders
),

cleaned AS (
    SELECT
        order_id,
        customer_id,
        product_id,
        TRY_CAST(order_date AS DATE)              AS order_date,
        CAST(quantity AS INTEGER)                  AS quantity,
        ROUND(CAST(unit_price AS DOUBLE), 2)       AS unit_price,
        ROUND(CAST(total_amount AS DOUBLE), 2)     AS total_amount,
        TRIM(LOWER(status))                        AS status,
        ROUND(CAST(discount_pct AS DOUBLE), 2)     AS discount_pct,
        CAST(extracted_at AS TIMESTAMP)            AS extracted_at,

        -- Recomputed amount after discount (source of truth)
        ROUND(
            quantity * unit_price * (1 - discount_pct / 100.0),
            2
        )                                          AS net_amount,

        -- Date parts for partitioning / marts
        YEAR(TRY_CAST(order_date AS DATE))         AS order_year,
        MONTH(TRY_CAST(order_date AS DATE))        AS order_month,
        DAYOFWEEK(TRY_CAST(order_date AS DATE))    AS order_dow,

        -- Quality flags
        CASE WHEN quantity > 0                      THEN TRUE ELSE FALSE END AS qty_is_valid,
        CASE WHEN unit_price > 0                    THEN TRUE ELSE FALSE END AS price_is_valid,
        CASE WHEN total_amount IS NOT NULL          THEN TRUE ELSE FALSE END AS amount_not_null,
        CASE WHEN status IN ('completed','pending','cancelled','refunded')
                                                    THEN TRUE ELSE FALSE END AS status_is_valid,

        MD5(order_id)       AS order_sk,
        CURRENT_TIMESTAMP   AS dbt_loaded_at

    FROM source
    WHERE order_id IS NOT NULL
),

-- Deduplicate on order_id
deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY extracted_at DESC) AS rn
    FROM cleaned
)

SELECT * EXCLUDE (rn) FROM deduped
WHERE rn = 1
  AND qty_is_valid          -- drop negative quantities
  AND price_is_valid        -- drop zero-price orders
