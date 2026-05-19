-- mart_customer_ltv.sql
-- Customer-level lifetime value, order frequency, and RFM segmentation.

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    WHERE status = 'completed'
),

customer_orders AS (
    SELECT
        o.customer_id,
        COUNT(DISTINCT o.order_id)          AS order_count,
        SUM(o.net_amount)                   AS lifetime_revenue,
        AVG(o.net_amount)                   AS avg_order_value,
        MIN(CAST(o.order_date AS DATE))     AS first_order_date,
        MAX(CAST(o.order_date AS DATE))     AS last_order_date,
        date_diff(
            'day',
            MIN(CAST(o.order_date AS DATE)),
            MAX(CAST(o.order_date AS DATE))
        )                                   AS customer_age_days,
        date_diff(
            'day',
            MAX(CAST(o.order_date AS DATE)),
            CURRENT_DATE
        )                                   AS recency_days,
        ROUND(
            COUNT(DISTINCT o.order_id) /
            GREATEST(
                date_diff('month', MIN(CAST(o.order_date AS DATE)), CURRENT_DATE),
                1
            ),
            2
        )                                   AS orders_per_month,
        SUM(o.discount_pct * o.net_amount / 100.0) AS total_discount_received
    FROM orders o
    GROUP BY o.customer_id
),

rfm AS (
    SELECT
        customer_id,
        order_count,
        ROUND(lifetime_revenue, 2)          AS lifetime_revenue,
        ROUND(avg_order_value, 2)           AS avg_order_value,
        first_order_date,
        last_order_date,
        customer_age_days,
        recency_days,
        orders_per_month,
        ROUND(total_discount_received, 2)   AS total_discount_received,
        NTILE(5) OVER (ORDER BY recency_days DESC)     AS r_score,
        NTILE(5) OVER (ORDER BY order_count ASC)       AS f_score,
        NTILE(5) OVER (ORDER BY lifetime_revenue ASC)  AS m_score
    FROM customer_orders
),

segmented AS (
    SELECT
        customer_id,
        order_count,
        lifetime_revenue,
        avg_order_value,
        CAST(first_order_date AS VARCHAR)   AS first_order_date,
        CAST(last_order_date AS VARCHAR)    AS last_order_date,
        customer_age_days,
        recency_days,
        orders_per_month,
        total_discount_received,
        CAST(r_score AS INTEGER)            AS r_score,
        CAST(f_score AS INTEGER)            AS f_score,
        CAST(m_score AS INTEGER)            AS m_score,
        (r_score + f_score + m_score)       AS rfm_total,
        CASE
            WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
            WHEN r_score >= 3 AND f_score >= 3                   THEN 'Loyal Customers'
            WHEN r_score >= 4 AND f_score <= 2                   THEN 'Recent Customers'
            WHEN r_score <= 2 AND f_score >= 3                   THEN 'At Risk'
            WHEN r_score <= 2 AND f_score <= 2                   THEN 'Lost'
            ELSE 'Potential Loyalists'
        END                                 AS rfm_segment
    FROM rfm
)

SELECT
    s.*,
    c.first_name,
    c.last_name,
    c.email,
    c.country_code,
    c.city,
    CURRENT_TIMESTAMP                   AS dbt_loaded_at
FROM segmented s
LEFT JOIN {{ ref('stg_customers') }} c ON s.customer_id = c.customer_id
