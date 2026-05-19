-- stg_customers.sql
-- Cleans and standardises the raw customers table.
-- Filters invalid records, normalises types, adds surrogate key.

WITH source AS (
    SELECT * FROM raw.customers
),

cleaned AS (
    SELECT
        customer_id,
        TRIM(first_name)                        AS first_name,
        TRIM(last_name)                         AS last_name,
        LOWER(TRIM(email))                      AS email,
        UPPER(country)                          AS country_code,
        TRIM(city)                              AS city,
        TRY_CAST(signup_date AS DATE)           AS signup_date,
        COALESCE(CAST(is_premium AS BOOLEAN), FALSE) AS is_premium,
        CAST(age AS INTEGER)                    AS age,
        CAST(extracted_at AS TIMESTAMP)         AS extracted_at,

        -- Derived
        CASE
            WHEN age < 18 OR age > 120 THEN FALSE
            ELSE TRUE
        END                                     AS age_is_valid,

        CASE
            WHEN email IS NOT NULL
             AND email LIKE '%@%'
             AND email LIKE '%.%'
            THEN TRUE
            ELSE FALSE
        END                                     AS email_is_valid,

        MD5(customer_id)                        AS customer_sk,  -- surrogate key
        CURRENT_TIMESTAMP                       AS dbt_loaded_at

    FROM source
    WHERE customer_id IS NOT NULL
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY extracted_at DESC) AS rn
    FROM cleaned
)

SELECT
    customer_sk,
    customer_id,
    first_name,
    last_name,
    email,
    country_code,
    city,
    signup_date,
    is_premium,
    age,
    age_is_valid,
    email_is_valid,
    extracted_at,
    dbt_loaded_at
FROM deduplicated
WHERE rn = 1   -- keep most recent record per customer_id
