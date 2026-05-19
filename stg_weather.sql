-- stg_weather.sql
-- Cleans weather observations, adds weather condition classification.

WITH source AS (
    SELECT * FROM raw.weather
),

cleaned AS (
    SELECT
        CAST(timestamp AS TIMESTAMP)            AS observed_at,
        TRIM(city)                              AS city,
        ROUND(CAST(latitude  AS DOUBLE), 4)     AS latitude,
        ROUND(CAST(longitude AS DOUBLE), 4)     AS longitude,
        ROUND(CAST(temperature_c   AS DOUBLE), 1) AS temperature_c,
        ROUND(CAST(precipitation_mm AS DOUBLE), 2) AS precipitation_mm,
        ROUND(CAST(windspeed_kmh   AS DOUBLE), 1) AS windspeed_kmh,
        CAST(humidity_pct    AS INTEGER)        AS humidity_pct,
        CAST(cloudcover_pct  AS INTEGER)        AS cloudcover_pct,

        -- Date parts
        DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMP)) AS hour_bucket,
        DATE_TRUNC('day',  CAST(timestamp AS TIMESTAMP)) AS date_bucket,

        -- Derived condition label
        CASE
            WHEN precipitation_mm > 5  THEN 'Heavy Rain'
            WHEN precipitation_mm > 0  THEN 'Light Rain'
            WHEN cloudcover_pct   > 80 THEN 'Overcast'
            WHEN cloudcover_pct   > 40 THEN 'Partly Cloudy'
            ELSE 'Clear'
        END                                     AS weather_condition,

        -- Heat index approximation
        ROUND(
            temperature_c + 0.33 * (humidity_pct / 100.0 * 6.105
                * EXP(17.27 * temperature_c / (237.7 + temperature_c))) - 4.0,
            1
        )                                       AS feels_like_c,

        CAST(extracted_at AS TIMESTAMP)         AS extracted_at,
        CURRENT_TIMESTAMP                       AS dbt_loaded_at

    FROM source
    WHERE timestamp IS NOT NULL
      AND city IS NOT NULL
)

SELECT * FROM cleaned
