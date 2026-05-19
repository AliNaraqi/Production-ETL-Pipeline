-- mart_weather_daily.sql
-- Daily weather aggregates per city for reporting and weather-sales correlation.

WITH hourly AS (
    SELECT * FROM {{ ref('stg_weather') }}
),

daily AS (
    SELECT
        date_bucket::DATE                       AS weather_date,
        city,

        -- Temperature stats
        ROUND(AVG(temperature_c), 1)            AS avg_temp_c,
        ROUND(MAX(temperature_c), 1)            AS max_temp_c,
        ROUND(MIN(temperature_c), 1)            AS min_temp_c,
        ROUND(AVG(feels_like_c), 1)             AS avg_feels_like_c,

        -- Precipitation
        ROUND(SUM(precipitation_mm), 2)         AS total_precipitation_mm,
        COUNT(CASE WHEN precipitation_mm > 0
              THEN 1 END)                        AS rainy_hours,

        -- Wind & humidity
        ROUND(AVG(windspeed_kmh), 1)            AS avg_wind_kmh,
        ROUND(MAX(windspeed_kmh), 1)            AS max_wind_kmh,
        ROUND(AVG(humidity_pct), 0)             AS avg_humidity_pct,
        ROUND(AVG(cloudcover_pct), 0)           AS avg_cloudcover_pct,

        -- Most common weather condition (mode)
        MODE() WITHIN GROUP (ORDER BY weather_condition) AS dominant_condition,

        -- Comfort score: penalise extremes
        ROUND(
            100
            - ABS(AVG(temperature_c) - 20) * 2   -- ideal temp = 20°C
            - AVG(precipitation_mm) * 5
            - GREATEST(AVG(windspeed_kmh) - 20, 0) * 0.5,
            1
        )                                        AS comfort_score,

        COUNT(*)                                 AS observation_count,
        CURRENT_TIMESTAMP                        AS dbt_loaded_at

    FROM hourly
    GROUP BY 1, 2
)

SELECT * FROM daily
