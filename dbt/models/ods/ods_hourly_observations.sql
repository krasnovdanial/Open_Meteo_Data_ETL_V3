{{
    config(
        materialized='incremental',
        unique_key=['city', 'measured_at'],
        incremental_strategy='delete+insert'
    )
}}

SELECT
    city,
    latitude,
    longitude,
    elevation_m,
    measured_at,
    temperature_c,
    humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    heat_index_c,
    batch_id,
    CURRENT_TIMESTAMP AS updated_at
FROM {{ ref('stg_weather_observations') }}
