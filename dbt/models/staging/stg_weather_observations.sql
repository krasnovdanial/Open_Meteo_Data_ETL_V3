SELECT
    batch_id,
    TRIM(city) AS city,
    latitude::NUMERIC(8, 4) AS latitude,
    longitude::NUMERIC(8, 4) AS longitude,
    elevation_m::NUMERIC(6, 1) AS elevation_m,
    measured_at::TIMESTAMP AS measured_at,
    temperature_2m::NUMERIC(5, 2) AS temperature_c,
    relative_humidity::NUMERIC(5, 2) AS humidity_pct,
    precipitation::NUMERIC(6, 2) AS precipitation_mm,
    wind_speed_10m::NUMERIC(6, 2) AS wind_speed_kmh,
    ROUND(
        (
            temperature_2m
            + 0.33 * (relative_humidity / 100.0 * 6.105 * EXP(17.27 * temperature_2m / (237.7 + temperature_2m)))
            - 0.70 * (wind_speed_10m / 3.6)
            - 4.00
        )::NUMERIC,
        2
    ) AS heat_index_c,
    ingested_at
FROM {{ source('stg_weather', 'weather_hourly_raw') }}
WHERE batch_id = '{{ var("batch_id") }}'
