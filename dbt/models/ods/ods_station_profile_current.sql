{{ config(materialized='view') }}

WITH latest_station_attributes AS (
    SELECT DISTINCT ON (city)
        city,
        latitude,
        longitude,
        elevation_m
    FROM {{ ref('ods_hourly_observations') }}
    ORDER BY city, measured_at DESC, updated_at DESC
),
climate_profile AS (
    SELECT
        city,
        CASE
            WHEN AVG(temperature_c) < 0 THEN 'subzero'
            WHEN AVG(temperature_c) < 6 THEN 'cool'
            ELSE 'mild'
        END AS thermal_regime,
        MAX(measured_at) AS observed_at
    FROM {{ ref('ods_hourly_observations') }}
    GROUP BY city
)
SELECT
    attributes.city,
    attributes.latitude,
    attributes.longitude,
    attributes.elevation_m,
    climate.thermal_regime,
    climate.observed_at
FROM latest_station_attributes AS attributes
JOIN climate_profile AS climate USING (city)
