CREATE DATABASE IF NOT EXISTS weather_v4;

CREATE TABLE IF NOT EXISTS weather_v4.hourly_observations (
    city               LowCardinality(String),
    latitude           Float64,
    longitude          Float64,
    elevation_m        Float64,
    measured_at        DateTime64(6, 'UTC'),
    temperature_2m     Float64,
    relative_humidity  Float64,
    precipitation      Float64,
    wind_speed_10m     Float64,
    batch_id           LowCardinality(String),
    ingested_at        DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(measured_at)
ORDER BY (city, measured_at)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS weather_v4.mart_weather_daily (
    city                   LowCardinality(String),
    obs_date               Date,
    obs_month              Date,
    obs_year               UInt16,
    thermal_regime         LowCardinality(String),
    latitude               Float64,
    longitude              Float64,
    elevation_m            Float64,
    hours_count            UInt16,
    avg_temp_c             Decimal(8, 2),
    min_temp_c             Decimal(8, 2),
    max_temp_c             Decimal(8, 2),
    avg_humidity_pct       Decimal(8, 2),
    total_precipitation_mm Decimal(10, 2),
    precip_hours_count     UInt16,
    precip_hours_share     Decimal(8, 4),
    max_wind_speed_kmh     Decimal(8, 2),
    mart_updated_at        DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(mart_updated_at)
PARTITION BY toYYYYMM(obs_date)
ORDER BY (city, obs_date)
SETTINGS index_granularity = 8192;
