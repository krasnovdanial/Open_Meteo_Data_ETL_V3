CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS stg.etl_watermarks (
    pipeline_name      VARCHAR(64) PRIMARY KEY,
    last_loaded_date   DATE NOT NULL,
    last_batch_id      VARCHAR(64) NOT NULL,
    updated_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stg.weather_hourly_raw (
    batch_id           VARCHAR(64) NOT NULL,
    city               VARCHAR(64),
    latitude           NUMERIC(8, 4),
    longitude          NUMERIC(8, 4),
    elevation_m        NUMERIC(6, 1),
    measured_at        VARCHAR(32),
    temperature_2m     NUMERIC(6, 2),
    relative_humidity  NUMERIC(6, 2),
    precipitation      NUMERIC(6, 2),
    wind_speed_10m     NUMERIC(6, 2),
    source_updated_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ingested_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_stg_weather_batch ON stg.weather_hourly_raw(batch_id);

CREATE TABLE IF NOT EXISTS stg.weather_quarantine (
    quarantine_id      SERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    city               VARCHAR(64),
    measured_at        VARCHAR(32),
    temperature_2m     NUMERIC(6, 2),
    relative_humidity  NUMERIC(6, 2),
    rule_failed        VARCHAR(128) NOT NULL,
    quarantined_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
