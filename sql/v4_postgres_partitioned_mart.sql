CREATE SCHEMA IF NOT EXISTS scale_v4;

DROP TABLE IF EXISTS scale_v4.mart_weather_daily_unindexed;
CREATE TABLE scale_v4.mart_weather_daily_unindexed (
    city                   TEXT NOT NULL,
    obs_date               DATE NOT NULL,
    obs_month              DATE NOT NULL,
    obs_year               INTEGER NOT NULL,
    thermal_regime         TEXT NOT NULL,
    latitude               DOUBLE PRECISION,
    longitude              DOUBLE PRECISION,
    elevation_m            DOUBLE PRECISION,
    hours_count            INTEGER NOT NULL,
    avg_temp_c             NUMERIC(8, 2),
    min_temp_c             NUMERIC(8, 2),
    max_temp_c             NUMERIC(8, 2),
    avg_humidity_pct       NUMERIC(8, 2),
    total_precipitation_mm NUMERIC(10, 2),
    precip_hours_count     INTEGER NOT NULL,
    precip_hours_share     NUMERIC(8, 4),
    max_wind_speed_kmh     NUMERIC(8, 2),
    mart_updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
DROP TABLE IF EXISTS scale_v4.mart_weather_daily_indexed;
CREATE TABLE scale_v4.mart_weather_daily_indexed (
    LIKE scale_v4.mart_weather_daily_unindexed INCLUDING DEFAULTS
);

DROP TABLE IF EXISTS scale_v4.mart_weather_daily_part CASCADE;
CREATE TABLE scale_v4.mart_weather_daily_part (
    city                   TEXT NOT NULL,
    obs_date               DATE NOT NULL,
    obs_month              DATE NOT NULL,
    obs_year               INTEGER NOT NULL,
    thermal_regime         TEXT NOT NULL,
    latitude               DOUBLE PRECISION,
    longitude              DOUBLE PRECISION,
    elevation_m            DOUBLE PRECISION,
    hours_count            INTEGER NOT NULL,
    avg_temp_c             NUMERIC(8, 2),
    min_temp_c             NUMERIC(8, 2),
    max_temp_c             NUMERIC(8, 2),
    avg_humidity_pct       NUMERIC(8, 2),
    total_precipitation_mm NUMERIC(10, 2),
    precip_hours_count     INTEGER NOT NULL,
    precip_hours_share     NUMERIC(8, 4),
    max_wind_speed_kmh     NUMERIC(8, 2),
    mart_updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, obs_date)
) PARTITION BY RANGE (obs_date);

DO $$
DECLARE
    yr INT;
BEGIN
    FOR yr IN 2012..2026 LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS scale_v4.mart_weather_daily_part_%s
             PARTITION OF scale_v4.mart_weather_daily_part
             FOR VALUES FROM (%L) TO (%L);',
            yr,
            make_date(yr, 1, 1),
            make_date(yr + 1, 1, 1)
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS idx_v4_part_city_date
    ON scale_v4.mart_weather_daily_part (city, obs_date);

CREATE INDEX IF NOT EXISTS idx_v4_part_obs_date_brin
    ON scale_v4.mart_weather_daily_part USING BRIN (obs_date);

CREATE INDEX IF NOT EXISTS idx_v4_part_regime_date
    ON scale_v4.mart_weather_daily_part (thermal_regime, obs_date);
