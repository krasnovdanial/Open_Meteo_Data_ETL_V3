{{ config(
    materialized='incremental',
    unique_key=['city', 'obs_date'],
    incremental_strategy='delete+insert',
    post_hook=[
        "CREATE INDEX IF NOT EXISTS idx_mart_weather_daily_city_date ON {{ this }} (city, obs_date)",
        "CREATE INDEX IF NOT EXISTS idx_mart_weather_daily_obs_date ON {{ this }} (obs_date)"
    ]
) }}

with
{% if is_incremental() %}
affected_keys as (
    select distinct
        city,
        date_trunc('day', measured_at)::date as obs_date
    from {{ ref('ods_hourly_observations') }}
    where city is not null
      and measured_at is not null
      and updated_at > (
          select coalesce(max(source_updated_at), timestamp with time zone '1900-01-01 00:00:00+00')
          from {{ this }}
      )
),
{% endif %}

source_obs as (
    select
        obs.city,
        obs.latitude,
        obs.longitude,
        obs.elevation_m,
        obs.measured_at,
        date_trunc('day', obs.measured_at)::date as obs_date,
        obs.temperature_c,
        obs.humidity_pct,
        obs.precipitation_mm,
        obs.wind_speed_kmh,
        obs.heat_index_c,
        obs.updated_at
    from {{ ref('ods_hourly_observations') }} as obs
    {% if is_incremental() %}
    inner join affected_keys as ak
        on obs.city = ak.city
       and date_trunc('day', obs.measured_at)::date = ak.obs_date
    {% endif %}
    where obs.city is not null
      and obs.measured_at is not null
),

station_profiles as (
    select
        city,
        thermal_regime
    from {{ ref('ods_station_profile_current') }}
),

daily_metrics as (
    select
        obs.city,
        obs.obs_date,
        date_trunc('month', obs.obs_date)::date as obs_month,
        extract(year from obs.obs_date)::int as obs_year,
        coalesce(sp.thermal_regime, 'unknown') as thermal_regime,
        max(obs.latitude) as latitude,
        max(obs.longitude) as longitude,
        max(obs.elevation_m) as elevation_m,
        count(*)::int as hours_count,
        round(avg(obs.temperature_c)::numeric, 2) as avg_temp_c,
        min(obs.temperature_c) as min_temp_c,
        max(obs.temperature_c) as max_temp_c,
        round(avg(obs.humidity_pct)::numeric, 2) as avg_humidity_pct,
        round(coalesce(sum(obs.precipitation_mm), 0)::numeric, 2) as total_precipitation_mm,
        count(*) filter (where coalesce(obs.precipitation_mm, 0) > 0)::int as precip_hours_count,
        round(
            (
                count(*) filter (where coalesce(obs.precipitation_mm, 0) > 0)::numeric
                / nullif(count(*), 0)
            ),
            4
        ) as precip_hours_share,
        max(obs.wind_speed_kmh) as max_wind_speed_kmh,
        round(avg(obs.heat_index_c)::numeric, 2) as avg_heat_index_c,
        max(obs.heat_index_c) as max_heat_index_c,
        max(obs.updated_at) as source_updated_at,
        now() as mart_updated_at
    from source_obs as obs
    left join station_profiles as sp
        on obs.city = sp.city
    group by obs.city, obs.obs_date, coalesce(sp.thermal_regime, 'unknown')
)

select *
from daily_metrics
