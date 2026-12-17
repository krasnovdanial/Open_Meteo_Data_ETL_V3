with ods_daily as (
    select
        city,
        date_trunc('day', measured_at)::date as obs_date,
        count(*)::int as expected_hours_count,
        round(avg(temperature_c)::numeric, 2) as expected_avg_temp_c,
        round(coalesce(sum(precipitation_mm), 0)::numeric, 2) as expected_total_precip_mm,
        count(*) filter (where coalesce(precipitation_mm, 0) > 0)::int as expected_precip_hours_count
    from {{ ref('ods_hourly_observations') }}
    where city is not null
      and measured_at is not null
    group by city, date_trunc('day', measured_at)::date
),
mart_daily as (
    select
        city,
        obs_date,
        hours_count,
        avg_temp_c,
        total_precipitation_mm,
        precip_hours_count
    from {{ ref('mart_weather_daily') }}
)
select
    coalesce(o.city, m.city) as city,
    coalesce(o.obs_date, m.obs_date) as obs_date,
    o.expected_hours_count,
    m.hours_count,
    o.expected_avg_temp_c,
    m.avg_temp_c,
    o.expected_total_precip_mm,
    m.total_precipitation_mm,
    o.expected_precip_hours_count,
    m.precip_hours_count
from ods_daily as o
full outer join mart_daily as m
    on o.city = m.city
   and o.obs_date = m.obs_date
where o.city is null
   or m.city is null
   or o.expected_hours_count <> m.hours_count
   or o.expected_avg_temp_c <> m.avg_temp_c
   or o.expected_total_precip_mm <> m.total_precipitation_mm
   or o.expected_precip_hours_count <> m.precip_hours_count
