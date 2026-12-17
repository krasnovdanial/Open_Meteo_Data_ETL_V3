{% snapshot scd2_weather_stations %}

{{
    config(
        target_schema='ods',
        unique_key='city',
        strategy='check',
        check_cols=['elevation_m', 'thermal_regime'],
        invalidate_hard_deletes=True
    )
}}

SELECT
    city,
    latitude,
    longitude,
    elevation_m,
    thermal_regime,
    observed_at
FROM {{ ref('ods_station_profile_current') }}

{% endsnapshot %}
