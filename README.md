````markdown
# Open-Meteo Historical Weather DWH (V3)

Пайплайн погоды Open-Meteo (Bergen, Budapest, Moscow, Vienna, Zurich) в Apache Airflow, PostgreSQL, dbt (`astronomer-cosmos`) и Apache Superset: загрузка в STG, DQ с карантином, инкрементальный ODS, SCD2-снапшот станций, аналитическая витрина `ods.mart_weather_daily`, автотесты (`dbt test`), watermark и BI-дашборд. Материалы 1-го этапа — в `historical_batch/`, код ETL — в `src/weather_etl/`, модели и тесты dbt — в `dbt/`, DDL — в `sql/init_dwh.sql`.

## Архитектура и слои

```mermaid
flowchart LR
    API[Open-Meteo Archive / Samples] --> STG[STG: raw, quarantine, watermarks]
    STG --> DQ{DQ checks}
    DQ -->|fail| Q[stg.weather_quarantine]
    DQ -->|pass| DBT[dbt: stg view -> ods_hourly_observations + profile -> scd2]
    DBT --> MART[ods.mart_weather_daily]
    DBT --> TEST[dbt test]
    TEST --> WM[stg.etl_watermarks]
    MART --> BI[Apache Superset]
```

- **STG (`stg.weather_hourly_raw`, `stg.weather_quarantine`, `stg.etl_watermarks`):** почасовые сырые данные по `batch_id` (идемпотентная перезапись по `batch_id`), карантин нарушений (`NOT_NULL_VIOLATION`, `RANGE_VIOLATION`, `DUPLICATE_KEY`) и watermark (`GREATEST` по дате после успеха всего контура).
- **ODS и SCD2 (`ods_stg.stg_weather_observations`, `ods_ods.ods_hourly_observations`, `ods_ods.ods_station_profile_current`, `ods.scd2_weather_stations`):** очищенные почасовые факты (`delete+insert` по `(city, measured_at)`), текущий профиль станции и история изменений (`check` по `elevation_m`, `thermal_regime`, `invalidate_hard_deletes=True`).

## DAG и запуск

Конвейер в `dags/open_meteo_pipeline_dag.py`: `prepare_batch → load_staging → validate_data_quality → dbt_dwh_transformations (Cosmos) → commit_watermark`.

```bash
cp .env.example .env
mkdir -p logs
docker compose up -d --build
```

Airflow UI: <http://localhost:18080>, Superset: <http://localhost:8088>, PostgreSQL DWH: `localhost:5433`. Примеры запусков с `sample_data/` и API-диапазонами:

```bash
docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_01.json","batch_id":"batch_2026_01_01"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"start_date":"2026-01-01","end_date":"2026-01-31","batch_id":"batch_2026_01"}'
```

## ДЗ-3: Витрина `ods.mart_weather_daily` и дашборд Superset

### Проектирование и физическая модель
- **Потребитель и вопросы:** аналитик инфраструктуры / логистики — динамика температуры (`avg/min/max_temp_c`), нагрузка осадков (`total_precipitation_mm`, доля влажных часов) и пиковый ветер (`max_wind_speed_kmh`) по городам, датам и режимам `thermal_regime` (`subzero`, `cool`, `mild`), плюс полнота суток (`hours_count` в `1..24`).
- **Зерно и ключ:** 1 строка = `(city, obs_date)`, соединяет факты `ods_hourly_observations` и `ods_station_profile_current` (`LEFT JOIN` по `city`). Неполные сутки сохраняются с явным `hours_count`.
- **Формулы:** `precip_hours_share = precip_hours_count / NULLIF(hours_count, 0)`; в BI применяются взвешенные агрегации: температура `SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0)` и доля влажных часов `SUM(precip_hours_count) * 100.0 / NULLIF(SUM(hours_count), 0)`.
- **Физическое представление:** инкрементальная таблица PostgreSQL (`materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key=['city', 'obs_date']`) вместо `view` — для быстрого отклика BI, индексирования и точечного пересчёта.

### Сборка, тесты и BI
```bash
docker compose exec -T airflow-scheduler bash -c '
rm -rf /tmp/dbt_work && cp -r /opt/airflow/dbt /tmp/dbt_work
cd /tmp/dbt_work && dbt deps --profiles-dir /tmp/dbt_work && \
dbt run --profiles-dir /tmp/dbt_work && dbt test --profiles-dir /tmp/dbt_work'

docker compose exec -T superset python /app/bi/setup_superset_dashboard.py
```

Альтернатива для BI — импорт `bi/superset_dashboard_export.zip` в Superset (`<http://localhost:8088/superset/dashboard/open-meteo-daily-weather/>`). Дашборд содержит KPI, динамику по месяцам, распределение `thermal_regime`, сравнение городов по осадкам и доле влажных часов, детальную таблицу и фильтры `City`, `Thermal Regime`, `Day` (скриншоты — в `bi/screenshots/`).

### Проверки, инкремент и оптимизация
- **Тесты и сверка:** `dbt test` проходит (19 PASS, включая уникальность `(city, obs_date)` и `dbt/tests/assert_mart_matches_ods.sql`). Сверка Superset BI с SQL по `ods.mart_weather_daily` (2026-01-01..2026-12-17, 1 755 строк): все города — `10.69 °C`, `4983.90 mm`, `20.28%`, `41.40 km/h`; `Moscow` — `7.32 °C`, `637.60 mm`, `19.81%`, `31.60 km/h` (расхождений `0.00`).
- **Инкремент и идемпотентность:** инкремент пересчитывает только `(city, obs_date)` с `updated_at > MAX(source_updated_at)` витрины; повторный запуск того же батча не меняет строки и метрики (детали — в `evidence/hw3_01_mart_incremental_and_idempotency.txt` и `evidence/hw3_05_full_2026_load_summary.txt`).
- **Оптимизация:** `post_hook` создаёт B-Tree индексы `idx_mart_weather_daily_city_date` `(city, obs_date)` и `idx_mart_weather_daily_obs_date` `(obs_date)`. На 1 755 строках время запроса для `Moscow` снизилось с `0.152 ms` (`Seq Scan`) до `0.106 ms` (`Index Scan`), а на бенчмарке 50 000 строк — с `2.043 ms` (`Seq Scan`, `711` buffers) до `0.116 ms` (`Bitmap Index Scan`, `24` buffers, ускорение в `17.6×`; см. `evidence/hw3_03_optimization_explain.txt`).

## Безопасность
Секреты и пароли хранятся локально в `.env` (шаблон — `.env.example`), в экспорте Superset пароль БД замаскирован; `.gitignore` исключает `.env`, логи, артефакты dbt и кеши.