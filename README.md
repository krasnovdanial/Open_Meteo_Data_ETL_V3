# Open-Meteo Historical Weather DWH (V3) — ДЗ-3

Витрина `ods.mart_weather_daily` и дашборд Apache Superset поверх хранилища почасовых метеоданных Open-Meteo для пяти городов: **Bergen, Budapest, Moscow, Vienna, Zurich**. Проект продолжает ДЗ-1 и ДЗ-2: архивный контур лежит в `historical_batch/`, ETL-пакет — в `src/weather_etl/`, модели и тесты dbt — в `dbt/`, DDL — в `sql/init_dwh.sql`, логи проверок — в `evidence/`.

## Архитектура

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

- **Данные:** почасовые выгрузки из `sample_data/` и API; сводный прогон за 2026 год (`2026-01-01..2026-12-17`) — 1 755 дневных записей.
- **Слои:**
  - `stg.*` (`weather_hourly_raw`, `weather_quarantine`, `etl_watermarks`) — загрузка по `batch_id`, правила `NOT_NULL_VIOLATION`, `RANGE_VIOLATION`, `DUPLICATE_KEY`, монотонный watermark (`GREATEST`).
  - `ods_stg.stg_weather_observations`, `ods_ods.ods_hourly_observations`, `ods_ods.ods_station_profile_current`, `ods.scd2_weather_stations` — очищенные факты (`delete+insert` по `(city, measured_at)`), текущий профиль станции и SCD2-снимки (`elevation_m`, `thermal_regime`, `invalidate_hard_deletes=True`).
  - `ods.mart_weather_daily` — витрина для BI.

## 1. Проектирование витрины `ods.mart_weather_daily`

- **Потребитель и задачи:** аналитик инфраструктуры и логистики:
  1. Динамика средней, минимальной и максимальной температуры по городам и месяцам.
  2. Сравнение городов по осадкам и доле влажных часов (`precip_hours_share`).
  3. Пиковый ветер (`max_wind_speed_kmh`) в разрезе городов и классов `thermal_regime` (`subzero`, `cool`, `mild`).
- **Зерно:** `(city, obs_date)`.
- **Атрибуты и фильтры:** `city`, `obs_date`, `thermal_regime`, характеристики станции (`LEFT JOIN ods_station_profile_current ON city`). Неполные сутки сохраняются вместе с `hours_count` (`1..24`).
- **Метрики:** `avg_temp_c`, `min_temp_c`, `max_temp_c` (°C), `total_precipitation_mm` (mm), `max_wind_speed_kmh` (km/h), `hours_count` (ч), `precip_hours_count` (ч), `precip_hours_share = precip_hours_count / NULLIF(hours_count, 0)`. В Superset агрегаты по периодам считаются взвешенно: по температуре `SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0)`, по доле влажных часов `SUM(precip_hours_count) * 100.0 / NULLIF(SUM(hours_count), 0)`.
- **Материализация:** инкрементальная таблица PostgreSQL (`delete+insert` по `(city, obs_date)`, фильтр по `updated_at > MAX(source_updated_at)`) вместо `view` — ради индексов, предсказуемого времени отклика и идемпотентных перезапусков.

## 2. Запуск

### Окружение

```bash
cp .env.example .env
mkdir -p logs
docker compose up -d --build
```

- Airflow UI: `http://localhost:18080`
- Apache Superset: `http://localhost:8088` (`/superset/dashboard/open-meteo-daily-weather/`)
- PostgreSQL DWH: `localhost:5433`

### Пайплайн и dbt

DAG `dags/open_meteo_pipeline_dag.py`: `prepare_batch → load_staging → validate_data_quality → dbt_dwh_transformations (Cosmos) → commit_watermark`.

```bash
docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_01.json","batch_id":"batch_2026_01_01"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"start_date":"2026-01-01","end_date":"2026-01-31","batch_id":"batch_2026_01"}'

docker compose exec -T airflow-scheduler bash -c '
rm -rf /tmp/dbt_work && cp -r /opt/airflow/dbt /tmp/dbt_work
cd /tmp/dbt_work && dbt deps --profiles-dir /tmp/dbt_work && \
dbt run --profiles-dir /tmp/dbt_work && dbt test --profiles-dir /tmp/dbt_work'
```

### Дашборд Superset

```bash
docker compose exec -T superset python /app/bi/setup_superset_dashboard.py
```

Альтернатива — импорт `bi/superset_dashboard_export.zip`. Внутри: KPI, помесячная динамика, разбивка по `thermal_regime`, сравнение городов по осадкам и доле влажных часов, детальная таблица и фильтры `City`, `Thermal Regime`, `Day`. Скриншоты — в `bi/screenshots/`.

## 3. Проверки и сверка

- **Тесты dbt:** 19 PASS (ключ `(city, obs_date)` и `dbt/tests/assert_mart_matches_ods.sql`).
- **Сверка BI с SQL (`2026-01-01..2026-12-17`, 1 755 строк):**
  - Все города: `10.69 °C`, `4983.90 mm`, `20.28%`, `41.40 km/h`.
  - `Moscow`: `7.32 °C`, `637.60 mm`, `19.81%`, `31.60 km/h` (расхождений `0.00`).
- **Идемпотентность и инкремент:** `evidence/hw3_01_mart_incremental_and_idempotency.txt`, `evidence/hw3_05_full_2026_load_summary.txt`.

## 4. Инкремент и индексы

- **Обновление:** `delete+insert` по `(city, obs_date)` не меняет витрину при повторном прогоне того же батча.
- **Индексы (`post_hook`):** B-Tree `idx_mart_weather_daily_city_date` `(city, obs_date)` и `idx_mart_weather_daily_obs_date` `(obs_date)`. На 1 755 строках (`Moscow`) — `0.152 ms` → `0.106 ms`; на 50 000 строках — `2.043 ms` (`Seq Scan`, `711` buffers) → `0.116 ms` (`Bitmap Index Scan`, `24` buffers, ускорение `17.6×`, см. `evidence/hw3_03_optimization_explain.txt`).

## Безопасность и репозиторий

Локальные секреты — в `.env` (шаблон `.env.example`), пароль в экспорте Superset замаскирован. В `.gitignore` исключены `.env`, логи, `dbt/target`, кеши, дампы и Docker volumes.
