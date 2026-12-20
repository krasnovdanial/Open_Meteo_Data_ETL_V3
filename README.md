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

## Этап 4 (V4): контур масштабирования и производительности (MinIO Parquet + Partitioned PostgreSQL + ClickHouse)

Контур V4 расширяет стек (через Compose-профиль `v4`, не затрагивая рабочий контур V3 и `ods.mart_weather_daily`):
- **Bronze-слой в MinIO (S3) в Apache Parquet (`zstd`):** модуль `src/weather_etl/bronze.py` записывает и валидирует схему (`city`, `latitude`, `longitude`, `elevation_m`, `measured_at`, `temperature_2m`, `relative_humidity`, `precipitation`, `wind_speed_10m`, `batch_id`, `ingested_at`) по партиционированной структуре `bronze/open_meteo_hourly/year=YYYY/month=MM/batch_id=<id>/part-000.parquet`. В `src/weather_etl/extract.py` добавлена поддержка `mode="parquet"` (восстановление/загрузка батчей из MinIO) и опциональное зеркалирование API/сэмплов (`BRONZE_SYNC_ENABLED=true`).
- **Объём и хранение (120 городов × 15 лет, `2012-01-01..2026-12-31`):**
  - **MinIO Bronze Parquet (`zstd`):** `15 779 520` почасовых строк в `180` файлах (`70.04 MiB`, ~`4.65 B/row`).
  - **ClickHouse (`weather_v4`, `ReplacingMergeTree`):** `hourly_observations` — `15 779 520` строк (`189.88 MiB` сжато / `1.09 GiB` несжато, `5.87×`); `mart_weather_daily` — `657 480` строк (`14.94 MiB` сжато / `47.91 MiB` несжато, `3.21×`).
  - **PostgreSQL (`scale_v4`, `PARTITION BY RANGE (obs_date)` — 15 годовых партиций + B-Tree `(city, obs_date)` и `BRIN (obs_date)`):** `657 480` дневных строк (`93 MB` без индексов / `113 MB` с индексами / `159 MB` партиционированная с индексами). Сверка взвешенной температуры, суммы осадков, доли влажных часов и пикового ветра между PostgreSQL и ClickHouse проходит без расхождений.

### Запуск V4 и бенчмарков
```bash
# 1. Поднять V3 + MinIO + ClickHouse
docker compose --profile v4 up -d

# 2. Сгенерировать 15.78M почасовых строк -> MinIO Parquet -> ClickHouse -> Partitioned Postgres
.venv/bin/python scripts/v4_scale_pipeline.py

# 3. Запустить бенчмарки EXPLAIN (ANALYZE, BUFFERS), ClickHouse и Superset API
.venv/bin/python scripts/v4_benchmark.py
```

### Сводка замеров производительности (657 480 дневных строк / 15.78M почасовых)

| Запрос | PG без индексов | PG с индексами | PG партиционир. (pruning) | ClickHouse Mart | Ускорение PG Part vs Unidx |
|---|---:|---:|---:|---:|---:|
| `Q1` KPI за 2025 (120 городов) | `55.82 ms` | `42.80 ms` | `33.96 ms` (1/15 партиций) | `9.34 ms` | `1.6×` (`6.0×` в CH) |
| `Q2` `Moscow`, Q1 2025 | `34.12 ms` | `0.11 ms` | `0.14 ms` (1/15 партиций) | `5.63 ms` | `249.0×` |
| `Q3` `GROUP BY city, regime` (2024–2026) | `38.43 ms` | `39.29 ms` | `37.85 ms` (3/15 партиций) | `10.08 ms` | `1.0×` (`3.8×` в CH) |
| `Q4` Месячная динамика 5 городов (2025) | `19.47 ms` | `1.18 ms` | `0.99 ms` (1/15 партиций) | `6.41 ms` | `19.7×` |

- **ClickHouse напрямую по 15.78M почасовых строк:** полный скан всех 15 лет (`376.21 MiB`) — `159.35 ms`; срез `Moscow Q1 2025` — `4.55 ms`.
- **Apache Superset (live API, без кеша):** метаданные дашборда — `19.1 ms`, `POST /api/v1/chart/data` по V3 — `78–80 ms` (HTTP 200), SQL Lab end-to-end по V4 партиционированной витрине (`657 480` строк) — `102.7–126.6 ms`.
- Подробные артефакты замеров сохранены в `evidence/hw4_volume_and_storage.txt`, `evidence/hw4_explain_and_clickhouse.txt` и `evidence/hw4_superset_latency.txt`.

## Безопасность
Секреты и пароли хранятся локально в `.env` (шаблон — `.env.example`), в экспорте Superset пароль БД замаскирован; `.gitignore` исключает `.env`, логи, артефакты dbt и кеши.
