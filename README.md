# Open-Meteo Historical Weather DWH (V3) — ДЗ-3

Аналитическая витрина `ods.mart_weather_daily` и дашборд Apache Superset поверх подготовленного DWH погоды Open-Meteo (Bergen, Budapest, Moscow, Vienna, Zurich). Проект продолжает ДЗ-1 и ДЗ-2: материалы 1-го этапа лежат в `historical_batch/`, код ETL — в `src/weather_etl/`, модели и тесты dbt — в `dbt/`, DDL — в `sql/init_dwh.sql`, артефакты проверок — в `evidence/`.

## Архитектура и путь данных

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

- **Источник и выборка:** почасовые наблюдения Open-Meteo по 5 городам (`sample_data/` и API-диапазоны, в сводном прогоне 2026 — `2026-01-01..2026-12-17`, 1 755 дневных строк).
- **Слои:**
  - `stg.weather_hourly_raw`, `stg.weather_quarantine`, `stg.etl_watermarks` — загрузка по `batch_id`, карантин (`NOT_NULL_VIOLATION`, `RANGE_VIOLATION`, `DUPLICATE_KEY`), watermark (`GREATEST`).
  - `ods_stg.stg_weather_observations`, `ods_ods.ods_hourly_observations`, `ods_ods.ods_station_profile_current`, `ods.scd2_weather_stations` — очищенные факты (`delete+insert` по `(city, measured_at)`), текущий профиль станции и SCD2-история (`elevation_m`, `thermal_regime`, `invalidate_hard_deletes=True`).
  - `ods.mart_weather_daily` — итоговая витрина для BI.

## 1. Проектирование витрины `ods.mart_weather_daily`

- **Потребитель и вопросы:** аналитик инфраструктуры и логистики:
  1. Как меняются средняя, минимальная и максимальная температура по городам и месяцам?
  2. Где выше нагрузка осадков и доля влажных часов (`precip_hours_share`)?
  3. Какой пиковый ветер (`max_wind_speed_kmh`) фиксируется в разрезе городов и режимов `thermal_regime` (`subzero`, `cool`, `mild`)?
- **Гранулярность и ключ:** 1 строка = `(city, obs_date)`.
- **Измерения и фильтры:** `city`, `obs_date`, `thermal_regime`, атрибуты профиля станции (`LEFT JOIN ods_station_profile_current ON city`). Неполные сутки сохраняются с явным `hours_count` (`1..24`).
- **Показатели и правила расчёта:**
  - `avg_temp_c`, `min_temp_c`, `max_temp_c` (°C), `total_precipitation_mm` (mm), `max_wind_speed_kmh` (km/h), `hours_count` (ч), `precip_hours_count` (ч).
  - `precip_hours_share = precip_hours_count / NULLIF(hours_count, 0)`.
  - В BI для агрегации по периодам/городам используются взвешенные формулы: температура `SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0)` и доля влажных часов `SUM(precip_hours_count) * 100.0 / NULLIF(SUM(hours_count), 0)`.
- **Физическая модель и обновление:** инкрементальная таблица PostgreSQL (`materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key=['city', 'obs_date']`) вместо `view` — для быстрого отклика BI, индексации и пересчёта только затронутых `(city, obs_date)` с `updated_at > MAX(source_updated_at)`. Повторный запуск того же батча идемпотентен.

## 2. Запуск и воспроизведение

### Подготовка окружения
```bash
cp .env.example .env
mkdir -p logs
docker compose up -d --build
```

- Airflow UI: <http://localhost:18080>
- Apache Superset: <http://localhost:8088> (дашборд: `/superset/dashboard/open-meteo-daily-weather/`)
- PostgreSQL DWH: `localhost:5433`

### Загрузка и обновление витрины
DAG `dags/open_meteo_pipeline_dag.py`: `prepare_batch → load_staging → validate_data_quality → dbt_dwh_transformations (Cosmos) → commit_watermark`.

```bash
docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_01.json","batch_id":"batch_2026_01_01"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"start_date":"2026-01-01","end_date":"2026-01-31","batch_id":"batch_2026_01"}'
```

Сборка dbt и тесты:
```bash
docker compose exec -T airflow-scheduler bash -c '
rm -rf /tmp/dbt_work && cp -r /opt/airflow/dbt /tmp/dbt_work
cd /tmp/dbt_work && dbt deps --profiles-dir /tmp/dbt_work && \
dbt run --profiles-dir /tmp/dbt_work && dbt test --profiles-dir /tmp/dbt_work'
```

### Подключение BI и дашборд
```bash
docker compose exec -T superset python /app/bi/setup_superset_dashboard.py
```
Либо импортируйте `bi/superset_dashboard_export.zip` в Superset. Состав дашборда: KPI, динамика по месяцам, распределение `thermal_regime`, сравнение городов по осадкам и доле влажных часов, детальная таблица, фильтры `City`, `Thermal Regime`, `Day`. Скриншоты — в `bi/screenshots/`.

## 3. Проверки, сверка BI и подтверждения

- **Автотесты:** `dbt test` — 19 PASS (уникальность/непустота ключа `(city, obs_date)` и `dbt/tests/assert_mart_matches_ods.sql`).
- **Сверка BI с SQL (`2026-01-01..2026-12-17`, 1 755 строк):**
  - Все города: `10.69 °C`, `4983.90 mm`, `20.28%`, `41.40 km/h`.
  - `Moscow`: `7.32 °C`, `637.60 mm`, `19.81%`, `31.60 km/h` (расхождений `0.00`).
- **Повтор / идемпотентность и инкремент:** подтверждены в `evidence/hw3_01_mart_incremental_and_idempotency.txt` и `evidence/hw3_05_full_2026_load_summary.txt`.

## 4. Дополнительные возможности (до 2 баллов)

- **Инкрементальное обновление витрины:** `delete+insert` по `(city, obs_date)` с фильтром по `updated_at`; повторный прогон не меняет строки и агрегаты (`evidence/hw3_01_mart_incremental_and_idempotency.txt`).
- **Оптимизация индексов:** `post_hook` создаёт B-Tree индексы `idx_mart_weather_daily_city_date` `(city, obs_date)` и `idx_mart_weather_daily_obs_date` `(obs_date)`. На 1 755 строках (`Moscow`) — `0.152 ms` (`Seq Scan`) → `0.106 ms` (`Index Scan`); на бенчмарке 50 000 строк — `2.043 ms` (`Seq Scan`, `711` buffers) → `0.116 ms` (`Bitmap Index Scan`, `24` buffers, `17.6×`; см. `evidence/hw3_03_optimization_explain.txt`).

## Безопасность и репозиторий

Секреты хранятся локально в `.env` (шаблон — `.env.example`), пароль в экспорте Superset замаскирован. `.gitignore` исключает `.env`, логи, `dbt/target`, кеши, объёмные выгрузки и Docker volumes.
``` ````
