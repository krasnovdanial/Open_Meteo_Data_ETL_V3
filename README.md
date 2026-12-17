# Open-Meteo Historical Weather DWH (V3)

Проект объединяет исторический батч за 2025 год (**Этап 1**), DWH почасовой погоды Open-Meteo для Bergen, Budapest, Moscow, Vienna и Zurich (**Этап 2**) и дневную аналитическую витрину + BI-дашборд в Apache Superset (**Этап 3**). Материалы первого этапа сохранены в `historical_batch/`. Контур ДЗ-2 и ДЗ-3 реализован в Apache Airflow, PostgreSQL, dbt (через `astronomer-cosmos`) и Apache Superset: загрузка пакета в STG, DQ-проверки с карантином, перенос/обновление фактов в ODS, snapshot истории профилей станций SCD Type 2, инкрементальное построение аналитической витрины `ods.mart_weather_daily`, автотесты (`dbt test`), фиксация watermark и визуализация в BI.

## Архитектура

```mermaid
flowchart LR
    API[Open-Meteo Archive API] --> RAW[STG: weather_hourly_raw]
    FILES[JSON sample batches] --> RAW
    RAW --> DQ{NOT NULL / range / unique key}
    DQ -->|ошибка| Q[STG: weather_quarantine]
    DQ -->|успех| STGV[dbt view: stg_weather_observations]
    STGV --> ODS[ODS: ods_hourly_observations]
    ODS --> PROFILE[dbt view: ods_station_profile_current]
    PROFILE --> SNAP[SCD2 snapshot: scd2_weather_stations]
    ODS --> MART[Mart: ods.mart_weather_daily]
    PROFILE --> MART
    MART --> TEST[dbt test: 19 checks]
    SNAP --> TEST
    TEST --> WM[STG: etl_watermarks]
    MART --> BI[Apache Superset Dashboard]
```

### Физические таблицы STG

| Таблица | Назначение, гранулярность и ключ | Поля и SQL-типы | Обновление |
|---|---|---|---|
| `stg.weather_hourly_raw` | Сырые почасовые строки; зерно логически `(batch_id, city, measured_at)`. В DDL физического PK/UNIQUE нет; уникальность `(city, measured_at)` проверяется для каждого пакета DQ-задачей. | `batch_id VARCHAR(64) NOT NULL`, `city VARCHAR(64) NULL`, `latitude NUMERIC(8,4)`, `longitude NUMERIC(8,4)`, `elevation_m NUMERIC(6,1)`, `measured_at VARCHAR(32)`, `temperature_2m NUMERIC(6,2)`, `relative_humidity NUMERIC(6,2)`, `precipitation NUMERIC(6,2)`, `wind_speed_10m NUMERIC(6,2)`, `source_updated_at TIMESTAMP NOT NULL`, `ingested_at TIMESTAMP NOT NULL`. | `extract_to_stg` удаляет строки с тем же `batch_id` и вставляет пакет заново. |
| `stg.etl_watermarks` | Одна строка на пайплайн; PK `pipeline_name`. Сохраняет прогресс только после успешных run, snapshot и tests. | `pipeline_name VARCHAR(64) PRIMARY KEY`, `last_loaded_date DATE NOT NULL`, `last_batch_id VARCHAR(64) NOT NULL`, `updated_at TIMESTAMP NOT NULL`. | UPSERT; дата обновляется через `GREATEST` и не отступает назад. |
| `stg.weather_quarantine` | Одна строка на каждое нарушение правила; PK `quarantine_id`. Дублируются строки каждого повторяющегося ключа, а DQ-метрика считает число групп таких ключей. | `quarantine_id SERIAL PRIMARY KEY`, `batch_id VARCHAR(64) NOT NULL`, `city VARCHAR(64)`, `measured_at VARCHAR(32)`, `temperature_2m NUMERIC(6,2)`, `relative_humidity NUMERIC(6,2)`, `rule_failed VARCHAR(128) NOT NULL`, `quarantined_at TIMESTAMP NOT NULL`. | Перед проверкой удаляется карантин этого `batch_id`, затем записываются `NOT_NULL_VIOLATION`, `RANGE_VIOLATION` и `DUPLICATE_KEY`; любое нарушение останавливает DAG до dbt. |

### dbt-модели ODS и SCD2

dbt использует target schema `ods` из `dbt/profiles.yml` (при запуске через Airflow профиль формируется автоматически из connection `weather_dwh` посредством `PostgresUserPasswordProfileMapping`). С учётом стандартного dbt-разделения custom schema результирующие модели находятся в `ods_stg` и `ods_ods`; физический источник STG остаётся в `stg`.

| Слой | Назначение, зерно и ключ | Поля и SQL-типы | Материализация и обновление |
|---|---|---|---|
| STG view `ods_stg.stg_weather_observations` | Нормализация исходных значений; одна строка на запись текущего `batch_id`, бизнес-ключ `(city, measured_at)`. | `batch_id VARCHAR(64)`, `city TEXT`, `latitude NUMERIC(8,4)`, `longitude NUMERIC(8,4)`, `elevation_m NUMERIC(6,1)`, `measured_at TIMESTAMP WITHOUT TIME ZONE`, `temperature_c NUMERIC(5,2)`, `humidity_pct NUMERIC(5,2)`, `precipitation_mm NUMERIC(6,2)`, `wind_speed_kmh NUMERIC(6,2)`, `heat_index_c NUMERIC`, `ingested_at TIMESTAMP WITHOUT TIME ZONE`. Типы — SQL cast/выражения из модели и PostgreSQL. | `view`; читает `source('stg_weather','weather_hourly_raw')`, фильтрует `var('batch_id')`, приводит типы и рассчитывает `heat_index_c`. |
| ODS table `ods_ods.ods_hourly_observations` | Очищенные погодные факты; зерно один город × один час; `unique_key = (city, measured_at)`. | `city TEXT`, `latitude NUMERIC(8,4)`, `longitude NUMERIC(8,4)`, `elevation_m NUMERIC(6,1)`, `measured_at TIMESTAMP WITHOUT TIME ZONE`, `temperature_c NUMERIC(5,2)`, `humidity_pct NUMERIC(5,2)`, `precipitation_mm NUMERIC(6,2)`, `wind_speed_kmh NUMERIC(6,2)`, `heat_index_c NUMERIC`, `batch_id VARCHAR(64)`, `updated_at TIMESTAMP WITH TIME ZONE`. | `incremental`, `delete+insert`; повторно обрабатывает тот же ключ без накопления дублей. |
| ODS view `ods_ods.ods_station_profile_current` | Текущая агрегированная характеристика каждой станции; зерно город, ключ `city`. | `city TEXT`, `latitude NUMERIC(8,4)`, `longitude NUMERIC(8,4)`, `elevation_m NUMERIC(6,1)`, `thermal_regime TEXT`, `observed_at TIMESTAMP WITHOUT TIME ZONE`. | `view` поверх ODS; агрегирует профиль станции и климатический режим по фактам. |
| SCD2 snapshot `ods.scd2_weather_stations` | История версий станции; бизнес-ключ `city`, зерно одна версия города. | Бизнес-поля из profile view (`city TEXT`, `latitude NUMERIC(8,4)`, `longitude NUMERIC(8,4)`, `elevation_m NUMERIC(6,1)`, `thermal_regime TEXT`, `observed_at TIMESTAMP WITHOUT TIME ZONE`) плюс dbt metadata `dbt_scd_id TEXT`, `dbt_updated_at TIMESTAMP WITHOUT TIME ZONE`, `dbt_valid_from TIMESTAMP WITHOUT TIME ZONE`, `dbt_valid_to TIMESTAMP WITHOUT TIME ZONE`. | `strategy='check'`, `check_cols=['elevation_m','thermal_regime']`; новое значение закрывает старую версию и создаёт текущую. Удаления исходных ключей инвалидируются через `invalidate_hard_deletes=True`. |

DDL STG: `sql/init_dwh.sql`. Модели: `dbt/models/`; snapshot: `dbt/snapshots/scd2_weather_stations.sql`.

## DAG и инкремент

В `dags/open_meteo_pipeline_dag.py` выделены отдельные Airflow tasks и группа задач `astronomer-cosmos` (`DbtTaskGroup`, 10 узлов dbt run/snapshot/test):

```text
prepare_batch → load_staging → validate_data_quality
  → dbt_dwh_transformations (Cosmos DbtTaskGroup: run + snapshot + test) → commit_watermark
```

Для API-режима, если диапазон не задан явно, следующая граница `start_date = last_loaded_date + 1 day`, `end_date = start_date + 1 day` (обе даты передаются Archive API включительно). Watermark хранится в `stg.etl_watermarks`. Для sample-пакета `batch_id` по умолчанию берётся из имени файла. Инкремент фактов выполняется в dbt-модели ODS с ключом `(city, measured_at)` и стратегией `delete+insert`.

Повторное выполнение того же пакета удаляет его STG-строки и заменяет совпадающие ODS-ключи. Явно переданный диапазон API позволяет переобработать исправленные данные за уже загруженные даты; обычный автоматический режим идёт только вперёд по watermark и сам по себе опоздавшие интервалы не ищет. Исторический источник рассматривается как append-only: ODS автоматически не удаляет наблюдения, отсутствующие в новом пакете. Для SCD2 момент `dbt_valid_from`/`dbt_valid_to` — время обнаружения версии при запуске snapshot, а не `observed_at` (время последнего погодного наблюдения); удаления профилей учитываются настройкой `invalidate_hard_deletes`.

## Запуск из корня

Нужен Docker Compose и доступ к образам:

```bash
cp .env.example .env
python -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
python -c "import secrets; print(secrets.token_hex(32))"
mkdir -p logs
docker compose up -d --build
```

Первая команда генерирует Fernet key для `AIRFLOW__CORE__FERNET_KEY`, вторая — значения для `AIRFLOW__WEBSERVER__SECRET_KEY` и `SUPERSET_SECRET_KEY`. Установите их в `.env` вместе с локальными паролями БД, `AIRFLOW_ADMIN_PASSWORD` и `SUPERSET_ADMIN_PASSWORD`. Airflow UI: <http://localhost:18080>, Apache Superset: <http://localhost:8088>, PostgreSQL DWH опубликован на `localhost:5433`. Для полного сброса контейнеров используйте `docker compose down`; для удаления данных БД понадобится осознанное удаление именованных Docker volumes.

Воспроизводимые входы находятся в `sample_data/`: первый пакет — 240 строк за 1–2 января, второй — 240 строк за 3–4 января, плохой пакет содержит 120 исходных строк и дополнительную некорректную дублирующую запись. Примеры запуска:

```bash
docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_01.json","batch_id":"batch_2026_01_01"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_01.json","batch_id":"batch_2026_01_01"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_2026_01_03.json","batch_id":"batch_2026_01_03"}'

docker compose exec airflow-scheduler airflow dags trigger open_meteo_incremental_dwh \
  --conf '{"sample_file":"batch_bad_dq.json","batch_id":"batch_bad_dq"}'
```

### SQL-проверки слоёв и идемпотентности

Команды ниже читают STG, ODS, watermark, карантин и исторические SCD2-версии:

```bash
docker compose exec -T postgres-dwh psql -U etl_user -d weather_dw <<'SQL'
SELECT batch_id, COUNT(*) AS stg_rows
FROM stg.weather_hourly_raw GROUP BY batch_id ORDER BY batch_id;

SELECT COUNT(*) AS ods_rows,
       COUNT(DISTINCT (city, measured_at)) AS unique_keys,
       MIN(measured_at) AS min_ts, MAX(measured_at) AS max_ts
FROM ods_ods.ods_hourly_observations;

SELECT pipeline_name, last_loaded_date, last_batch_id
FROM stg.etl_watermarks;

SELECT batch_id, rule_failed, COUNT(*) AS quarantined_rows
FROM stg.weather_quarantine GROUP BY batch_id, rule_failed ORDER BY batch_id;

SELECT city, elevation_m, thermal_regime, dbt_valid_from, dbt_valid_to,
       dbt_valid_to IS NULL AS is_current
FROM ods.scd2_weather_stations ORDER BY city, dbt_valid_from;
SQL
```

Для сравнения до/после повтора выполните запрос `COUNT(*)` и `COUNT(DISTINCT (city, measured_at))` после первой и повторной загрузки. Полный текст SQL-команд вынесен в `evidence/verification.sql`.

## Фактические результаты из evidence

Здесь приведены результаты запусков в текущем контейнерном стеке 2026-12-04 и ранее сохранённые результаты:

| Сценарий | Зафиксированный результат |
|---|---|
| `batch_2026_01_01` | 240 строк и 240 уникальных ключей; watermark `2026-01-02`; 5 текущих станций (артефакт: `evidence/01_after_batch1.txt`). |
| Повтор `batch_2026_01_01` | Реальная сверка SQL до/после: `batch_rows=240`, `unique_keys=240` в обоих состояниях (артефакт: `evidence/07_idempotency_after_repeat.txt`). |
| `batch_2026_01_03` | 480 итоговых строк до `2026-01-04 23:00`, 480 уникальных ключей; SCD2 содержит старые закрытые и новые текущие версии; ровно одна текущая версия на город (артефакт: `evidence/08_current_database_validation.txt`). |
| Повтор старого пакета после нового | Число SCD2 версий осталось `8 → 8`, актуальных версий — 5, по одной на город (артефакт: `evidence/16_scd2_idempotency.txt`); watermark остался `2026-01-04 / batch_2026_01_03` (артефакт: `evidence/12_watermark_replay.txt`). |
| Успешная DQ-проверка | Airflow task log: `null_errors=0`, `range_errors=0`, `duplicate_keys=0` (артефакт: `evidence/10_successful_dq_task_log.txt`). |
| `batch_bad_dq` | Run `failed`; лог содержит `AirflowFailException`, `range=1`, `dup_keys=1`; в карантине 3 записи нарушений: 1 `RANGE_VIOLATION` и обе строки повторяющегося ключа с `DUPLICATE_KEY` (артефакты: `evidence/08_current_database_validation.txt`, `evidence/11_failed_dq_task_log.txt`). |
| dbt команды | `dbt run`: 3 PASS; `dbt snapshot`: 1 PASS; `dbt test`: 5 PASS, 0 ошибок (артефакт: `evidence/13_dbt_successful_run.txt`). |
| Проверенные DAG runs | Свежие прогоны первого пакета, повтора и второго пакета имеют `success`; DQ-негативный пакет имеет ожидаемый `failed` (артефакт: `evidence/09_audit_dag_runs.txt`). |

Артефакты и результат Этапа 1: `historical_batch/README.md`, `historical_batch/notebooks/etl.ipynb`, `historical_batch/init/init.sql`.

---

## ДЗ-3: Аналитическая витрина и дашборд

### 1. Проектирование аналитического результата

- **Потребитель:** аналитик городской инфраструктуры / операционный менеджер логистики, планирующий зимнее обслуживание и маршруты по 5 европейским городам (Bergen, Budapest, Moscow, Vienna, Zurich).
- **Бизнес-вопросы, на которые отвечает витрина:**
  1. Как меняется среднесуточная температура и температурный разброс (min/max) по городам в выбранном периоде?
  2. В каких городах наибольшая нагрузка осадков (суммарные осадки в мм и доля часов с осадками в %) и пиковая скорость ветра?
  3. Как распределяются погодные условия по климатическим режимам станций (`thermal_regime`: `subzero`, `cool`, `mild`) и полны ли суточные наблюдения (`hours_count`)?
- **Гранулярность и ключ:** одна строка = **1 город × 1 календарная дата**; уникальный составной ключ `(city, obs_date)`.
- **Измерения:** `city`, `obs_date`, `obs_month`, `obs_year`, `thermal_regime` (из `ods_station_profile_current`), географические атрибуты `latitude`, `longitude`, `elevation_m`.
- **Показатели и правила расчёта:**
  - `hours_count` — `COUNT(*)` почасовых наблюдений за сутки (допустимо `1..24`; неполные сутки сохраняются с явным `hours_count`, чтобы в BI применять взвешенные агрегации).
  - `avg_temp_c`, `min_temp_c`, `max_temp_c` — средняя (округление до 2 знаков), минимальная и максимальная температура за сутки (°C).
  - `avg_humidity_pct` — средняя относительная влажность (%).
  - `total_precipitation_mm` — `ROUND(COALESCE(SUM(precipitation_mm), 0), 2)` — суммарные осадки за сутки (мм).
  - `precip_hours_count` — число часов с осадками (`precipitation_mm > 0`).
  - `precip_hours_share` — доля часов с осадками за сутки (`precip_hours_count / NULLIF(hours_count, 0)`, округление до 4 знаков, диапазон `[0, 1]`).
  - `max_wind_speed_kmh` — максимальная скорость ветра за сутки (км/ч).
  - `avg_heat_index_c`, `max_heat_index_c` — средний и максимальный индекс ощущаемой температуры (°C) из ODS.
  - Технические поля: `source_updated_at` (`MAX(updated_at)` из ODS) и `mart_updated_at` (`NOW()`).
- **Фильтры включения/исключения:** включаются очищенные строки `ods_ods.ods_hourly_observations`, прошедшие DQ-контур ДЗ-2, с условием `city IS NOT NULL AND measured_at IS NOT NULL`. Карантинные записи из `stg.weather_quarantine` в ODS и витрину не попадают.
- **Логическая модель и физическое представление:**
  - Логически витрина (`mart_weather_daily`) объединяет факты почасовых наблюдений (`ods_hourly_observations`) с профилем станций (`ods_station_profile_current` через `LEFT JOIN` по `city`) и агрегирует данные до уровня `(city, obs_date)`.
  - Физически витрина материализована как **инкрементальная таблица PostgreSQL `ods.mart_weather_daily`** (`materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key=['city', 'obs_date']`), а не `view`. Выбор таблицы обоснован предрасчётом агрегаций для быстрого отклика BI-дашборда, возможностью индексирования `(city, obs_date)` и `(obs_date)` через `post_hook`, а также контролем инкрементального обновления без повторного сканирования всей истории ODS.

### 2. Построение витрины и команды запуска

Код витрины: `dbt/models/marts/mart_weather_daily.sql`. Автотесты: `dbt/models/marts/schema.yml` и `dbt/tests/assert_mart_matches_ods.sql`.

Витрина строится автоматически внутри Airflow DAG `open_meteo_incremental_dwh` (`DbtTaskGroup`), а также может быть запущена вручную внутри контейнера:

```bash
docker compose exec -T airflow-scheduler bash -c '
rm -rf /tmp/dbt_work && cp -r /opt/airflow/dbt /tmp/dbt_work
cd /tmp/dbt_work
dbt deps --profiles-dir /tmp/dbt_work
dbt run --profiles-dir /tmp/dbt_work --vars "{\"batch_id\":\"api_2026-01-03_2026-01-04\"}"
dbt test --profiles-dir /tmp/dbt_work --vars "{\"batch_id\":\"api_2026-01-03_2026-01-04\"}"
'
```

Подтверждение построения, ключей, строк и индексов зафиксировано в `evidence/hw3_01_mart_incremental_and_idempotency.txt` (тест инкремента и повтора) и `evidence/hw3_05_full_2026_load_summary.txt` (полная помесячная загрузка за 2026 год):
- Итого в `ods.mart_weather_daily` после загрузки 2026 года (`batch_2026_01` … `batch_2026_12`): **1 755 строк**, **1 755 уникальных ключей** `(city, obs_date)`, период `2026-01-01 .. 2026-12-17` (`351` календарный день × `5` городов), `total_hours = 42 120`, `total_precip_mm = 4 983.90`, `weighted_avg_temp_c = 10.69 °C`.
- Watermark `stg.etl_watermarks`: `last_loaded_date = 2026-12-17`, `last_batch_id = batch_2026_12`.
- Созданы B-Tree индексы: `idx_mart_weather_daily_city_date` на `(city, obs_date)` и `idx_mart_weather_daily_obs_date` на `(obs_date)`.

### 3. Дашборд в Apache Superset

Сервис `superset` поднимается вместе со всем стеком (`docker compose up -d`), доступен на <http://localhost:8088> (логин/пароль из `.env`).

**Воспроизведение дашборда (2 способа):**
1. **Автоматическая настройка одной командой** (создаёт подключение `Open-Meteo DWH`, датасет `ods.mart_weather_daily`, все сохранённые метрики, 8 карточек и опубликованный дашборд с 3 фильтрами):
   ```bash
   docker compose exec -T superset python /app/bi/setup_superset_dashboard.py
   ```
   После этого дашборд доступен по адресу <http://localhost:8088/superset/dashboard/open-meteo-daily-weather/>.
2. **Импорт экспорта Superset:** готовый пакет без паролей находится в `bi/superset_dashboard_export.zip` (в UI: *Dashboards → Import Dashboards*, при импорте указать локальный `DWH_PASSWORD` для `Open-Meteo DWH`).

**Состав дашборда «Open-Meteo Daily Weather Analytics» (8 карточек + 3 фильтра):**
- **KPI 1:** `KPI: Weighted Avg Temperature (°C)` — средневзвешенная по часам температура воздуха (°C).
- **KPI 2:** `KPI: Total Precipitation (mm)` — суммарные осадки за выбранный период и города (мм).
- **KPI 3:** `KPI: Wet Hours Share (%)` — взвешенная доля часов с осадками (%).
- **Динамика:** `Monthly Avg Temperature Dynamics by City (°C)` — сглаженный линейный график среднемесячной температуры (`Time Grain = Month`, чистая ось `Jan–Dec 2026`, `opacity = 0.85`, компактные маркеры без наложения подписей).
- **Распределение режимов:** `Thermal Regime Distribution by City (Days)` — stacked bar chart количества дней (`COUNT(DISTINCT obs_date)`) по климатическим режимам (`subzero`, `cool`, `mild`) для каждого города.
- **Сравнение городов (раздельные шкалы Y):**
  - `City Comparison: Total Precipitation (mm)` — суммарные осадки по городам на собственной шкале `мм` (`0..2 500 мм`).
  - `City Comparison: Wet Hours Share (%)` — взвешенная доля часов с осадками по городам на собственной шкале `%` (`0..40%`).
- **Детальная таблица:** `Daily Weather Details by City & Thermal Regime` — срез по `obs_date`, `city`, `thermal_regime`, `hours_count`, `avg/min/max_temp_c`, `total_precipitation_mm`, `precip_hours_count`, `precip_hours_share`, `max_wind_speed_kmh`.
- **Фильтры (Native Filters):** `City` (`city`), `Thermal Regime` (`thermal_regime`) и `Day` (`obs_date`). Все 3 фильтра привязаны к `ROOT_ID` (`excluded: []`) и **меняют все 8 карточек дашборда**.

**Семантика агрегаций в BI:**
- Вместо простого `AVG(avg_temp_c)` используется взвешенная формула `ROUND(SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0), 2)` — она остаётся точной даже при наличии неполных суток (`hours_count < 24`).
- Вместо некорректного `AVG(precip_hours_share)` используется взвешенная доля `ROUND(SUM(precip_hours_count)::numeric * 100.0 / NULLIF(SUM(hours_count), 0), 2)` (%).
- Суммарные осадки: `SUM(total_precipitation_mm)` (мм); пиковый ветер: `MAX(max_wind_speed_kmh)` (км/ч); число дней: `COUNT(DISTINCT obs_date)`.

Скриншоты дашборда (общий вид и с фильтром `City = Moscow`): `bi/screenshots/`.

### 4. Автоматические проверки и сверка BI ↔ SQL

- **Автоматические тесты (`dbt test` — 19 PASS, 0 ERROR; артефакт `evidence/hw3_02_dbt_test_results.txt`):**
  1. Проверка ключа и обязательных полей: `dbt_utils.unique_combination_of_columns` на `(city, obs_date)`, `not_null` на ключ и показатели, `accepted_range` (`hours_count` в `1..24`), `accepted_values` для `thermal_regime`, `expression_is_true` (`min_temp_c <= avg_temp_c <= max_temp_c`, `precip_hours_count <= hours_count`, `precip_hours_share` в `[0, 1]`).
  2. Содержательная сверка с детальным слоем ODS: singular-тест `dbt/tests/assert_mart_matches_ods.sql` выполняет `FULL OUTER JOIN` витрины `mart_weather_daily` с независимой агрегацией `ods_hourly_observations` по `(city, obs_date)` и проверяет точное совпадение `hours_count`, `avg_temp_c`, `total_precipitation_mm`, `precip_hours_count` (`PASS`, 0 расхождений).
- **Сверка показателей Superset API с SQL-запросом к `ods.mart_weather_daily` при одинаковых фильтрах на полном срезе 2026 года (артефакт `evidence/hw3_04_bi_sql_reconciliation.txt`):**

| Срез (фильтр) | Метрика | SQL (`ods.mart_weather_daily`) | Superset BI API | Расхождение |
|---|---|---:|---:|---:|
| Все 5 городов (`2026-01-01..2026-12-17`) | Weighted Avg Temp (°C) | `10.69` | `10.69` | `0.00` |
| Все 5 городов (`2026-01-01..2026-12-17`) | Total Precipitation (mm) | `4983.90` | `4983.90` | `0.00` |
| Все 5 городов (`2026-01-01..2026-12-17`) | Wet Hours Share (%) | `20.28` | `20.28` | `0.00` |
| Все 5 городов (`2026-01-01..2026-12-17`) | Peak Wind Speed (km/h) | `41.40` | `41.40` | `0.00` |
| `city = 'Moscow'` (`2026-01-01..2026-12-17`) | Weighted Avg Temp (°C) | `7.32` | `7.32` | `0.00` |
| `city = 'Moscow'` (`2026-01-01..2026-12-17`) | Total Precipitation (mm) | `637.60` | `637.60` | `0.00` |
| `city = 'Moscow'` (`2026-01-01..2026-12-17`) | Wet Hours Share (%) | `19.81` | `19.81` | `0.00` |
| `city = 'Moscow'` (`2026-01-01..2026-12-17`) | Peak Wind Speed (km/h) | `31.60` | `31.60` | `0.00` |

### 5. Дополнительная часть: инкрементальное обновление и оптимизация

#### 5.1. Инкрементальное обновление витрины
В `dbt/models/marts/mart_weather_daily.sql` используется `materialized='incremental'`, `unique_key=['city', 'obs_date']`, `incremental_strategy='delete+insert'`. В инкрементальном режиме CTE `affected_keys` выбирает из `ods_hourly_observations` только те пары `(city, obs_date)`, у которых `updated_at > MAX(source_updated_at)` витрины, после чего переагрегирует все почасовые строки только этих затронутых дней. Такой подход корректно обрабатывает как новые даты, так и повторную/запоздалую загрузку старых батчей, не пересчитывая незатронутые периоды.

Подтверждения:
- **Контролируемый тест идемпотентности (`evidence/hw3_01_mart_incremental_and_idempotency.txt`):** Stage 1 (`10` строк за 1–2 янв) → Stage 2 (`INSERT 0 10`, итого `20` строк, `mart_updated_at` за 1–2 янв не изменился) → Stage 3 (повтор того же батча: ровно `20` строк, `20` уникальных ключей, суммы не изменились).
- **Помесячная загрузка всего 2026 года через Airflow DAG (`evidence/hw3_05_full_2026_load_summary.txt`):** все 12 батчей (`batch_2026_01` … `batch_2026_12`) отработали последовательно со статусом `success`, доведя витрину до **1 755 строк** (`42 120` часов). У каждого месяца сохранилась собственная метка `mart_updated_at` (`16:00:41` для января … `16:10:22` для декабря), что подтверждает пересчёт только вновь поступившего месяца без перезаписи ранее загруженных месяцев.

#### 5.2. Обоснованная оптимизация (индексирование под BI-запросы)
Типовой запрос дашборда фильтрует витрину по городу и диапазону дат (`WHERE city = ... AND obs_date BETWEEN ...`). Без индекса PostgreSQL выполняет полный просмотр таблицы (`Seq Scan`). В `mart_weather_daily.sql` через `post_hook` добавлены B-Tree индексы `idx_mart_weather_daily_city_date` на `(city, obs_date)` и `idx_mart_weather_daily_obs_date` на `(obs_date)`.

Замеры `EXPLAIN (ANALYZE, BUFFERS)` на одинаковом BI-запросе (`city = 'Moscow'`, 31 день) сохранены в `evidence/hw3_03_optimization_explain.txt` (реальная витрина `ods.mart_weather_daily` 1 755 строк + воспроизводимый бенчмарк масштабирования `evidence/hw3_optimization_benchmark.sql` на 50 000 строк):

| Набор данных | Состояние | План доступа | Отфильтровано строк | Cost | Execution Time |
|---|---|---|---:|---:|---:|
| `ods.mart_weather_daily` (1 755 строк, 280 kB) | **ДО** (без индексов) | `Seq Scan` | `1 724` | `0.00..66.62` | `0.152 ms` |
| `ods.mart_weather_daily` (1 755 строк, 280 kB) | **ПОСЛЕ** (`post_hook` индексы) | `Index Scan` | `124` | `0.28..31.64` | `0.106 ms` |
| Бенчмарк масштабирования (50 000 строк) | **ДО** (без индекса) | `Seq Scan` (`711` buffers) | `49 969` | `0.00..1587.74` | `2.043 ms` |
| Бенчмарк масштабирования (50 000 строк) | **ПОСЛЕ** (`INDEX (city, obs_date)`) | `Bitmap Index Scan` (`24` buffers) | `0` | `4.67..108.36` | `0.116 ms` (**×17.6 быстрее**) |

## Безопасность и структура репозитория

- ETL-логика вынесена в модульный Python-пакет `src/weather_etl/` (`config.py`, `extract.py`, `quality.py`, `watermark.py`).
- Конфиденциальные параметры подключения, ключи шифрования Airflow и Superset задаются локально через `.env` (по шаблону `.env.example`); в `bi/superset_dashboard_export.zip` пароль БД замаскирован (`XXXXXXXXXX`).
- `.gitignore` исключает `.env`, `.venv/`, `logs/`, `dbt/target/`, `dbt/dbt_packages/`, `dbt/logs/`, `__pycache__/` и `.ruff_cache/`.