from airflow.providers.postgres.hooks.postgres import PostgresHook

from .config import PIPELINE_NAME

UPSERT_WATERMARK_SQL = """
INSERT INTO stg.etl_watermarks (pipeline_name, last_loaded_date, last_batch_id, updated_at)
SELECT %s, MAX(measured_at::DATE), %s, CURRENT_TIMESTAMP
FROM stg.weather_hourly_raw
WHERE batch_id = %s
ON CONFLICT (pipeline_name) DO UPDATE SET
    last_loaded_date = GREATEST(stg.etl_watermarks.last_loaded_date, EXCLUDED.last_loaded_date),
    last_batch_id = CASE
        WHEN EXCLUDED.last_loaded_date >= stg.etl_watermarks.last_loaded_date
            THEN EXCLUDED.last_batch_id
        ELSE stg.etl_watermarks.last_batch_id
    END,
    updated_at = CURRENT_TIMESTAMP;
"""


def update_watermark(conn_id: str, batch_id: str) -> None:
    hook = PostgresHook(postgres_conn_id=conn_id)
    hook.run(UPSERT_WATERMARK_SQL, parameters=(PIPELINE_NAME, batch_id, batch_id))