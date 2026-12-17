from collections import Counter

from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook

DQ_CHECK_SQL = """
WITH batch_rows AS (
    SELECT
        batch_id,
        city,
        measured_at,
        temperature_2m,
        relative_humidity,
        COUNT(*) OVER (PARTITION BY city, measured_at) AS key_cnt
    FROM stg.weather_hourly_raw
    WHERE batch_id = %s
),
violations AS (
    SELECT batch_id, city, measured_at, temperature_2m, relative_humidity, 'NOT_NULL_VIOLATION' AS rule_failed
    FROM batch_rows
    WHERE city IS NULL OR measured_at IS NULL OR temperature_2m IS NULL
    UNION ALL
    SELECT batch_id, city, measured_at, temperature_2m, relative_humidity, 'RANGE_VIOLATION'
    FROM batch_rows
    WHERE temperature_2m NOT BETWEEN -90 AND 60 OR relative_humidity NOT BETWEEN 0 AND 100
    UNION ALL
    SELECT batch_id, city, measured_at, temperature_2m, relative_humidity, 'DUPLICATE_KEY'
    FROM batch_rows
    WHERE key_cnt > 1
),
inserted AS (
    INSERT INTO stg.weather_quarantine (
        batch_id, city, measured_at, temperature_2m, relative_humidity, rule_failed
    )
    SELECT batch_id, city, measured_at, temperature_2m, relative_humidity, rule_failed
    FROM violations
    RETURNING rule_failed, city, measured_at
)
SELECT
    rule_failed,
    CASE
        WHEN rule_failed = 'DUPLICATE_KEY' THEN COUNT(DISTINCT (COALESCE(city, ''), COALESCE(measured_at, '')))
        ELSE COUNT(*)
    END AS error_cnt
FROM inserted
GROUP BY rule_failed;
"""


def run_dq_checks(conn_id: str, batch_id: str) -> dict[str, int]:
    hook = PostgresHook(postgres_conn_id=conn_id)
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM stg.weather_quarantine WHERE batch_id = %s;", (batch_id,))
        cur.execute(DQ_CHECK_SQL, (batch_id,))
        counts = Counter(dict(cur.fetchall()))
        conn.commit()

    summary = {
        "null_errors": counts["NOT_NULL_VIOLATION"],
        "range_errors": counts["RANGE_VIOLATION"],
        "duplicate_keys": counts["DUPLICATE_KEY"],
    }
    if any(summary.values()):
        raise AirflowFailException(
            f"DQ failed for batch_id={batch_id}: "
            f"null={summary['null_errors']}, range={summary['range_errors']}, dup_keys={summary['duplicate_keys']}. "
            f"Quarantined in stg.weather_quarantine."
        )
    return summary