import logging
import shutil
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ExecutionMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)
from cosmos.profiles import PostgresUserPasswordProfileMapping

from weather_etl import extract_to_stg, resolve_batch_window, run_dq_checks, update_watermark

DWH_CONN_ID = "weather_dwh"
DBT_PROJECT_PATH = Path("/opt/airflow/dbt")
DBT_EXECUTABLE = shutil.which("dbt") or "/home/airflow/.local/bin/dbt"
logger = logging.getLogger(__name__)

profile_config = ProfileConfig(
    profile_name="open_meteo_dwh",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id=DWH_CONN_ID,
        profile_args={"schema": "ods"},
    ),
)


@dag(
    dag_id="open_meteo_incremental_dwh",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15)},
    tags=["prod", "open-meteo", "cosmos", "dbt", "scd2"],
)
def open_meteo_pipeline():
    @task
    def prepare_batch() -> dict[str, str]:
        ctx = get_current_context()
        conf = (ctx.get("dag_run").conf or {}) if ctx.get("dag_run") else {}
        return resolve_batch_window(DWH_CONN_ID, conf)

    @task
    def load_staging(batch_meta: dict[str, str]) -> str:
        extract_to_stg(DWH_CONN_ID, batch_meta)
        return batch_meta["batch_id"]

    @task
    def validate_data_quality(batch_id: str) -> str:
        results = run_dq_checks(DWH_CONN_ID, batch_id)
        logger.info("DQ passed for batch_id=%s: %s", batch_id, results)
        return batch_id

    dbt_dwh_transformations = DbtTaskGroup(
        group_id="dbt_dwh_transformations",
        project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            dbt_executable_path=DBT_EXECUTABLE,
        ),
        render_config=RenderConfig(
            test_behavior=TestBehavior.AFTER_ALL,
        ),
        operator_args={
            "install_deps": True,
            "vars": '{"batch_id": "{{ ti.xcom_pull(task_ids=\'validate_data_quality\') }}"}',
        },
    )

    @task
    def commit_watermark(batch_id: str) -> int:
        update_watermark(DWH_CONN_ID, batch_id)
        return 0

    meta = prepare_batch()
    bid = load_staging(meta)
    valid_bid = validate_data_quality(bid)

    valid_bid >> dbt_dwh_transformations >> commit_watermark(valid_bid)


open_meteo_pipeline()
