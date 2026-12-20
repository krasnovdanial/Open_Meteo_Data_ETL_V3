from datetime import timedelta
import json
import logging
import os
from pathlib import Path
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .bronze import (
    MinioConfig,
    read_bronze_prefix_as_stg_rows,
    write_rows_to_bronze,
)
from .config import (
    API_URL,
    CITIES,
    DEFAULT_START_DATE,
    HOURLY_METRICS,
    PIPELINE_NAME,
    SAMPLE_DIR,
)

logger = logging.getLogger(__name__)


def _build_http_session() -> requests.Session:
    retry = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def _fetch_from_api(batch_id: str, start_date: str, end_date: str) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    with _build_http_session() as session:
        for loc in CITIES:
            resp = session.get(
                API_URL,
                params={
                    "latitude": loc["latitude"],
                    "longitude": loc["longitude"],
                    "start_date": start_date,
                    "end_date": end_date,
                    "hourly": ",".join(HOURLY_METRICS),
                    "timezone": "UTC",
                },
                timeout=30,
            )
            resp.raise_for_status()
            payload = resp.json()
            hourly = payload["hourly"]
            elevation = payload.get("elevation", 0.0)

            rows.extend(
                (
                    batch_id,
                    loc["city"],
                    payload["latitude"],
                    payload["longitude"],
                    elevation,
                    ts,
                    hourly["temperature_2m"][idx],
                    hourly["relative_humidity_2m"][idx],
                    hourly["precipitation"][idx],
                    hourly["wind_speed_10m"][idx],
                )
                for idx, ts in enumerate(hourly["time"])
            )
    return rows


def _load_from_sample(batch_id: str, sample_file: str) -> list[tuple[Any, ...]]:
    raw_items = json.loads((SAMPLE_DIR / sample_file).read_text(encoding="utf-8"))
    return [
        (
            batch_id,
            item["city"],
            item["latitude"],
            item["longitude"],
            item.get("elevation", 0.0),
            item["measured_at"],
            item["temperature_2m"],
            item["relative_humidity"],
            item["precipitation"],
            item["wind_speed_10m"],
        )
        for item in raw_items
    ]


def resolve_batch_window(conn_id: str, conf: dict[str, Any]) -> dict[str, str]:
    if parquet_prefix := conf.get("parquet_prefix"):
        return {
            "mode": "parquet",
            "parquet_prefix": parquet_prefix,
            "batch_id": conf.get("batch_id", f"parquet_{Path(parquet_prefix).stem}"),
        }

    if sample_file := conf.get("sample_file"):
        return {
            "mode": "sample",
            "sample_file": sample_file,
            "batch_id": conf.get("batch_id", Path(sample_file).stem),
        }

    if conf.get("start_date") and conf.get("end_date"):
        start_d, end_d = conf["start_date"], conf["end_date"]
    else:
        hook = PostgresHook(postgres_conn_id=conn_id)
        row = hook.get_first(
            "SELECT last_loaded_date FROM stg.etl_watermarks WHERE pipeline_name = %s;",
            parameters=(PIPELINE_NAME,),
        )
        start_dt = (row[0] + timedelta(days=1)) if row else DEFAULT_START_DATE
        end_dt = start_dt + timedelta(days=1)
        start_d, end_d = start_dt.isoformat(), end_dt.isoformat()

    return {
        "mode": "api",
        "start_date": start_d,
        "end_date": end_d,
        "batch_id": conf.get("batch_id", f"api_{start_d}_{end_d}"),
    }


def extract_to_stg(conn_id: str, batch_meta: dict[str, str]) -> int:
    batch_id = batch_meta["batch_id"]
    mode = batch_meta["mode"]
    if mode == "parquet":
        cfg = MinioConfig.from_env()
        rows = read_bronze_prefix_as_stg_rows(
            cfg,
            batch_meta["parquet_prefix"],
            override_batch_id=batch_id,
        )
    elif mode == "sample":
        rows = _load_from_sample(batch_id, batch_meta["sample_file"])
    else:
        rows = _fetch_from_api(batch_id, batch_meta["start_date"], batch_meta["end_date"])

    if mode != "parquet" and os.getenv("BRONZE_SYNC_ENABLED", "false").lower() == "true":
        try:
            cfg = MinioConfig.from_env()
            written = write_rows_to_bronze(rows, batch_id=batch_id, cfg=cfg)
            logger.info("Mirrored batch_id=%s to Bronze Parquet (%d files)", batch_id, len(written))
        except Exception as exc:
            logger.warning("Bronze Parquet sync skipped for batch_id=%s: %s", batch_id, exc)

    hook = PostgresHook(postgres_conn_id=conn_id)
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM stg.weather_hourly_raw WHERE batch_id = %s;", (batch_id,))
        execute_values(
            cur,
            """
            INSERT INTO stg.weather_hourly_raw (
                batch_id, city, latitude, longitude, elevation_m,
                measured_at, temperature_2m, relative_humidity, precipitation, wind_speed_10m
            ) VALUES %s;
            """,
            rows,
            page_size=1000,
        )
        conn.commit()
    return len(rows)