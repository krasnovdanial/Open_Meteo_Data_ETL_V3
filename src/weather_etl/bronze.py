from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import io
import os
from typing import Any, Iterable

import boto3
from botocore.client import Config
import pyarrow as pa
import pyarrow.parquet as pq

BRONZE_PREFIX = "bronze/open_meteo_hourly"

BRONZE_HOURLY_SCHEMA = pa.schema(
    [
        pa.field("city", pa.string(), nullable=False),
        pa.field("latitude", pa.float64(), nullable=True),
        pa.field("longitude", pa.float64(), nullable=True),
        pa.field("elevation_m", pa.float64(), nullable=True),
        pa.field("measured_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("temperature_2m", pa.float64(), nullable=True),
        pa.field("relative_humidity", pa.float64(), nullable=True),
        pa.field("precipitation", pa.float64(), nullable=True),
        pa.field("wind_speed_10m", pa.float64(), nullable=True),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

REQUIRED_NON_NULL_COLS = ("city", "measured_at", "batch_id", "ingested_at")


@dataclass(frozen=True)
class MinioConfig:
    endpoint_url: str
    access_key: str
    secret_key: str
    bucket: str

    @classmethod
    def from_env(cls, *, use_host_endpoint: bool = False) -> "MinioConfig":
        endpoint_key = "MINIO_HOST_ENDPOINT" if use_host_endpoint else "MINIO_ENDPOINT"
        endpoint = os.getenv(endpoint_key) or os.getenv("MINIO_ENDPOINT") or "http://127.0.0.1:9000"
        return cls(
            endpoint_url=endpoint,
            access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            secret_key=os.getenv("MINIO_ROOT_PASSWORD", ""),
            bucket=os.getenv("MINIO_BUCKET", "weather-lake"),
        )


def build_s3_client(cfg: MinioConfig):
    return boto3.client(
        "s3",
        endpoint_url=cfg.endpoint_url,
        aws_access_key_id=cfg.access_key,
        aws_secret_access_key=cfg.secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(cfg: MinioConfig) -> None:
    s3 = build_s3_client(cfg)
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if cfg.bucket not in existing:
        s3.create_bucket(Bucket=cfg.bucket)


def build_bronze_key(year: int, month: int, batch_id: str, part: int = 0) -> str:
    return (
        f"{BRONZE_PREFIX}/year={year:04d}/month={month:02d}/"
        f"batch_id={batch_id}/part-{part:03d}.parquet"
    )


def validate_bronze_table(table: pa.Table) -> pa.Table:
    expected_names = BRONZE_HOURLY_SCHEMA.names
    missing = [name for name in expected_names if name not in table.column_names]
    if missing:
        raise ValueError(f"Bronze Parquet schema mismatch: missing columns {missing}")

    table = table.select(expected_names).cast(BRONZE_HOURLY_SCHEMA)

    for col in REQUIRED_NON_NULL_COLS:
        null_count = table.column(col).null_count
        if null_count > 0:
            raise ValueError(
                f"Bronze Parquet schema violation: column '{col}' contains {null_count} NULL values"
            )
    return table


def _parse_utc_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise TypeError(f"Unsupported timestamp value: {value!r}")


def rows_to_bronze_table(
    rows: Iterable[tuple[Any, ...]],
    ingested_at: datetime | None = None,
) -> pa.Table:
    ing_ts = ingested_at or datetime.now(timezone.utc)
    rows_list = list(rows)
    if not rows_list:
        empty_cols = [pa.array([], type=field.type) for field in BRONZE_HOURLY_SCHEMA]
        return pa.Table.from_arrays(empty_cols, schema=BRONZE_HOURLY_SCHEMA)

    cols = {
        "city": [str(r[1]) for r in rows_list],
        "latitude": [None if r[2] is None else float(r[2]) for r in rows_list],
        "longitude": [None if r[3] is None else float(r[3]) for r in rows_list],
        "elevation_m": [None if r[4] is None else float(r[4]) for r in rows_list],
        "measured_at": [_parse_utc_timestamp(r[5]) for r in rows_list],
        "temperature_2m": [None if r[6] is None else float(r[6]) for r in rows_list],
        "relative_humidity": [None if r[7] is None else float(r[7]) for r in rows_list],
        "precipitation": [None if r[8] is None else float(r[8]) for r in rows_list],
        "wind_speed_10m": [None if r[9] is None else float(r[9]) for r in rows_list],
        "batch_id": [str(r[0]) for r in rows_list],
        "ingested_at": [ing_ts] * len(rows_list),
    }
    table = pa.table(cols, schema=BRONZE_HOURLY_SCHEMA)
    return validate_bronze_table(table)


def write_bronze_parquet_table(
    table: pa.Table,
    *,
    year: int,
    month: int,
    batch_id: str,
    cfg: MinioConfig,
    part: int = 0,
    compression: str = "zstd",
) -> dict[str, Any]:
    validated = validate_bronze_table(table)
    buf = io.BytesIO()
    pq.write_table(
        validated,
        buf,
        compression=compression,
        use_dictionary=True,
        write_statistics=True,
    )
    payload = buf.getvalue()
    key = build_bronze_key(year=year, month=month, batch_id=batch_id, part=part)

    s3 = build_s3_client(cfg)
    s3.put_object(
        Bucket=cfg.bucket,
        Key=key,
        Body=payload,
        ContentType="application/octet-stream",
    )
    return {"bucket": cfg.bucket, "key": key, "rows": validated.num_rows, "bytes": len(payload)}


def write_rows_to_bronze(
    rows: list[tuple[Any, ...]],
    *,
    batch_id: str,
    cfg: MinioConfig,
    compression: str = "zstd",
) -> list[dict[str, Any]]:
    if not rows:
        return []
    table = rows_to_bronze_table(rows)
    ts_list = table.column("measured_at").to_pylist()
    buckets: dict[tuple[int, int], list[int]] = {}
    for idx, dt in enumerate(ts_list):
        buckets.setdefault((dt.year, dt.month), []).append(idx)

    written: list[dict[str, Any]] = []
    for (year, month), indices in sorted(buckets.items()):
        sub_table = table.take(indices)
        written.append(
            write_bronze_parquet_table(
                sub_table,
                year=year,
                month=month,
                batch_id=batch_id,
                cfg=cfg,
                compression=compression,
            )
        )
    return written


def list_bronze_keys(cfg: MinioConfig, prefix: str = BRONZE_PREFIX) -> list[dict[str, Any]]:
    s3 = build_s3_client(cfg)
    paginator = s3.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    for page in paginator.paginate(Bucket=cfg.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                objects.append({"key": obj["Key"], "size": obj["Size"]})
    return objects


def read_bronze_parquet_bytes(cfg: MinioConfig, key: str) -> bytes:
    s3 = build_s3_client(cfg)
    resp = s3.get_object(Bucket=cfg.bucket, Key=key)
    return resp["Body"].read()


def read_bronze_parquet_table(cfg: MinioConfig, key: str) -> pa.Table:
    raw = read_bronze_parquet_bytes(cfg, key)
    table = pq.read_table(io.BytesIO(raw))
    return validate_bronze_table(table)


def read_bronze_prefix_as_stg_rows(
    cfg: MinioConfig,
    prefix: str,
    override_batch_id: str | None = None,
) -> list[tuple[Any, ...]]:
    keys = [prefix] if prefix.endswith(".parquet") else [o["key"] for o in list_bronze_keys(cfg, prefix)]
    result: list[tuple[Any, ...]] = []
    for key in keys:
        table = read_bronze_parquet_table(cfg, key)
        data = table.to_pydict()
        for i in range(table.num_rows):
            result.append(
                (
                    override_batch_id or data["batch_id"][i],
                    data["city"][i],
                    data["latitude"][i],
                    data["longitude"][i],
                    data["elevation_m"][i],
                    data["measured_at"][i].isoformat(),
                    data["temperature_2m"][i],
                    data["relative_humidity"][i],
                    data["precipitation"][i],
                    data["wind_speed_10m"][i],
                )
            )
    return result
