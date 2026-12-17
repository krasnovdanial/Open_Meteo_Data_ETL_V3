from datetime import date
from pathlib import Path
from typing import Any

API_URL = "https://archive-api.open-meteo.com/v1/archive"
PIPELINE_NAME = "open_meteo_hourly"
DEFAULT_START_DATE = date(2026, 1, 1)
SAMPLE_DIR = Path("/opt/airflow/sample_data")

HOURLY_METRICS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)

CITIES: tuple[dict[str, Any], ...] = (
    {"city": "Moscow", "latitude": 55.7558, "longitude": 37.6173},
    {"city": "Vienna", "latitude": 48.2082, "longitude": 16.3738},
    {"city": "Budapest", "latitude": 47.4979, "longitude": 19.0402},
    {"city": "Zurich", "latitude": 47.3769, "longitude": 8.5417},
    {"city": "Bergen", "latitude": 60.3913, "longitude": 5.3221},
)