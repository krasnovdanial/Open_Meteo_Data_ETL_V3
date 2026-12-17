import json
from datetime import datetime, timedelta
from pathlib import Path

CITIES = [
    {"city": "Bergen", "latitude": 60.39, "longitude": 5.32, "elevation": 12.0, "base_t": 2.0},
    {"city": "Budapest", "latitude": 47.50, "longitude": 19.04, "elevation": 102.0, "base_t": 4.5},
    {"city": "Moscow", "latitude": 55.75, "longitude": 37.62, "elevation": 156.0, "base_t": -3.0},
    {"city": "Vienna", "latitude": 48.21, "longitude": 16.37, "elevation": 171.0, "base_t": 3.8},
    {"city": "Zurich", "latitude": 47.37, "longitude": 8.54, "elevation": 408.0, "base_t": 2.5},
]


def build_batch(start_date: str, days: int, temp_shift: float = 0.0, inject_bad: bool = False):
    start = datetime.strptime(start_date, "%Y-%m-%d")
    records = []
    for c in CITIES:
        elevation = c["elevation"] + (35.0 if (c["city"] == "Moscow" and temp_shift > 0) else 0.0)
        for h in range(days * 24):
            ts = (start + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M")
            records.append(
                {
                    "city": c["city"],
                    "latitude": c["latitude"],
                    "longitude": c["longitude"],
                    "elevation": elevation,
                    "measured_at": ts,
                    "temperature_2m": round(c["base_t"] + temp_shift + (h % 24) * 0.25, 2),
                    "relative_humidity": round(70.0 + (h % 15), 2),
                    "precipitation": round(0.2 if h % 6 == 0 else 0.0, 2),
                    "wind_speed_10m": round(8.5 + (h % 7) * 0.6, 2),
                }
            )
    if inject_bad:
        records.append(
            {
                "city": "Vienna",
                "latitude": 48.21,
                "longitude": 16.37,
                "elevation": 171.0,
                "measured_at": f"{start_date}T00:00",
                "temperature_2m": 145.0,
                "relative_humidity": 130.0,
                "precipitation": 0.0,
                "wind_speed_10m": 5.0,
            }
        )
    return records


if __name__ == "__main__":
    out_dir = Path(__file__).parent
    (out_dir / "batch_2026_01_01.json").write_text(
        json.dumps(build_batch("2026-01-01", days=2, temp_shift=0.0), indent=2)
    )
    (out_dir / "batch_2026_01_03.json").write_text(
        json.dumps(build_batch("2026-01-03", days=2, temp_shift=4.5), indent=2)
    )
    (out_dir / "batch_bad_dq.json").write_text(
        json.dumps(build_batch("2026-01-05", days=1, inject_bad=True), indent=2)
    )
