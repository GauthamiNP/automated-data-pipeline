"""Settings from the environment, plus the station and city lists.

The lists live in the dbt seeds so that ingestion and the warehouse can never
disagree about which stations exist.
"""

import csv
import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(os.environ.get("PIPELINE_HOME", Path(__file__).resolve().parents[2]))

# Everything the Indian AQI needs except carbon monoxide: stations publish CO in
# mg/m3 but the archive labels it µg/m³, so its unit cannot be trusted.
POLLUTANTS = ("pm25", "pm10", "no2", "so2", "o3")


@dataclass(frozen=True)
class Settings:
    warehouse_dsn: str = field(
        default_factory=lambda: os.environ.get(
            "WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5433/warehouse"
        )
    )
    openaq_url: str = field(
        default_factory=lambda: os.environ.get(
            "OPENAQ_URL", "https://openaq-data-archive.s3.amazonaws.com"
        )
    )
    open_meteo_url: str = field(
        default_factory=lambda: os.environ.get(
            "OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast"
        )
    )
    dbt_bin: str = field(default_factory=lambda: os.environ.get("DBT_BIN", "dbt"))
    export_path: Path = field(
        default_factory=lambda: Path(
            os.environ.get("EXPORT_PATH", ROOT / "dashboard" / "live" / "latest.json")
        )
    )


@dataclass(frozen=True)
class Station:
    station_id: int
    station: str
    city_id: str


@dataclass(frozen=True)
class City:
    city_id: str
    latitude: float
    longitude: float


def _seed(name: str) -> list[dict[str, str]]:
    with open(ROOT / "dbt" / "seeds" / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def stations() -> list[Station]:
    return [Station(int(r["station_id"]), r["station"], r["city_id"]) for r in _seed("stations")]


def cities() -> list[City]:
    return [
        City(r["city_id"], float(r["latitude"]), float(r["longitude"])) for r in _seed("cities")
    ]
