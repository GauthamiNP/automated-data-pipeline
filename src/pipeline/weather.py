"""Open-Meteo: hourly weather for one city over a date range."""

from datetime import UTC, date, datetime, timedelta

import requests

from pipeline.config import City
from pipeline.errors import PermanentError
from pipeline.http import get

VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "boundary_layer_height",
)

WeatherRow = tuple[datetime, float | None, float | None, float | None, float | None, float | None]


def parse(body: dict) -> list[WeatherRow]:
    hourly = body.get("hourly") or {}
    absent = {"time", *VARIABLES} - hourly.keys()
    if absent:
        raise PermanentError(f"weather: fields missing: {sorted(absent)}")
    if len({len(hourly[k]) for k in ("time", *VARIABLES)}) != 1:
        raise PermanentError("weather: fields differ in length")
    return [
        (datetime.fromisoformat(t).replace(tzinfo=UTC), *values)
        for t, *values in zip(*(hourly[k] for k in ("time", *VARIABLES)), strict=True)
        if any(v is not None for v in values)
    ]


def fetch(
    session: requests.Session, url: str, city: City, start: date, end: date
) -> list[WeatherRow]:
    """Times are UTC. The range starts a day early so the first Indian day is complete."""
    response = get(
        session,
        url,
        params={
            "latitude": city.latitude,
            "longitude": city.longitude,
            "hourly": ",".join(VARIABLES),
            "wind_speed_unit": "ms",
            "timezone": "UTC",
            "start_date": (start - timedelta(days=1)).isoformat(),
            "end_date": end.isoformat(),
        },
    )
    if response.status_code != 200:
        raise PermanentError(f"weather: HTTP {response.status_code}")
    return parse(response.json())
