"""OpenAQ archive: one gzipped CSV per station per local day."""

import csv
import gzip
import io
import zlib
from dataclasses import dataclass
from datetime import date, datetime

import requests

from pipeline.config import POLLUTANTS
from pipeline.errors import PermanentError, TransientError
from pipeline.http import get

REQUIRED = {"location_id", "sensors_id", "datetime", "parameter", "units", "value"}
UNITS = {"µg/m³", "ppb"}


@dataclass(frozen=True)
class Measurement:
    sensor_id: int
    measured_at: datetime
    parameter: str
    unit: str
    value: float


@dataclass(frozen=True)
class DayFile:
    status: str  # loaded | unchanged | missing
    etag: str | None = None
    rows: tuple[Measurement, ...] = ()


def file_url(base: str, station_id: int, day: date) -> str:
    return (
        f"{base}/records/csv.gz/locationid={station_id}/year={day:%Y}/month={day:%m}"
        f"/location-{station_id}-{day:%Y%m%d}.csv.gz"
    )


def parse(payload: bytes, station_id: int) -> tuple[Measurement, ...]:
    """Decode a day file, refusing anything that breaks the expected contract."""
    try:
        text = gzip.decompress(payload).decode("utf-8")
    except (EOFError, OSError, zlib.error) as e:
        # A cut-off download looks like this, so it is worth fetching again.
        raise TransientError(f"station {station_id}: unreadable gzip: {e}") from e

    reader = csv.DictReader(io.StringIO(text))
    absent = REQUIRED - set(reader.fieldnames or ())
    if absent:
        raise PermanentError(f"station {station_id}: columns missing: {sorted(absent)}")

    rows = []
    for line in reader:
        if line["parameter"] not in POLLUTANTS:
            continue
        if line["units"] not in UNITS:
            raise PermanentError(f"station {station_id}: unknown unit {line['units']!r}")
        if int(line["location_id"]) != station_id:
            raise PermanentError(f"station {station_id}: file is for {line['location_id']}")
        try:
            measured_at = datetime.fromisoformat(line["datetime"])
            value = float(line["value"])
        except ValueError as e:
            raise PermanentError(f"station {station_id}: bad row: {e}") from e
        if measured_at.tzinfo is None:
            raise PermanentError(f"station {station_id}: timestamp without an offset")
        rows.append(
            Measurement(
                int(line["sensors_id"]), measured_at, line["parameter"], line["units"], value
            )
        )
    return tuple(rows)


def fetch_day(
    session: requests.Session, base: str, station_id: int, day: date, etag: str | None = None
) -> DayFile:
    """Fetch one day. A known ETag lets the archive answer 304 when nothing changed."""
    headers = {"If-None-Match": etag} if etag else {}
    response = get(session, file_url(base, station_id, day), headers=headers)
    if response.status_code == 304:
        return DayFile("unchanged", etag)
    if response.status_code == 404:
        return DayFile("missing")
    return DayFile("loaded", response.headers.get("ETag"), parse(response.content, station_id))
