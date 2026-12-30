import gzip
from datetime import date

import pytest

HEADER = '"location_id","sensors_id","location","datetime","lat","lon","parameter","units","value"'


def make_day_file(station_id: int, day: date, *, readings: int = 95, value: float = 40) -> bytes:
    """An archive file: every pollutant, every 15 minutes, never the same value twice running."""
    lines = [HEADER]
    for sensor, pollutant in enumerate(("pm25", "pm10", "no2", "so2", "o3", "co"), start=1):
        for i in range(1, readings + 1):
            time = f"{day}T{i // 4:02d}:{i % 4 * 15:02d}:00+05:30"
            lines.append(
                f'{station_id},{sensor},"Test","{time}","1","2","{pollutant}","µg/m³",'
                f'"{value + i % 7}"'
            )
    return gzip.compress("\n".join(lines).encode())


@pytest.fixture
def day_file():
    return make_day_file
