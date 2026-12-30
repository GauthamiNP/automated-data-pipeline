import gzip
from datetime import date

import pytest

from pipeline import openaq
from pipeline.errors import PermanentError, TransientError

DAY = date(2026, 12, 15)


def edit(payload: bytes, old: str, new: str) -> bytes:
    return gzip.compress(gzip.decompress(payload).decode().replace(old, new).encode())


def test_url_matches_the_archive_layout():
    assert openaq.file_url("https://x", 17, date(2026, 2, 3)) == (
        "https://x/records/csv.gz/locationid=17/year=2026/month=02/location-17-20260203.csv.gz"
    )


def test_parse_keeps_only_the_modelled_pollutants(day_file):
    rows = openaq.parse(day_file(17, DAY), 17)
    assert len(rows) == 5 * 95
    assert "co" not in {r.parameter for r in rows}
    assert rows[0].measured_at.isoformat() == "2026-12-15T00:15:00+05:30"


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('"value"', '"reading"'),
        ("µg/m³", "mg/m³"),
        ('"40.0"', '"n/a"'),
        ("+05:30", ""),
        ("\n17,", "\n18,"),
    ],
)
def test_parse_refuses_a_broken_contract(day_file, old, new):
    payload = edit(day_file(17, DAY, value=40.0), old, new)
    with pytest.raises(PermanentError):
        openaq.parse(payload, 17)


def test_truncated_download_is_worth_retrying(day_file):
    with pytest.raises(TransientError):
        openaq.parse(day_file(17, DAY)[:-50], 17)
