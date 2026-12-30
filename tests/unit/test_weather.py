import pytest

from pipeline import weather
from pipeline.errors import PermanentError


def body(**changes):
    hourly = {"time": ["2026-12-01T00:00", "2026-12-01T01:00"]}
    hourly |= {name: [1.0, 2.0] for name in weather.VARIABLES}
    return {"hourly": hourly | changes}


def test_rows_are_utc_and_in_column_order():
    rows = weather.parse(body(precipitation=[0.5, None]))
    assert rows[0][0].isoformat() == "2026-12-01T00:00:00+00:00"
    assert rows[0][3] == 0.5
    assert rows[1][3] is None


def test_hours_with_no_values_are_dropped():
    empty = {name: [1.0, None] for name in weather.VARIABLES}
    assert len(weather.parse(body(**empty))) == 1


@pytest.mark.parametrize("broken", [{}, {"hourly": {"time": []}}, body(precipitation=[1.0])])
def test_unexpected_shapes_are_refused(broken):
    with pytest.raises(PermanentError):
        weather.parse(broken)
