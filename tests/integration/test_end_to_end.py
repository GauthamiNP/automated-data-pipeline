"""The whole pipeline against the stand-in sources, dbt included."""

import json
from datetime import date, timedelta

import pytest

from pipeline import cli, steps
from pipeline.config import cities, stations

START, END = date(2026, 12, 1), date(2026, 12, 4)


@pytest.fixture
def full_archive(sources, day_file):
    for station in stations():
        for i in range((END - START).days + 1):
            day = START + timedelta(days=i)
            sources.files[station.station_id, day] = day_file(
                station.station_id, day, value=40 + 10 * i
            )


def test_pipeline_publishes_the_dashboard_file(settings, full_archive, query):
    cli.run(settings, START, END)
    data = json.loads(settings.export_path.read_text())

    assert (data["first_date"], data["last_date"]) == ("2026-12-01", "2026-12-04")
    assert len(data["city_days"]) == len(cities()) * 4
    assert len(data["hours"]) == len(cities()) * 24
    assert data["runs"][0]["status"] == "success"
    assert not data["failures"]
    assert {c["status"] for c in data["checks"]} == {"pass"}

    # Every pollutant averages 43 µg/m³ on day one. PM2.5 is the strictest there:
    # 50 + 13 / 30 * 50 = 71.7, against 53.75 for NO2 and SO2.
    first = next(d for d in data["city_days"] if d["city"] == "delhi")
    assert first["main"] == "pm25"
    assert first["aqi"] == 72
    assert first["mixing_m"] == 22


def test_failed_check_keeps_the_last_good_dashboard(settings, full_archive, query):
    cli.run(settings, START, END)
    published = settings.export_path.read_text()

    query("update raw.weather_hourly set relative_humidity_pct = 140 returning city_id")
    with pytest.raises(RuntimeError, match="relative_humidity"):
        steps.dbt_build(settings, "bad", "staging")
    assert settings.export_path.read_text() == published
    assert query("select status from ops.task_attempts where run_id = 'bad'") == [("failed",)]


def test_one_dead_station_does_not_stop_the_rest(settings, sources, full_archive):
    for key in [k for k in sources.files if k[0] == 17]:
        sources.files[key] = b"not gzip"
    cli.run(settings, START, END, wait=0)
    data = json.loads(settings.export_path.read_text())
    assert len(data["city_days"]) == len(cities()) * 4
    assert data["runs"][0]["status"] == "partial"
    assert [(f["attempts"], f["recovered"]) for f in data["failures"]] == [(4, False)]
