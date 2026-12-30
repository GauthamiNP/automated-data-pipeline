"""What happens when a source or the load fails, and what is left after a retry."""

from datetime import date

import pytest

from pipeline import cli, steps
from pipeline.config import Station
from pipeline.errors import PermanentError, QualityGateError, TransientError
from pipeline.faults import Fault

STATION = Station(17, "R K Puram", "delhi")
DAY = date(2026, 12, 15)
NEXT = date(2026, 12, 16)
ROWS = 5 * 95
COUNT = "select count(*) from raw.air_quality"


def ingest(settings, run_id="run", start=DAY, end=DAY, **kwargs):
    return steps.ingest_air_quality(settings, run_id, STATION, start, end, **kwargs)


def test_outage_is_retried_until_the_source_returns(settings, sources, query, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    sources.outages = [503, 429]
    cli.with_retries(lambda attempt: ingest(settings, attempt=attempt), wait=0)
    assert query(COUNT) == [(ROWS,)]
    assert query("select attempt, status from ops.task_attempts order by attempt_id") == [
        (1, "failed"),
        (2, "failed"),
        (3, "success"),
    ]


def test_retries_stop_at_the_limit(settings, sources):
    sources.outages = [503] * 10
    with pytest.raises(TransientError):
        cli.with_retries(lambda attempt: ingest(settings, attempt=attempt), tries=3, wait=0)
    assert sources.answers[503] == 3


def test_running_twice_changes_nothing(settings, sources, query, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    assert ingest(settings) == ROWS
    assert ingest(settings) == 0
    assert query(COUNT) == [(ROWS,)]
    assert sources.answers == {200: 1, 304: 1}


def test_corrected_file_replaces_the_old_rows(settings, sources, query, day_file):
    sources.files[17, DAY] = day_file(17, DAY, readings=20, value=10)
    ingest(settings)
    sources.files[17, DAY] = day_file(17, DAY, value=50)
    ingest(settings)
    assert query("select count(*), min(value) from raw.air_quality") == [(ROWS, 50.0)]


def test_crash_mid_load_keeps_the_previous_data(settings, sources, query, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    ingest(settings)
    before = query(
        "select measured_at, parameter, value, loaded_at from raw.air_quality order by 2, 1"
    )

    fault = Fault("crash_mid_load", 17)
    with pytest.raises(TransientError):
        ingest(settings, attempt=1, fault=fault)
    after = query(
        "select measured_at, parameter, value, loaded_at from raw.air_quality order by 2, 1"
    )
    assert after == before

    ingest(settings, attempt=2, fault=fault)
    assert query(COUNT) == [(ROWS,)]


def test_retry_resumes_after_the_last_finished_day(settings, sources, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    sources.files[17, NEXT] = day_file(17, NEXT)[:-50]
    with pytest.raises(TransientError):
        ingest(settings, end=NEXT)
    sources.files[17, NEXT] = day_file(17, NEXT)
    assert ingest(settings, end=NEXT, attempt=2) == ROWS
    assert sources.answers[304] == 1


def test_late_file_is_picked_up_by_a_later_run(settings, sources, query, day_file):
    ingest(settings)
    assert query("select status from ops.file_log") == [("missing",)]
    sources.files[17, DAY] = day_file(17, DAY)
    ingest(settings)
    assert query("select status, row_count from ops.file_log") == [("loaded", ROWS)]


def test_file_that_vanishes_does_not_erase_what_we_hold(settings, sources, query, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    ingest(settings)
    sources.files.clear()
    ingest(settings)
    assert query("select status, row_count from ops.file_log") == [("loaded", ROWS)]
    assert query(COUNT) == [(ROWS,)]


def test_schema_change_is_permanent_and_logged(settings, query):
    with pytest.raises(PermanentError):
        ingest(settings, fault=Fault("schema_change", 17))
    [(status, error)] = query("select status, error from ops.task_attempts")
    assert status == "failed"
    assert "columns missing" in error


def test_gate_stops_a_run_with_too_little_data(settings, sources, day_file):
    sources.files[17, DAY] = day_file(17, DAY)
    ingest(settings)
    with pytest.raises(QualityGateError):
        steps.check_coverage(settings, "run", DAY, DAY)
