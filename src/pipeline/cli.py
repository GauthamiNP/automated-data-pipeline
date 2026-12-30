"""Run the whole pipeline without Airflow, for a quick look or a machine without Docker."""

import argparse
import logging
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from functools import partial

from pipeline import steps, warehouse
from pipeline.config import Settings, cities, stations
from pipeline.errors import TransientError
from pipeline.steps import ARCHIVE_LAG_DAYS, FIRST_RUN_DAYS, LAYERS

log = logging.getLogger("pipeline")


def with_retries(step: Callable[..., object], tries: int = 4, wait: float = 5) -> None:
    for number in range(1, tries + 1):
        try:
            step(attempt=number)
            return
        except TransientError as e:
            if number == tries:
                raise
            log.warning("attempt %d failed, retrying: %s", number, e)
            time.sleep(wait * 2 ** (number - 1))


def run(settings: Settings, start: date, end: date, workers: int = 8, wait: float = 5) -> None:
    run_id = f"cli__{datetime.now(UTC):%Y-%m-%dT%H:%M:%S}"
    log.info("run %s covers %s to %s", run_id, start, end)
    with warehouse.connect(settings.warehouse_dsn) as conn:
        warehouse.prepare(conn)

    jobs = [
        partial(steps.ingest_air_quality, settings, run_id, s, start, end) for s in stations()
    ] + [partial(steps.ingest_weather, settings, run_id, c, start, end) for c in cities()]
    failed = 0
    with ThreadPoolExecutor(workers) as pool:
        for future in [pool.submit(with_retries, job, wait=wait) for job in jobs]:
            try:
                future.result()
            except Exception as e:
                failed += 1
                log.error("source failed, carrying on without it: %s", e)
    log.info("ingested %d of %d sources", len(jobs) - failed, len(jobs))

    steps.check_coverage(settings, run_id, start, end)
    for layer in LAYERS:
        steps.dbt_build(settings, run_id, layer)
    steps.export_dashboard(settings, run_id)
    log.info("wrote %s", settings.export_path)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    latest = datetime.now(UTC).date() - timedelta(days=ARCHIVE_LAG_DAYS)
    parser = argparse.ArgumentParser(prog="pipeline", description=__doc__)
    parser.add_argument("--end", type=date.fromisoformat, default=latest)
    parser.add_argument("--days", type=int, default=FIRST_RUN_DAYS, help="length of the window")
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be at least 1")
    run(Settings(), args.end - timedelta(days=args.days - 1), args.end)


if __name__ == "__main__":
    main()
