"""Daily air quality pipeline: ingest, check, transform, publish."""

from datetime import UTC, date, datetime, timedelta

from airflow.sdk import Param, TriggerRule, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from pipeline import steps, warehouse
from pipeline.config import Settings, cities, stations
from pipeline.errors import PermanentError
from pipeline.faults import FAULTS, Fault

STATIONS = {s.station_id: s for s in stations()}
CITIES = {c.city_id: c for c in cities()}


def run_context() -> dict:
    """The arguments every step takes, read from the running task."""
    context = get_current_context()
    return {
        "settings": Settings(),
        "run_id": context["dag_run"].run_id,
        "attempt": context["ti"].try_number,
    }


@dag(
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "retries": 3,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=20),
    },
    params={
        "start_date": Param(None, type=["null", "string"], format="date", title="Backfill from"),
        "end_date": Param(None, type=["null", "string"], format="date", title="Backfill to"),
        "fault": Param("none", enum=list(FAULTS), title="Fault to inject"),
        "fault_station": Param(17, enum=list(STATIONS), title="Station the fault hits"),
    },
    tags=["air-quality"],
    doc_md=__doc__,
)
def air_quality_pipeline():
    @task
    def plan_window() -> dict[str, str]:
        """Create the raw tables if needed and choose the days to process."""
        settings, context = Settings(), get_current_context()
        with warehouse.connect(settings.warehouse_dsn) as conn:
            warehouse.prepare(conn)
        start, end = steps.default_window(settings, context["dag_run"].run_after.date())
        params = context["params"]
        end = date.fromisoformat(params["end_date"]) if params["end_date"] else end
        start = date.fromisoformat(params["start_date"]) if params["start_date"] else start
        if start > end:
            raise AirflowFailException(f"the window starts {start}, after it ends {end}")
        return {"start": start.isoformat(), "end": end.isoformat()}

    # Four at a time is quick enough and polite to the public sources.
    @task(max_active_tis_per_dagrun=4, map_index_template="{{ station }}")
    def ingest_air_quality(station_id: int, window: dict[str, str]) -> None:
        context, station = get_current_context(), STATIONS[station_id]
        context["station"] = station.station
        params = context["params"]
        try:
            steps.ingest_air_quality(
                **run_context(),
                station=station,
                start=date.fromisoformat(window["start"]),
                end=date.fromisoformat(window["end"]),
                fault=Fault(params["fault"], params["fault_station"]),
            )
        except PermanentError as e:
            raise AirflowFailException(str(e)) from e

    @task(max_active_tis_per_dagrun=4, map_index_template="{{ city }}")
    def ingest_weather(city_id: str, window: dict[str, str]) -> None:
        get_current_context()["city"] = city_id
        try:
            steps.ingest_weather(
                **run_context(),
                city=CITIES[city_id],
                start=date.fromisoformat(window["start"]),
                end=date.fromisoformat(window["end"]),
            )
        except PermanentError as e:
            raise AirflowFailException(str(e)) from e

    # One broken station should not cost the other 21 their update, so this runs
    # whatever happened upstream and decides whether enough arrived. It has no
    # retries because asking again would count the same files.
    @task(trigger_rule=TriggerRule.ALL_DONE, retries=0)
    def check_coverage(window: dict[str, str]) -> None:
        steps.check_coverage(
            **run_context(),
            start=date.fromisoformat(window["start"]),
            end=date.fromisoformat(window["end"]),
        )

    @task(retries=1)
    def dbt_build(layer: str) -> None:
        steps.dbt_build(**run_context(), layer=layer)

    @task
    def export_dashboard() -> None:
        steps.export_dashboard(**run_context())

    window = plan_window()
    ingested = [
        ingest_air_quality.partial(window=window).expand(station_id=list(STATIONS)),
        ingest_weather.partial(window=window).expand(city_id=list(CITIES)),
    ]
    layers = [dbt_build.override(task_id=f"dbt_{name}")(name) for name in steps.LAYERS]
    gate = check_coverage(window)

    ingested >> gate >> layers[0] >> layers[1] >> layers[2] >> export_dashboard()


air_quality_pipeline()
