# Automated Data Pipeline

[![CI](https://github.com/GauthamiNP/automated-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/GauthamiNP/automated-data-pipeline/actions/workflows/ci.yml) [![Publish dashboard](https://github.com/GauthamiNP/automated-data-pipeline/actions/workflows/pages.yml/badge.svg)](https://github.com/GauthamiNP/automated-data-pipeline/actions/workflows/pages.yml)

A daily pipeline that collects air quality and weather data for twelve Indian cities, checks it, models it and publishes a dashboard. It runs on Airflow, dbt and PostgreSQL, and starts with one Docker Compose command.

**[Open the dashboard](https://gauthaminp.github.io/automated-data-pipeline/)**

![The dashboard](docs/dashboard.png)

## How it works

```mermaid
flowchart LR
    A[OpenAQ archive<br>22 stations] --> R[(raw)]
    W[Open-Meteo API<br>12 cities] --> R
    R --> G{Enough<br>data?}
    G -- no --> X[Stop, keep the<br>last dashboard]
    G -- yes --> S[staging] --> I[intermediate] --> M[marts] --> D[Dashboard]
```

| Step | What it does |
| --- | --- |
| `plan_window` | Picks the days to process: 85 on the first run, then the last 7, because the archive publishes three to four days late and some files come later |
| `ingest_air_quality` | One task per station. Loads a gzipped CSV per day, and skips files whose ETag has not changed |
| `ingest_weather` | One task per city. Upserts hourly weather |
| `check_coverage` | Stops the run if less than 75% of the station days arrived |
| `dbt_staging`, `dbt_intermediate`, `dbt_marts` | Build and test one layer at a time. A failed test stops the layers after it |
| `export_dashboard` | Writes the results to one JSON file, swapped in whole |

## Run it

You need Docker with about 4 GB of memory free.

```sh
docker compose up -d --build
```

- Airflow: <http://localhost:8080> (no login, bound to your machine only)
- Dashboard: <http://localhost:8000>
- PostgreSQL: `localhost:5433`, user, password and database `warehouse`

The first run starts by itself and loads 85 days in a few minutes. The dashboard shows sample results until it finishes. To change ports or passwords, copy `.env.example` to `.env` first.

To load other days, trigger the DAG in Airflow and set the backfill dates. Open-Meteo's free API reaches back about 90 days.

## Break it on purpose

The DAG takes a `fault` setting, so you can watch it recover:

| Command | What happens |
| --- | --- |
| `make outage` | The archive returns errors twice for one station. Airflow waits longer each time and the third attempt succeeds |
| `make crash` | The connection drops halfway through a load, after the old rows were deleted. The transaction rolls back, so nothing is lost, and the retry loads the file |
| `make schema-change` | One station's file loses a column. Retrying cannot help, so the task fails at once and the other 21 stations still publish |

What makes this safe:

- **Loads can be repeated.** Each station day is replaced in one transaction together with its log entry, so a retry never duplicates rows or leaves half a file.
- **Retries resume.** Every finished day is committed, so a retry skips straight to the one that failed.
- **Errors are sorted.** Timeouts, 429s and 5xx responses are retried. Bad requests and changed schemas are not.
- **Nothing bad is published.** If the coverage check or a dbt test fails, the previous dashboard stays up.
- **A killed scheduler is survivable.** Tested by killing it mid-load: Airflow notices the silent tasks after about five minutes, reruns them and finishes the run with no duplicate rows.
- **Every attempt is recorded** in `ops.task_attempts`, which feeds the run history on the dashboard.

## What the data checks found

The dbt project has 33 data tests and 2 unit tests. Readings that fail a check are labelled, not deleted, in `intermediate.int_readings_checked`. Building it on real data turned up these problems:

- **A wrong unit.** Until 7 December 2026 the archive labels NO₂ and SO₂ from these stations `ppb`, then `µg/m³`. A real change would nearly double the NO₂ values, but the station medians did not move (ratio 1.01). The old label was wrong, so the values are not converted.
- **Ozone at night.** Sunlight makes ozone, so it should peak after noon. One Chennai station peaked at 6 am for 39 days and would have put the city at "Very poor".
- **Stuck sensors.** Some sensors repeat one value for six hours or more.
- **Spikes.** One station jumped from 28 to 800 µg/m³ and stayed there for hours.
- **Missing days.** The archive has no files for any station from 24 to 26 October 2026, and on seven other days no city has the 16 hours the index needs. The dashboard leaves gaps instead of filling them.

## The tables

| Table | One row per |
| --- | --- |
| `marts.fct_city_day` | City and day: AQI, category, main pollutant, weather |
| `marts.fct_station_day` | Station and day: AQI and main pollutant |
| `marts.agg_city_hour_profile` | City and hour of the day: mean PM2.5 |
| `marts.agg_city_weather_link` | City: correlation of PM2.5 with mixing height, wind and temperature |
| `marts.fct_station_quality` | Station and day: completeness and rejected readings |
| `marts.dim_station` | Station |

The AQI follows the Central Pollution Control Board's method: 24-hour means (8-hour maximum for ozone), at least 16 hours of data, and at least three pollutants including PM2.5 or PM10. A city is the mean of its stations. Carbon monoxide is left out because its unit in the archive cannot be trusted, so figures can differ from the official ones.

## Tests

```sh
docker compose up -d postgres
pip install -e ".[dbt,dev]"
pytest
```

The unit tests cover parsing and error handling. The integration tests run the real pipeline and dbt project against PostgreSQL and a local server that can be told to fail. GitHub Actions runs them on every push, and also builds the image and starts the stack.

## Publish the dashboard

In the repository settings, under Pages, set the source to **GitHub Actions**. The `Publish dashboard` workflow then deploys the `dashboard` folder with the sample results. To refresh the sample from your own run, use `make sample` and commit the file.

## Layout

```
airflow/dags/        the DAG
src/pipeline/        ingestion, loading, faults and export, also runnable as `pipeline`
dbt/                 seeds, models, tests
dashboard/           static page and sample results
docker/              Airflow image and database setup
tests/               unit and integration tests
```

## Next steps

Kafka for live readings, a streaming layer for hourly alerts, and Spark if the station list grows to the whole country.

## Data

Readings come from India's Central and State Pollution Control Boards through the [OpenAQ](https://openaq.org) archive. Weather data is from [Open-Meteo](https://open-meteo.com) (CC BY 4.0, free for non-commercial use). The code is under the MIT licence.
