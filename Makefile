.PHONY: up down reset logs test lint sample outage crash schema-change

up:        ## Build and start everything
	docker compose up -d --build

down:      ## Stop, keeping the data
	docker compose down

reset:     ## Stop and delete all data
	docker compose down -v

logs:
	docker compose logs -f airflow-scheduler

test:      ## Needs: pip install -e ".[dbt,dev]" and the postgres service running
	pytest

lint:
	ruff check .
	ruff format --check .

sample:    ## Save the latest results as the public dashboard's sample
	docker compose cp airflow-scheduler:/exports/latest.json dashboard/data/sample.json

TRIGGER = docker compose exec airflow-scheduler airflow dags trigger air_quality_pipeline --conf

outage:    ## The archive fails twice for one station, then recovers
	$(TRIGGER) '{"fault": "api_outage", "fault_station": 17}'

crash:     ## The connection drops halfway through a load
	$(TRIGGER) '{"fault": "crash_mid_load", "fault_station": 5548}'

schema-change: ## One station's file loses a column, the rest carry on
	$(TRIGGER) '{"fault": "schema_change", "fault_station": 407}'
