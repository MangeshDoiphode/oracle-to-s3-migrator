.PHONY: up down generate migrate status validate inspect preflight airflow test
up:
	docker compose up -d
down:
	docker compose down
generate:  ## make generate ROWS=1000000
	python -m generator.generate --rows $(or $(ROWS),1000000) --batch 200000 --recreate
migrate:   ## copy + validate: make migrate CONFIG=configs/orders_wide.yaml
	python -m migrator.run --config $(or $(CONFIG),configs/orders_wide.yaml)
status:    ## progress of the last run
	python -m migrator.run --config $(or $(CONFIG),configs/orders_wide.yaml) --status
validate:  ## validation only
	python -m migrator.validate --config $(or $(CONFIG),configs/orders_wide.yaml)
inspect:   ## Iceberg snapshots
	python -m migrator.inspect_table --config $(or $(CONFIG),configs/orders_wide.yaml)
preflight: ## check Oracle and S3
	python -m migrator.preflight --config $(or $(CONFIG),configs/orders_wide.yaml)
airflow:   ## start Airflow locally (UI on :8080)
	. scripts/airflow_env.sh && airflow standalone
test:
	python -m pytest -q
