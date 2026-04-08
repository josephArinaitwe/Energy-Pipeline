.PHONY: setup destroy kestra-up kestra-down ingest dbt-run dbt-test pipeline

# Configuration - update these with your values
PROJECT_ID := awesome-sylph-483909-f5
BUCKET := energy-data-lake-awesome-sylph-483909-f5
DATASET_RAW := energy_raw
DATASET_PROD := energy_prod

## Infrastructure
setup:
	cd terraform && terraform init && terraform apply -auto-approve

destroy:
	cd terraform && terraform destroy -auto-approve

## Kestra
kestra-up:
	cd kestra && docker compose up -d

kestra-down:
	cd kestra && docker compose down -v

## Standalone pipeline steps
ingest:
	python scripts/ingest.py --bucket $(BUCKET) --project $(PROJECT_ID) --dataset $(DATASET_RAW)

dbt-run:
	cd dbt && dbt deps && dbt run --profiles-dir .

dbt-test:
	cd dbt && dbt test --profiles-dir .

## Run full pipeline (standalone)
pipeline: ingest dbt-run dbt-test
	@echo "Pipeline complete! Tables available in $(DATASET_PROD)"
