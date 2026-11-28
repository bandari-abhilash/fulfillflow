.PHONY: install generate demo test lint format dbt compose-check integration clean

install:
	python3.12 -m pip install -e '.[dev]'

generate:
	fulfillflow generate

demo:
	fulfillflow demo

test:
	pytest

lint:
	ruff check . && ruff format --check .

format:
	ruff check --fix . && ruff format .

dbt:
	dbt build --project-dir dbt --profiles-dir dbt

compose-check:
	docker compose config --quiet

integration:
	docker compose up -d --wait redpanda minio && pytest -o addopts='' -m integration

clean:
	rm -rf data target .pytest_cache .ruff_cache

