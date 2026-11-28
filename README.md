# FulfillFlow

FulfillFlow is a laptop-sized, production-minded lakehouse for e-commerce order fulfillment. It demonstrates reliable data-product judgment: immutable inputs, explicit contracts, quarantine instead of silent loss, idempotent replay, reconciliation, operational metadata, and honest delivery semantics. The local path is deliberately small—Python, Parquet, and DuckDB. Redpanda, MinIO, Dagster, and dbt show how the boundaries extend without being required for tests.

## Five-minute quick start

Requirements: Python 3.12. Docker is optional.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
make demo
make test
make dbt
```

The demo writes inspectable files under `data/lake/{bronze,silver,gold}`, a DuckDB database at `data/fulfillflow.duckdb`, structured JSON logs, `metrics.json`, and `health.json`. Expected deterministic KPIs include 40 orders, non-zero captured revenue, a 10% cancellation rate, on-time and late deliveries, and at least one at-risk SKU. `health.json` is intentionally `DEGRADED`: controlled malformed and missing-field events prove quarantine works.

## Architecture and model

```mermaid
flowchart LR
  A[Deterministic generator] -->|snapshot JSONL| B[Batch ingestion]
  A -->|stable event_id| R[Redpanda optional]
  R --> B
  B --> C[(Bronze Parquet<br/>raw bytes + metadata)]
  C --> D[Validate + dedupe<br/>normalize + watermark]
  D -->|valid| E[(Silver canonical Parquet)]
  D -->|reason code| Q[(Quarantine)]
  E --> F[(DuckDB Gold<br/>star model + Parquet)]
  F --> G[dbt tests / KPIs / health]
  H[Dagster] -. partitions, lineage, run metadata .-> B
  M[MinIO optional] -. S3 deployment path .-> C
```

```mermaid
erDiagram
  DIM_CUSTOMER ||--o{ FACT_ORDER : places
  DIM_PRODUCT ||--o{ FACT_ORDER : contains
  DIM_PRODUCT ||--o{ FACT_INVENTORY_SNAPSHOT : stocked_as
  DIM_CUSTOMER { string customer_id PK; string country; timestamp customer_since }
  DIM_PRODUCT { string sku PK }
  FACT_ORDER { string order_id PK; string customer_id FK; string sku FK; double revenue; timestamp ordered_at; timestamp delivered_at; boolean is_on_time; boolean is_cancelled }
  FACT_INVENTORY_SNAPSHOT { string sku FK; string warehouse_id; int available_quantity; timestamp snapshot_at; boolean is_at_risk }
```

## Exact demo script

```bash
make clean
fulfillflow demo | tee /tmp/fulfillflow-first.log
cp data/lake/gold/metrics.json /tmp/metrics-first.json
fulfillflow demo --force-replay | tee /tmp/fulfillflow-replay.log
diff -u /tmp/metrics-first.json data/lake/gold/metrics.json
duckdb data/fulfillflow.duckdb -c "select * from gold.fact_order limit 5"
cat data/lake/gold/health.json
dbt build --project-dir dbt --profiles-dir dbt
```

The `diff` must be empty. A replay appends another copy to Bronze, accurately modeling at-least-once delivery, while stable event IDs and Silver merge semantics prevent duplicate facts. This is idempotent processing, **not** an exactly-once transport claim. File checkpoints skip unchanged inputs on normal incremental runs; `--force-replay` exercises recovery/backfill behavior.

## Data flow and contracts

The generator emits customers, orders, payments, inventory snapshots, shipment lifecycle events, and cancellations. It deliberately includes a duplicate event ID, an event arriving out of order, an event older than the 48-hour watermark, malformed JSON, an invalid business value, a missing customer field, and schema v2 events. V2 adds optional `source_region` and `currency`; v1 reads with safe defaults (`unknown`, `USD`). Contract failures retain the original payload and receive stable reason codes.

Bronze is logically append-only: raw payloads are never updated, and records carry source file, line, content hash, ingestion timestamp, and run ID. This POC compacts the small Bronze dataset into one Parquet file on append; production object storage would write immutable run/partition files. Silver deduplicates on stable UUIDv5 `event_id`, types timestamps, applies required-field and business validation, flags late events, and enforces order-to-customer integrity. Gold rebuilds deterministic tables (an atomic replace is the local equivalent of merge/upsert) and exports key tables to Parquet.

Quality coverage includes contract and timezone validation; required fields and accepted values; event/order/customer uniqueness; order-to-customer integrity; ingestion lag and late rows; pytest/dbt reconciliation; cancellation, money, promise, and inventory business rules. See [the event contract](docs/data-contract.md).

## Orchestration, lineage, and backfills

Run Dagster with `pip install -e '.[orchestration]' && dagster dev -m fulfillflow.assets`. Assets encode `raw_files → bronze → silver → gold → data_health`, daily partitions, and a proposed 02:15 UTC schedule. Bronze and Gold retry twice for transient I/O; Silver fails fast at the asset level while record-level contract failures go to quarantine, because retrying deterministic bad data creates noise. Production should add partition mappings, concurrency limits, and alerts. Dagster captures materialization lineage, partition keys, run IDs, duration, and row-count metadata. Structured logs remain portable.

```bash
fulfillflow generate --seed 42 --orders 40
fulfillflow run --force-replay
```

In production, launch selected Dagster daily partitions. Partition paths should be `event_date=YYYY-MM-DD/run_id=...`; checkpoints advance only after durable Silver/Gold publication. The local content-hash manifest demonstrates that boundary without pretending to be a distributed transaction.

## Failure and recovery

1. Run `fulfillflow demo`; inspect `data/lake/gold/health.json`. `DEGRADED` and reason counts are intentional.
2. Inspect `data/lake/silver/quarantine.parquet` with DuckDB. Preserve evidence; never edit Bronze.
3. Correct the producer or compatibility mapping and provide a corrected source event.
4. Run `fulfillflow run --force-replay`; Silver re-evaluates inputs and merges by event ID, then Gold replaces derived tables.
5. Run `pytest` and `dbt build`; compare metrics. Only approved correction deltas should appear.

Alert when rejection rate exceeds 1%, freshness exceeds 30 minutes, or a daily partition misses 03:00 UTC. Proposed SLOs: 99.5% daily pipeline success, 95% of events visible in Silver within 15 minutes, Gold complete by 03:00 UTC, and <0.1% unexpected rejection (controlled fixtures excluded).

## Repository map and commands

```text
src/fulfillflow/  generator, contracts, pipeline, publisher, Dagster assets, CLI
tests/            deterministic, contract, quality, reconciliation, replay tests
dbt/              KPI model, schema/source tests, reconciliation test
docs/             decisions and operational notes
.github/workflows lint, pytest, demo, dbt, Compose validation
docker-compose.yml optional Redpanda, MinIO, and Dagster
```

Use `make lint`, `make test`, `make demo`, `make dbt`, `make compose-check`, and `make integration`. Configuration comes from `.env.example`; its credentials are local-only defaults and never suitable for deployment.

For the optional streaming path, start Redpanda, then run `fulfillflow publish` and
`fulfillflow consume --max-messages 200`, followed by `fulfillflow run`. The bounded consumer
lands a durable JSONL micro-batch before synchronously committing offsets. A crash before the
commit may redeliver records, so downstream stable-ID deduplication remains mandatory.

## Decisions, limitations, and scaling

- **Parquet + DuckDB first:** open, inspectable, inexpensive, and reproducible. Move to Iceberg/Delta and distributed compute when concurrency or measured volume requires it.
- **Full Silver/Gold rebuild locally:** simplest correctness story for a tiny POC. Production uses partition-scoped MERGE, optimistic concurrency, and immutable object keys.
- **Redpanda optional:** keyed at-least-once transport without burdening CI. Consumers commit offsets only after durable Bronze writes; stable IDs handle redelivery.
- **MinIO optional:** validates the S3 shape. Production needs encryption, lifecycle rules, versioning, and scoped identities.
- **Quarantine over coercion:** bad input stays auditable. Publication thresholds decide whether a run continues.
- **No dashboard logo:** JSON health and DuckDB queries expose the operational surface. Add Grafana/Superset when real users need it.

This is not HA: it has no distributed locking, schema registry, real CDC, object-store implementation, or broker consumer loop. The compacted Bronze file is unsafe for concurrent writers. Production retry/alert integrations are documented but not configured. Cohorts are represented by customer start month; real retention cohorts need stakeholder definitions.

Generated emails use `.test`; no real PII exists. Production must tokenize identifiers, restrict raw access, encrypt in transit/at rest, rotate secrets via a manager, audit access, define deletion/retention workflows, and separate accounts. At scale, partition by event date, compact small files, register Iceberg tables, autoscale consumers on lag, tier storage, and track cost per million events.

## How to present this to a CTO

Lead with failure modes, not tools. In eight minutes: show the raw duplicate and malformed event; run the demo; open quarantine and health; replay and prove metrics do not move; trace one order to its KPI; state where the local guarantees stop. Close with scaling triggers, SLOs, privacy controls, and why each optional component earns its operational cost.
