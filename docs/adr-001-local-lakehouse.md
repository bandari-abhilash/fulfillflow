# ADR-001: local-first open lakehouse

Status: accepted.

Use Parquet as the durable exchange format and DuckDB as the local transformation/query engine. Keep Redpanda, MinIO, Dagster, and dbt at explicit boundaries rather than making containers mandatory.

This maximizes reproducibility and inspectability. The cost is that the compacted single-file Bronze writer is not concurrent and DuckDB is not a distributed serving layer. When measured volume or concurrency requires it, retain contracts and stable event keys while replacing tables with Iceberg and compute with a distributed engine.
