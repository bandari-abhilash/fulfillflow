import hashlib
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from pydantic import ValidationError

from fulfillflow.config import Settings
from fulfillflow.contracts import REQUIRED_FIELDS, EventEnvelope

log = structlog.get_logger()


def _read_parquet(path: Path) -> list[dict[str, Any]]:
    return pq.read_table(path).to_pylist() if path.exists() else []


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, compression="zstd")


BRONZE_SCHEMA = pa.schema(
    [
        ("raw_payload", pa.string()),
        ("source_file", pa.string()),
        ("source_line", pa.int64()),
        ("source_hash", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("run_id", pa.string()),
    ]
)

SILVER_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("event_type", pa.string()),
        ("entity_id", pa.string()),
        ("occurred_at", pa.timestamp("us", tz="UTC")),
        ("schema_version", pa.int16()),
        ("source_region", pa.string()),
        ("payload_json", pa.string()),
        ("is_late", pa.bool_()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)

QUARANTINE_SCHEMA = pa.schema(
    [
        ("raw_payload", pa.string()),
        ("reason_code", pa.string()),
        ("reason_detail", pa.string()),
        ("source_file", pa.string()),
        ("source_line", pa.int64()),
        ("quarantined_at", pa.timestamp("us", tz="UTC")),
    ]
)


def ingest(settings: Settings, *, force_replay: bool = False) -> dict[str, int]:
    """Append raw bytes with metadata. A manifest skips consumed files unless replay is forced."""
    started = time.monotonic()
    bronze_path = settings.lake_dir / "bronze" / "events.parquet"
    manifest_path = settings.lake_dir / "checkpoints" / "files.json"
    existing = _read_parquet(bronze_path)
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    new_rows: list[dict[str, Any]] = []
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    for path in sorted(settings.raw_dir.glob("*.jsonl")):
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        key = str(path.resolve())
        if not force_replay and manifest.get(key) == digest:
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            new_rows.append(
                {
                    "raw_payload": line,
                    "source_file": path.name,
                    "source_line": number,
                    "source_hash": digest,
                    "ingested_at": datetime.now(UTC),
                    "run_id": run_id,
                }
            )
        manifest[key] = digest
    _write_parquet(bronze_path, existing + new_rows, BRONZE_SCHEMA)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    log.info(
        "stage_complete",
        stage="bronze",
        input_rows=len(new_rows),
        output_rows=len(existing) + len(new_rows),
        duration_ms=round((time.monotonic() - started) * 1000),
    )
    return {"ingested": len(new_rows), "bronze_total": len(existing) + len(new_rows)}


def transform(settings: Settings, *, watermark_hours: int = 48) -> dict[str, int]:
    started = time.monotonic()
    bronze = _read_parquet(settings.lake_dir / "bronze" / "events.parquet")
    canonical: dict[str, dict[str, Any]] = {}
    rejected: list[dict[str, Any]] = []
    now = datetime.now(UTC)
    for row in bronze:
        reason, detail = None, None
        try:
            raw = json.loads(row["raw_payload"])
            event = EventEnvelope.model_validate(raw)
            missing = REQUIRED_FIELDS[event.event_type] - event.payload.keys()
            if missing:
                reason, detail = "MISSING_REQUIRED_FIELD", ",".join(sorted(missing))
            elif event.event_type == "order_created" and (
                event.payload["quantity"] <= 0 or event.payload["unit_price"] < 0
            ):
                reason, detail = (
                    "INVALID_BUSINESS_VALUE",
                    "quantity must be positive and price non-negative",
                )
            elif event.event_type == "payment_captured" and event.payload["status"] not in {
                "captured",
                "refunded",
            }:
                reason, detail = "INVALID_ACCEPTED_VALUE", "unsupported payment status"
            if not reason:
                payload = dict(event.payload)
                if event.event_type in {"order_created", "payment_captured"}:
                    payload.setdefault("currency", "USD")
                canonical.setdefault(
                    event.event_id,
                    {
                        "event_id": event.event_id,
                        "event_type": event.event_type,
                        "entity_id": event.entity_id,
                        "occurred_at": event.occurred_at,
                        "schema_version": event.schema_version,
                        "source_region": event.source_region,
                        "payload_json": json.dumps(payload, sort_keys=True),
                        "is_late": raw.get("arrival_delay_hours", 0) > watermark_hours,
                        "ingested_at": row["ingested_at"],
                    },
                )
        except (json.JSONDecodeError, ValidationError, KeyError, TypeError) as exc:
            reason, detail = "MALFORMED_RECORD", str(exc)[:500]
        if reason:
            rejected.append(
                {
                    "raw_payload": row["raw_payload"],
                    "reason_code": reason,
                    "reason_detail": detail,
                    "source_file": row["source_file"],
                    "source_line": row["source_line"],
                    "quarantined_at": now,
                }
            )
    # Referential integrity is explicit: orders pointing to unknown customers are quarantined.
    customers = {
        json.loads(r["payload_json"])["customer_id"]
        for r in canonical.values()
        if r["event_type"] == "customer_created"
    }
    for event_id, record in list(canonical.items()):
        payload = json.loads(record["payload_json"])
        if record["event_type"] == "order_created" and payload["customer_id"] not in customers:
            del canonical[event_id]
            rejected.append(
                {
                    "raw_payload": record["payload_json"],
                    "reason_code": "UNKNOWN_CUSTOMER",
                    "reason_detail": payload["customer_id"],
                    "source_file": "bronze",
                    "source_line": 0,
                    "quarantined_at": now,
                }
            )
    silver = list(canonical.values())
    _write_parquet(settings.lake_dir / "silver" / "events.parquet", silver, SILVER_SCHEMA)
    _write_parquet(settings.lake_dir / "silver" / "quarantine.parquet", rejected, QUARANTINE_SCHEMA)
    duplicates = len(bronze) - len({r["raw_payload"] for r in bronze})
    log.info(
        "stage_complete",
        stage="silver",
        input_rows=len(bronze),
        output_rows=len(silver),
        rejected_rows=len(rejected),
        duplicates=max(0, duplicates),
        late_rows=sum(r["is_late"] for r in silver),
        duration_ms=round((time.monotonic() - started) * 1000),
    )
    return {
        "silver": len(silver),
        "quarantined": len(rejected),
        "late": sum(r["is_late"] for r in silver),
    }


def build_gold(settings: Settings) -> dict[str, Any]:
    started = time.monotonic()
    gold_dir = settings.lake_dir / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    silver_path = (settings.lake_dir / "silver" / "events.parquet").resolve()
    db_path = settings.data_dir / "fulfillflow.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute(
        f"CREATE OR REPLACE VIEW silver_events AS SELECT * FROM read_parquet('{silver_path}')"
    )
    con.execute("""
        CREATE OR REPLACE TABLE gold.dim_customer AS
        SELECT entity_id AS customer_id,
               json_extract_string(payload_json, '$.email') AS email,
               json_extract_string(payload_json, '$.country') AS country,
               occurred_at AS customer_since
        FROM silver_events WHERE event_type = 'customer_created'
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.dim_product AS
        SELECT DISTINCT json_extract_string(payload_json, '$.sku') AS sku
        FROM silver_events WHERE event_type IN ('order_created', 'inventory_adjusted')
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.fact_order AS
        WITH orders AS (
          SELECT entity_id order_id, occurred_at ordered_at,
            json_extract_string(payload_json,'$.customer_id') customer_id,
            json_extract_string(payload_json,'$.sku') sku,
            CAST(json_extract(payload_json,'$.quantity') AS INTEGER) quantity,
            CAST(json_extract(payload_json,'$.unit_price') AS DOUBLE) unit_price
          FROM silver_events WHERE event_type='order_created'
        ), payments AS (
          SELECT entity_id order_id, CAST(json_extract(payload_json,'$.amount') AS DOUBLE) revenue
          FROM silver_events WHERE event_type='payment_captured'
        ), delivered AS (
          SELECT entity_id order_id, occurred_at delivered_at
          FROM silver_events WHERE event_type='shipment_delivered'
        ), dispatched AS (
          SELECT entity_id order_id,
            CAST(json_extract_string(payload_json,'$.promised_at') AS TIMESTAMPTZ) promised_at
          FROM silver_events WHERE event_type='shipment_dispatched'
        ), cancelled AS (
          SELECT DISTINCT entity_id order_id FROM silver_events WHERE event_type='order_cancelled'
        )
        SELECT o.*, coalesce(p.revenue,0) revenue, d.delivered_at, s.promised_at,
          c.order_id IS NOT NULL is_cancelled,
          CASE WHEN d.delivered_at IS NULL THEN NULL
            ELSE d.delivered_at <= s.promised_at END is_on_time,
          date_diff('hour', o.ordered_at, d.delivered_at) cycle_time_hours
        FROM orders o LEFT JOIN payments p USING(order_id) LEFT JOIN delivered d USING(order_id)
        LEFT JOIN dispatched s USING(order_id) LEFT JOIN cancelled c USING(order_id)
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.fact_inventory_snapshot AS
        SELECT json_extract_string(payload_json,'$.sku') sku,
          json_extract_string(payload_json,'$.warehouse_id') warehouse_id,
          CAST(json_extract(payload_json,'$.available_quantity') AS INTEGER) available_quantity,
          occurred_at snapshot_at,
          CAST(json_extract(payload_json,'$.available_quantity') AS INTEGER) < 5 is_at_risk
        FROM silver_events WHERE event_type='inventory_adjusted'
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.customer_cohort AS
        SELECT date_trunc('month', c.customer_since) cohort_month,
          count(DISTINCT c.customer_id) customers,
          count(f.order_id) orders,
          coalesce(sum(f.revenue), 0) revenue
        FROM gold.dim_customer c
        LEFT JOIN gold.fact_order f USING (customer_id)
        GROUP BY 1
        ORDER BY 1
    """)
    metrics = con.execute("""
      SELECT round(sum(revenue),2) revenue,
        round(avg(cycle_time_hours),2) avg_cycle_time_hours,
        round(avg(CASE WHEN is_on_time THEN 1.0 ELSE 0.0 END),4) on_time_delivery_rate,
        round(avg(CASE WHEN is_cancelled THEN 1.0 ELSE 0.0 END),4) cancellation_rate,
        count(*) orders
      FROM gold.fact_order
    """).fetchone()
    names = [
        "revenue",
        "avg_cycle_time_hours",
        "on_time_delivery_rate",
        "cancellation_rate",
        "orders",
    ]
    result = dict(zip(names, metrics, strict=True))
    result["inventory_risk_skus"] = con.execute(
        "SELECT count(*) FROM gold.fact_inventory_snapshot WHERE is_at_risk"
    ).fetchone()[0]
    result["customer_cohorts"] = con.execute(
        "SELECT count(*) FROM gold.customer_cohort"
    ).fetchone()[0]
    order_export = (gold_dir / "fact_order.parquet").resolve()
    customer_export = (gold_dir / "dim_customer.parquet").resolve()
    con.execute(f"COPY gold.fact_order TO '{order_export}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY gold.dim_customer TO '{customer_export}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.close()
    (gold_dir / "metrics.json").write_text(
        json.dumps(result, indent=2, sort_keys=True, default=str) + "\n"
    )
    log.info(
        "stage_complete",
        stage="gold",
        output_rows=result["orders"],
        duration_ms=round((time.monotonic() - started) * 1000),
        **result,
    )
    return result


def health_report(settings: Settings) -> dict[str, Any]:
    bronze = len(_read_parquet(settings.lake_dir / "bronze" / "events.parquet"))
    silver = _read_parquet(settings.lake_dir / "silver" / "events.parquet")
    quarantine = _read_parquet(settings.lake_dir / "silver" / "quarantine.parquet")
    newest_event = max((row["occurred_at"] for row in silver), default=None)
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "DEGRADED" if quarantine else "HEALTHY",
        "bronze_rows": bronze,
        "silver_rows": len(silver),
        "rejected_rows": len(quarantine),
        "late_rows": sum(row["is_late"] for row in silver),
        "max_event_occurred_at": newest_event.isoformat() if newest_event else None,
        "freshness_seconds": (
            round((datetime.now(UTC) - newest_event).total_seconds()) if newest_event else None
        ),
        "rejection_rate": round(len(quarantine) / bronze, 4) if bronze else 0,
        "reason_counts": {},
    }
    for row in quarantine:
        code = row["reason_code"]
        report["reason_counts"][code] = report["reason_counts"].get(code, 0) + 1
    path = settings.lake_dir / "gold" / "health.json"
    path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report
