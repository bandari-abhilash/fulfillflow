import json

import duckdb
import pyarrow.parquet as pq

from fulfillflow.config import Settings
from fulfillflow.generator import generate
from fulfillflow.pipeline import build_gold, health_report, ingest, transform


def test_deterministic_generation(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    assert generate(first, 42) == generate(second, 42)
    assert (first / "events.jsonl").read_bytes() == (second / "events.jsonl").read_bytes()


def test_replay_is_idempotent_at_silver_and_gold(tmp_path):
    settings = Settings(data_dir=tmp_path)
    generate(settings.raw_dir)
    ingest(settings)
    transform(settings)
    first = build_gold(settings)
    first_silver = pq.read_table(settings.lake_dir / "silver" / "events.parquet").num_rows
    ingest(settings, force_replay=True)
    transform(settings)
    second = build_gold(settings)
    assert second == first
    assert pq.read_table(settings.lake_dir / "silver" / "events.parquet").num_rows == first_silver
    assert pq.read_table(settings.lake_dir / "bronze" / "events.parquet").num_rows > first_silver


def test_quality_and_reconciliation(tmp_path):
    settings = Settings(data_dir=tmp_path)
    generate(settings.raw_dir)
    ingest(settings)
    result = transform(settings)
    metrics = build_gold(settings)
    report = health_report(settings)
    assert result["quarantined"] >= 2
    assert {"MALFORMED_RECORD", "MISSING_REQUIRED_FIELD", "INVALID_BUSINESS_VALUE"} & set(
        report["reason_counts"]
    )
    assert report["status"] == "DEGRADED"
    con = duckdb.connect(str(tmp_path / "fulfillflow.duckdb"), read_only=True)
    assert con.execute("select count(*) from gold.fact_order").fetchone()[0] == metrics["orders"]
    assert (
        con.execute("select count(*) from gold.fact_order where customer_id is null").fetchone()[0]
        == 0
    )
    con.close()
    assert json.loads((settings.lake_dir / "gold" / "metrics.json").read_text())["revenue"] > 0
