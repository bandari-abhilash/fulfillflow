from pathlib import Path

from dagster import (
    AssetExecutionContext,
    DailyPartitionsDefinition,
    Definitions,
    RetryPolicy,
    ScheduleDefinition,
    asset,
)

from fulfillflow.config import Settings
from fulfillflow.generator import generate
from fulfillflow.pipeline import build_gold, health_report, ingest, transform

daily = DailyPartitionsDefinition(start_date="2025-01-01")


@asset(partitions_def=daily, retry_policy=None)
def raw_files(context: AssetExecutionContext) -> dict[str, int]:
    result = generate(Path("data/raw"), seed=42)
    context.add_output_metadata(result)
    return result


@asset(deps=[raw_files], partitions_def=daily, retry_policy=RetryPolicy(max_retries=2, delay=1))
def bronze(context: AssetExecutionContext) -> dict[str, int]:
    result = ingest(Settings())
    context.add_output_metadata(result)
    return result


@asset(deps=[bronze], partitions_def=daily)
def silver(context: AssetExecutionContext) -> dict[str, int]:
    result = transform(Settings())
    context.add_output_metadata(result)
    return result


@asset(deps=[silver], partitions_def=daily, retry_policy=RetryPolicy(max_retries=2, delay=1))
def gold(context: AssetExecutionContext) -> dict:
    result = build_gold(Settings())
    context.add_output_metadata(result)
    return result


@asset(deps=[gold], partitions_def=daily)
def data_health(context: AssetExecutionContext) -> dict:
    result = health_report(Settings())
    context.add_output_metadata(result)
    return result


defs = Definitions(
    assets=[raw_files, bronze, silver, gold, data_health],
    schedules=[
        ScheduleDefinition(name="fulfillflow_daily", cron_schedule="15 2 * * *", target="*")
    ],
)
