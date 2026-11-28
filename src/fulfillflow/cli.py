import json
from pathlib import Path

import typer

from fulfillflow.config import Settings
from fulfillflow.generator import generate as generate_data
from fulfillflow.logging import configure
from fulfillflow.pipeline import build_gold, health_report, ingest, transform
from fulfillflow.streaming import consume_to_jsonl, publish_jsonl

app = typer.Typer(help="FulfillFlow local lakehouse")


def _settings(data_dir: Path) -> Settings:
    settings = Settings(data_dir=data_dir)
    configure(settings.log_level)
    return settings


@app.command()
def generate(data_dir: Path = Path("data"), seed: int = 42, orders: int = 40) -> None:
    typer.echo(json.dumps(generate_data(data_dir / "raw", seed, orders), sort_keys=True))


@app.command()
def run(data_dir: Path = Path("data"), force_replay: bool = False) -> None:
    settings = _settings(data_dir)
    ingest(settings, force_replay=force_replay)
    transform(settings)
    typer.echo(
        json.dumps(
            {"metrics": build_gold(settings), "health": health_report(settings)},
            sort_keys=True,
            default=str,
        )
    )


@app.command()
def demo(data_dir: Path = Path("data"), seed: int = 42, force_replay: bool = False) -> None:
    settings = _settings(data_dir)
    generated = generate_data(settings.raw_dir, seed)
    ingested = ingest(settings, force_replay=force_replay)
    silver = transform(settings)
    metrics = build_gold(settings)
    health = health_report(settings)
    typer.echo(
        json.dumps(
            {
                "generated": generated,
                "ingestion": ingested,
                "silver": silver,
                "metrics": metrics,
                "health": health,
            },
            sort_keys=True,
            default=str,
        )
    )


@app.command()
def publish(data_dir: Path = Path("data"), topic: str = "fulfillment.events") -> None:
    """Publish the deterministic event file to Redpanda."""
    typer.echo(f"published={publish_jsonl(data_dir / 'raw' / 'events.jsonl', topic)}")


@app.command()
def consume(
    data_dir: Path = Path("data"),
    topic: str = "fulfillment.events",
    max_messages: int = 1000,
) -> None:
    """Land a bounded Redpanda micro-batch for the normal Bronze ingestion path."""
    output = data_dir / "raw" / "stream_events.jsonl"
    typer.echo(f"consumed={consume_to_jsonl(output, topic, max_messages=max_messages)}")


if __name__ == "__main__":
    app()
