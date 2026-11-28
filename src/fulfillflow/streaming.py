import json
import os
from pathlib import Path
from time import monotonic


def publish_jsonl(path: Path, topic: str = "fulfillment.events") -> int:
    """Publish generated events to Redpanda; delivery is at-least-once, processing is idempotent."""
    try:
        from confluent_kafka import Producer
    except ImportError as exc:  # pragma: no cover - optional integration
        raise RuntimeError("Install fulfillflow[streaming] to use Redpanda") from exc
    producer = Producer(
        {
            "bootstrap.servers": os.getenv("REDPANDA_BROKERS", "localhost:19092"),
            "enable.idempotence": True,
        }
    )
    count = 0
    for line in path.read_text().splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        producer.produce(topic, key=event["event_id"], value=line)
        count += 1
    producer.flush(10)
    return count


def consume_to_jsonl(
    output: Path,
    topic: str = "fulfillment.events",
    *,
    max_messages: int = 1000,
    idle_seconds: float = 3.0,
) -> int:
    """Land a bounded micro-batch in Bronze's file boundary, then commit broker offsets."""
    try:
        from confluent_kafka import Consumer
    except ImportError as exc:  # pragma: no cover - optional integration
        raise RuntimeError("Install fulfillflow[streaming] to use Redpanda") from exc
    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("REDPANDA_BROKERS", "localhost:19092"),
            "group.id": "fulfillflow-bronze-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    output.parent.mkdir(parents=True, exist_ok=True)
    count, last_message = 0, monotonic()
    with output.open("a", encoding="utf-8") as handle:
        while count < max_messages and monotonic() - last_message < idle_seconds:
            message = consumer.poll(0.25)
            if message is None:
                continue
            if message.error():
                consumer.close()
                raise RuntimeError(str(message.error()))
            handle.write(message.value().decode("utf-8") + "\n")
            handle.flush()
            count += 1
            last_message = monotonic()
        if count:
            consumer.commit(asynchronous=False)
    consumer.close()
    return count
