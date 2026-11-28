import json
import random
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

NS = uuid.UUID("1b76db1a-ea25-4fd4-9b27-d22ea6227084")


def stable_id(kind: str, number: int, suffix: str = "") -> str:
    return str(uuid.uuid5(NS, f"{kind}:{number}:{suffix}"))


def _event(kind: str, number: int, at: datetime, payload: dict[str, Any], version: int = 1):
    event = {
        "event_id": stable_id(kind, number),
        "event_type": kind,
        "entity_id": payload.get("order_id") or payload.get("customer_id") or payload.get("sku"),
        "occurred_at": at.isoformat(),
        "schema_version": version,
        "payload": payload,
    }
    if version == 2:
        event["source_region"] = "eu-west"
    return event


def generate(output: Path, seed: int = 42, orders: int = 40) -> dict[str, int]:
    """Generate reproducible data including duplicate, late, malformed and v2 records."""
    rng = random.Random(seed)
    output.mkdir(parents=True, exist_ok=True)
    base = datetime(2025, 1, 1, 8, tzinfo=UTC)
    events: list[dict[str, Any]] = []
    for i in range(12):
        events.append(
            _event(
                "customer_created",
                i,
                base + timedelta(minutes=i),
                {
                    "customer_id": f"C{i:03}",
                    "email": f"customer{i}@example.test",
                    "country": ["US", "GB", "DE", "IN"][i % 4],
                },
                2 if i >= 9 else 1,
            )
        )
    for i in range(orders):
        created = base + timedelta(hours=i)
        order_id, sku = f"O{i:04}", f"SKU-{i % 8:02}"
        price, quantity = 20 + (i % 7) * 5, 1 + i % 3
        events.append(
            _event(
                "order_created",
                i,
                created,
                {
                    "order_id": order_id,
                    "customer_id": f"C{i % 12:03}",
                    "sku": sku,
                    "quantity": quantity,
                    "unit_price": price,
                    **({"currency": "USD"} if i >= 30 else {}),
                },
                2 if i >= 30 else 1,
            )
        )
        if i % 10 == 0:
            events.append(
                _event(
                    "order_cancelled",
                    i,
                    created + timedelta(hours=2),
                    {"order_id": order_id, "reason": "customer_request"},
                )
            )
            continue
        events.append(
            _event(
                "payment_captured",
                i,
                created + timedelta(minutes=5),
                {
                    "payment_id": f"P{i:04}",
                    "order_id": order_id,
                    "amount": price * quantity,
                    "status": "captured",
                },
            )
        )
        promised = created + timedelta(days=3)
        events.append(
            _event(
                "shipment_dispatched",
                i,
                created + timedelta(hours=8),
                {
                    "shipment_id": f"S{i:04}",
                    "order_id": order_id,
                    "promised_at": promised.isoformat(),
                },
            )
        )
        delivered = promised + timedelta(hours=-12 if i % 5 else 12)
        events.append(
            _event(
                "shipment_delivered",
                i,
                delivered,
                {
                    "shipment_id": f"S{i:04}",
                    "order_id": order_id,
                    "delivered_at": delivered.isoformat(),
                },
            )
        )
    inventory = []
    for i in range(8):
        inventory.append(
            _event(
                "inventory_adjusted",
                i,
                base,
                {
                    "sku": f"SKU-{i:02}",
                    "warehouse_id": "W01",
                    "available_quantity": 3 if i == 0 else 25 + i,
                },
            )
        )
    # Controlled defects: duplicate; late arrival; missing field; malformed JSON.
    events.append(dict(events[15]))
    events.insert(3, events.pop(-5))  # out-of-order transport
    late = _event(
        "inventory_adjusted",
        999,
        base - timedelta(days=5),
        {"sku": "SKU-07", "warehouse_id": "W02", "available_quantity": 10},
    )
    late["arrival_delay_hours"] = 120
    events.append(late)
    bad = _event(
        "order_created",
        999,
        base,
        {"order_id": "O-BAD", "sku": "SKU-00", "quantity": -1, "unit_price": 20},
    )
    events.append(bad)
    events.append(
        _event(
            "order_created",
            998,
            base,
            {
                "order_id": "O-BAD-VALUE",
                "customer_id": "C000",
                "sku": "SKU-00",
                "quantity": -1,
                "unit_price": 20,
            },
        )
    )
    rng.shuffle(events)
    _write(output / "events.jsonl", events, malformed=True)
    _write(output / "inventory_snapshot.jsonl", inventory)
    return {"events": len(events) + 1, "inventory": len(inventory)}


def _write(path: Path, rows: list[dict[str, Any]], malformed: bool = False) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
        if malformed:
            handle.write('{"event_id": "truncated"\n')
