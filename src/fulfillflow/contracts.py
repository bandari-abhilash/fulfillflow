from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EventEnvelope(BaseModel):
    """Backward-compatible envelope. v2 adds source_region and currency defaults."""

    model_config = ConfigDict(extra="allow")
    event_id: str = Field(min_length=8)
    event_type: Literal[
        "customer_created",
        "order_created",
        "payment_captured",
        "inventory_adjusted",
        "shipment_dispatched",
        "shipment_delivered",
        "order_cancelled",
    ]
    entity_id: str
    occurred_at: datetime
    schema_version: Literal[1, 2]
    payload: dict[str, Any]
    source_region: str = "unknown"

    @field_validator("occurred_at")
    @classmethod
    def timezone_required(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("timezone_required")
        return value.astimezone(UTC)


REQUIRED_FIELDS: dict[str, set[str]] = {
    "customer_created": {"customer_id", "email", "country"},
    "order_created": {"order_id", "customer_id", "sku", "quantity", "unit_price"},
    "payment_captured": {"payment_id", "order_id", "amount", "status"},
    "inventory_adjusted": {"sku", "warehouse_id", "available_quantity"},
    "shipment_dispatched": {"shipment_id", "order_id", "promised_at"},
    "shipment_delivered": {"shipment_id", "order_id", "delivered_at"},
    "order_cancelled": {"order_id", "reason"},
}
