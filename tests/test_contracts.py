from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from fulfillflow.contracts import EventEnvelope


def test_v1_defaults_are_backward_compatible():
    event = EventEnvelope(
        event_id="12345678",
        event_type="order_cancelled",
        entity_id="O1",
        occurred_at=datetime.now(UTC),
        schema_version=1,
        payload={"order_id": "O1", "reason": "test"},
    )
    assert event.source_region == "unknown"


def test_naive_timestamp_rejected():
    with pytest.raises(ValidationError):
        EventEnvelope(
            event_id="12345678",
            event_type="order_cancelled",
            entity_id="O1",
            occurred_at=datetime.now(),
            schema_version=1,
            payload={},
        )
