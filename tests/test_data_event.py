"""Unit tests for the DataEvent type."""

from typing import Any
from uuid import UUID

import pytest

from data_types import DataEvent


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("sender", "not-a-uuid"),
        ("sid", "not-an-int"),
        ("sid", True),
        ("topic", 123),
        ("unit", 123),
    ],
)
def test_data_event_rejects_invalid_types(field, value):
    """Test that DataEvent rejects values with invalid types."""
    values: dict[str, Any] = {
        "sender": UUID("12345678-1234-5678-1234-567812345678"),
        "sid": 3,
        "topic": "temperature",
        "value": 12.5,
        "unit": "K",
    }
    values[field] = value

    with pytest.raises(TypeError, match=field):
        DataEvent(**values)


def test_data_event_as_text():
    """A data event is printed with its sender, value and unit."""
    sender = UUID("12345678-1234-5678-1234-567812345678")
    event = DataEvent(sender=sender, topic="temperature", value=12.5, sid=0, unit="K")
    assert str(event) == f"Data event from {sender}: 12.5 K"
