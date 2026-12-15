"""Unit tests for the database models."""

import time
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from database.models import (
    FunctionCall,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
)


def test_timestamps_are_set_when_a_document_is_created():
    """date_created and date_modified default to the creation time, not to the time the module was imported."""
    first = TimeStampedDocument.model_construct()
    time.sleep(0.01)
    second = TimeStampedDocument.model_construct()

    assert first.date_created < second.date_created
    assert first.date_modified < second.date_modified
    assert abs((datetime.now(UTC) - second.date_created).total_seconds()) < 5


@pytest.mark.parametrize("create", [TimeStampedDocument.model_construct, TimeStampedDocument])
def test_a_new_document_is_created_and_modified_at_the_same_time(create):
    """Without a modification date, date_modified is the creation date, not a second, slightly later timestamp."""
    for _ in range(100):
        document = create()
        assert document.date_modified == document.date_created


def test_the_modification_date_defaults_to_a_given_creation_date():
    """A document without date_modified, e.g. an old one from the database, was last modified when it was created."""
    created = datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert TimeStampedDocument(date_created=created).date_modified == created
    modified = datetime(2025, 1, 1, tzinfo=UTC)
    assert TimeStampedDocument(date_created=created, date_modified=modified).date_modified == modified


def test_tinkerforge_interval_is_given_in_s():
    """The interval of a Tinkerforge sensor is a duration in s, so fractions of a second are allowed."""
    config = TinkerforgeSensorConfigModel(interval=0.25, topic="sensors/test", unit="K")
    assert config.interval == 0.25
    # The devices store the period as uint32 in ms
    with pytest.raises(ValidationError):
        TinkerforgeSensorConfigModel(interval=4294967.296, topic="sensors/test", unit="K")


def test_function_call_is_executed_on_the_sensor():
    """A stored function call calls the named function of the sensor with its arguments."""
    sensor = Mock()
    FunctionCall(function="set_moving_average", args=[1, 2], kwargs={"enabled": True}, timeout=1).execute(sensor)
    sensor.set_moving_average.assert_called_once_with(1, 2, enabled=True)


@pytest.mark.parametrize("sad", [None, 0, 0x60, 0x7E])
def test_valid_secondary_gpib_addresses(sad):
    """The secondary address is either disabled (None or 0) or in the range 0x60 to 0x7E."""
    host = HostBaseModel(hostname="gpib0", port=1234, pad=1, sad=sad, driver="linux_gpib", reconnect_interval=1)
    assert host.sad == sad


@pytest.mark.parametrize("sad", [1, 0x5F, 0x7F])
def test_invalid_secondary_gpib_addresses(sad):
    """Secondary addresses outside of the range 0x60 to 0x7E are rejected."""
    with pytest.raises(ValidationError, match="Invalid secondary address"):
        HostBaseModel(hostname="gpib0", port=1234, pad=1, sad=sad, driver="linux_gpib", reconnect_interval=1)


def test_the_enumeration_interval_of_a_host_is_optional():
    """A host config without an enumeration interval, e.g. one created before it existed, is valid."""
    host = HostBaseModel(hostname="192.0.2.1", port=4223, pad=None, driver="tinkerforge2", reconnect_interval=1)
    assert host.enumeration_interval is None
    host = HostBaseModel(
        hostname="192.0.2.1", port=4223, pad=None, driver="tinkerforge2", reconnect_interval=1, enumeration_interval=2.5
    )
    assert host.model_dump()["enumeration_interval"] == 2.5


@pytest.mark.parametrize("interval", [0, -1])
def test_the_enumeration_interval_of_a_host_must_be_positive(interval):
    """The devices cannot be enumerated without a pause."""
    with pytest.raises(ValidationError, match="enumeration_interval"):
        HostBaseModel(
            hostname="192.0.2.1",
            port=4223,
            pad=None,
            driver="tinkerforge2",
            reconnect_interval=1,
            enumeration_interval=interval,
        )


@pytest.mark.parametrize("model", [TinkerforgeSensorConfigModel, LabnodeSensorConfigModel])
def test_a_channel_needs_a_topic_but_may_have_no_unit(model):
    """An empty topic cannot be published to. The unit is optional, e.g. for a dimensionless PID output."""
    assert model(interval=1, topic="sensors/test", unit="", timeout=None).unit == ""
    assert model(interval=1, topic="sensors/test", timeout=None).unit == ""
    with pytest.raises(ValidationError, match="topic"):
        model(interval=1, topic="", unit="K", timeout=None)


def test_a_generic_sensor_needs_a_driver_a_function_and_a_topic():
    """The driver, the function to call and the topic of a generic sensor must not be empty."""
    fields = {
        "label": None,
        "host": "00000000-0000-0000-0000-000000000001",
        "driver": "scpi",
        "interval": 1,
        "on_read": {"function": "read", "timeout": None},
        "on_after_read": [],
        "topic": "sensors/test",
    }
    assert GenericSensorModel.model_validate(fields).unit == ""
    for field, value in (("driver", ""), ("on_read", {"function": "", "timeout": None}), ("topic", "")):
        with pytest.raises(ValidationError, match=field):
            GenericSensorModel.model_validate({**fields, field: value})


def test_a_host_needs_a_driver():
    """A host without a driver cannot be connected."""
    with pytest.raises(ValidationError, match="driver"):
        HostBaseModel(hostname="gpib0", port=1234, pad=1, driver="", reconnect_interval=1)
