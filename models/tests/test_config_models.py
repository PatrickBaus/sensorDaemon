"""Unit tests for the plain pydantic models of the configuration database."""

import re
import subprocess
import sys
import time
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import UUID

import kraken_config_models
import pytest
from kraken_config_models import (
    COLLECTIONS,
    FunctionCall,
    GenericSensorConfigModel,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    LabnodeSensorModel,
    SensorHostModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
    TinkerforgeSensorModel,
)
from pydantic import ValidationError

GENERIC_SENSOR: dict[str, object] = {
    "label": None,
    "host": "00000000-0000-0000-0000-000000000001",
    "driver": "scpi",
    "interval": 1,
    "on_read": {"function": "read", "timeout": None},
    "on_after_read": [],
    "topic": "sensors/test",
}


def test_importing_the_models_does_not_import_the_database_drivers():
    """The models only need pydantic, so a program without beanie, motor or pymongo can use them."""
    code = (
        "import sys, kraken_config_models; "
        "loaded = {'beanie', 'bson', 'motor', 'pymongo'} & {name.split('.')[0] for name in sys.modules}; "
        "sys.exit(f'Imported {sorted(loaded)}' if loaded else 0)"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_the_package_exports_its_names():
    """Everything in __all__ can be imported from the package."""
    for name in kraken_config_models.__all__:
        assert getattr(kraken_config_models, name) is not None


def test_timestamps_are_set_when_a_document_is_created():
    """date_created and date_modified default to the creation time, not to the time the module was imported."""
    first = TimeStampedDocument()
    time.sleep(0.01)
    second = TimeStampedDocument()

    assert first.date_created < second.date_created
    assert first.date_modified < second.date_modified
    assert abs((datetime.now(UTC) - second.date_created).total_seconds()) < 5


def test_a_new_document_is_created_and_modified_at_the_same_time():
    """Without a modification date, date_modified is the creation date, not a second, slightly later timestamp."""
    for _ in range(100):
        document = TimeStampedDocument()
        assert document.date_modified == document.date_created


def test_the_modification_date_defaults_to_a_given_creation_date():
    """A document without date_modified, e.g. an old one from the database, was last modified when it was created."""
    created = datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert TimeStampedDocument(date_created=created).date_modified == created
    modified = datetime(2025, 1, 1, tzinfo=UTC)
    assert TimeStampedDocument(date_created=created, date_modified=modified).date_modified == modified


def test_every_document_gets_its_own_uuid():
    """The id is a random UUID, not the ObjectId MongoDB uses by default."""
    first, second = TimeStampedDocument(), TimeStampedDocument()
    assert isinstance(first.id, UUID)
    assert first.id != second.id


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


@pytest.mark.parametrize(
    "hostname, stored",
    [
        ("192.0.2.1", "192.0.2.1"),
        (" 192.0.2.1 ", "192.0.2.1"),
        ("\tgpib0\n", "gpib0"),
        ("sensor-host.example", "sensor-host.example"),
        (5, 5),
    ],
)
def test_the_hostname_is_stored_without_surrounding_whitespace(hostname, stored):
    """Surrounding whitespace is stripped, so that the hostname is stored, and found as a duplicate, as it is."""
    host = HostBaseModel(hostname=hostname, port=4223, pad=None, driver="tinkerforge2", reconnect_interval=1)
    assert host.hostname == stored


@pytest.mark.parametrize("hostname", ["", " ", "\t\n"])
def test_a_host_needs_a_hostname(hostname):
    """An empty hostname, also one of whitespace only, cannot be connected."""
    with pytest.raises(ValidationError, match="hostname"):
        HostBaseModel(hostname=hostname, port=4223, pad=None, driver="tinkerforge2", reconnect_interval=1)


def test_a_host_needs_a_driver():
    """A host without a driver cannot be connected."""
    with pytest.raises(ValidationError, match="driver"):
        HostBaseModel(hostname="gpib0", port=1234, pad=1, driver="", reconnect_interval=1)


def test_a_sensor_host_is_a_device_and_a_host():
    """A sensor host has the fields of a host and of a device and validates them like a host."""
    host = SensorHostModel(
        hostname="192.0.2.1", port=4223, pad=None, driver="tinkerforge2", reconnect_interval=1, label="Lab 1"
    )
    assert host.enabled is True
    assert host.node_id == UUID(int=0)
    with pytest.raises(ValidationError, match="Invalid secondary address"):
        SensorHostModel(hostname="gpib0", port=1234, pad=1, sad=1, driver="linux_gpib", reconnect_interval=1, label="")


@pytest.mark.parametrize("model", [TinkerforgeSensorConfigModel, LabnodeSensorConfigModel])
def test_a_channel_needs_a_topic_but_may_have_no_unit(model):
    """An empty topic cannot be published to. The unit is optional, e.g. for a dimensionless PID output."""
    assert model(interval=1, topic="sensors/test", unit="", timeout=None).unit == ""
    assert model(interval=1, topic="sensors/test", timeout=None).unit == ""
    with pytest.raises(ValidationError, match="topic"):
        model(interval=1, topic="", unit="K", timeout=None)


@pytest.mark.parametrize("model", [TinkerforgeSensorModel, LabnodeSensorModel])
def test_the_sensors_are_configured_by_their_sid(model):
    """The configs of the sensors of a device are keyed by the sid as a str, because bson does not allow int keys."""
    device = model.model_validate(
        {"label": None, "uid": 42, "config": {"0": {"interval": 1, "topic": "sensors/test", "timeout": None}}}
    )
    assert device.config["0"].topic == "sensors/test"
    assert device.on_connect == []


def test_a_generic_sensor_needs_a_driver_a_function_and_a_topic():
    """The driver, the function to call and the topic of a generic sensor must not be empty."""
    assert GenericSensorModel.model_validate(GENERIC_SENSOR).unit == ""
    for field, value in (("driver", ""), ("on_read", {"function": "", "timeout": None}), ("topic", "")):
        with pytest.raises(ValidationError, match=field):
            GenericSensorModel.model_validate({**GENERIC_SENSOR, field: value})


def test_a_generic_sensor_without_further_readings_is_still_valid():
    """The configs of the sensors, that return a single reading, have no 'config'. They are valid as they are."""
    sensor = GenericSensorModel.model_validate(GENERIC_SENSOR)
    assert sensor.config == {}
    assert sensor.model_dump()["config"] == {}


def test_each_further_reading_of_a_generic_sensor_has_its_own_topic_and_unit():
    """The further readings are configured by their sid as a str, like the channels of Tinkerforge and LabNode."""
    sensor = GenericSensorModel.model_validate(
        {
            **GENERIC_SENSOR,
            "unit": "nm",
            "config": {"1": {"topic": "sensors/test/power", "unit": "W"}, "3": {"topic": "sensors/test/other"}},
        }
    )
    assert sensor.config == {
        "1": GenericSensorConfigModel(topic="sensors/test/power", unit="W"),
        "3": GenericSensorConfigModel(topic="sensors/test/other", unit="", description=""),
    }


def test_a_further_reading_of_a_generic_sensor_needs_a_topic():
    """An empty topic cannot be published to."""
    with pytest.raises(ValidationError, match="topic"):
        GenericSensorModel.model_validate({**GENERIC_SENSOR, "config": {"1": {"topic": "", "unit": "W"}}})


@pytest.mark.parametrize("sid", ["", "a", "-1", "1.0", "01", " 1", "\uff11"])
def test_the_further_readings_of_a_generic_sensor_are_keyed_by_an_integer_sid(sid):
    """The key is the position of the reading in the reply of the sensor, written as a plain decimal integer."""
    with pytest.raises(ValidationError, match="Invalid sid"):
        GenericSensorModel.model_validate({**GENERIC_SENSOR, "config": {sid: {"topic": "sensors/test/other"}}})


def test_the_first_reading_of_a_generic_sensor_is_configured_at_the_top_level():
    """sid 0 has its topic and unit at the top level, so it cannot be configured a second time in 'config'."""
    with pytest.raises(ValidationError, match="sid 0"):
        GenericSensorModel.model_validate({**GENERIC_SENSOR, "config": {"0": {"topic": "sensors/test/other"}}})


@pytest.mark.parametrize(
    "config, duplicate",
    [
        ({"1": {"topic": "sensors/test"}}, "'sensors/test' (sids 0, 1)"),
        ({"1": {"topic": "sensors/test/a"}, "2": {"topic": "sensors/test/a"}}, "'sensors/test/a' (sids 1, 2)"),
    ],
)
def test_the_readings_of_a_generic_sensor_need_different_topics(config, duplicate):
    """Readings with the same topic would be published as a single channel, so their topics must differ."""
    with pytest.raises(ValidationError, match=re.escape(duplicate)):
        GenericSensorModel.model_validate({**GENERIC_SENSOR, "config": config})


def test_the_collections_of_the_configuration_database():
    """The collection names and unique indexes are those the daemon creates."""
    assert {
        collection.name: (collection.model, collection.unique_fields, collection.unique_filter)
        for collection in COLLECTIONS
    } == {
        "SensorHost": (SensorHostModel, ("hostname", "port"), {"enabled": True}),
        "TinkerforgeSensor": (TinkerforgeSensorModel, ("uid",), None),
        "LabnodeSensor": (LabnodeSensorModel, ("uid",), None),
        "GenericSensor": (GenericSensorModel, ("host",), None),
    }
    for collection in COLLECTIONS:
        assert set(collection.unique_fields) | set(collection.unique_filter or {}) <= set(collection.model.model_fields)
