"""Unit tests for the plain pydantic models of the configuration database."""

import subprocess
import sys
import time
from datetime import UTC, datetime
from typing import Any
from unittest.mock import Mock
from uuid import UUID

import kraken_config_models
import pytest
from kraken_config_models import (
    COLLECTIONS,
    LABNODE_SENSOR,
    SENSOR,
    SENSOR_HOST,
    TINKERFORGE_SENSOR,
    FunctionCall,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    LabnodeSensorModel,
    SensorHostModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
    TinkerforgeSensorModel,
    UniqueIndex,
)
from pydantic import BaseModel, ValidationError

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


@pytest.mark.parametrize("key", ["", "1st", "not valid", "nul\x00", "a-b"])
def test_the_keyword_arguments_of_a_function_call_are_python_names(key):
    """The keys of the keyword arguments are passed as names of arguments, so they must be Python identifiers."""
    with pytest.raises(ValidationError, match="Invalid name of a keyword argument"):
        FunctionCall(function="set_moving_average", kwargs={key: True}, timeout=1)


def test_a_function_call_may_have_no_keyword_arguments():
    """The keyword arguments are optional."""
    assert FunctionCall(function="reset", kwargs=None, timeout=1).kwargs is None
    assert not FunctionCall(function="reset", timeout=1).kwargs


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


@pytest.mark.parametrize("model", [TinkerforgeSensorModel, LabnodeSensorModel])
@pytest.mark.parametrize("uid", [0, 2**32 - 1])
def test_the_uid_of_a_device_is_a_uint32(model, uid):
    """The uid of a Tinkerforge device and the serial number of a LabNode are a uint32."""
    assert model.model_validate({"label": None, "uid": uid, "config": {}}).uid == uid


@pytest.mark.parametrize("model", [TinkerforgeSensorModel, LabnodeSensorModel])
@pytest.mark.parametrize("uid", [-1, 2**32, 2**64])
def test_a_uid_outside_of_a_uint32_is_rejected(model, uid):
    """A uid that no device can have is rejected, e.g. one that the database cannot store as an integer."""
    with pytest.raises(ValidationError):
        model.model_validate({"label": None, "uid": uid, "config": {}})


def test_a_generic_sensor_needs_a_driver_a_function_and_a_topic():
    """The driver, the function to call and the topic of a generic sensor must not be empty."""
    assert GenericSensorModel.model_validate(GENERIC_SENSOR).unit == ""
    for field, value in (("driver", ""), ("on_read", {"function": "", "timeout": None}), ("topic", "")):
        with pytest.raises(ValidationError, match=field):
            GenericSensorModel.model_validate({**GENERIC_SENSOR, field: value})


HOST: dict[str, object] = {"hostname": "192.0.2.1", "port": 4223, "pad": None, "driver": "tinkerforge2"}
CHANNEL: dict[str, object] = {"topic": "sensors/test"}
FUNCTION_CALL: dict[str, object] = {"function": "read"}
NOT_FINITE = [float("inf"), float("-inf"), float("nan")]


@pytest.mark.parametrize("value", NOT_FINITE)
@pytest.mark.parametrize(
    "model, field, document",
    [
        (FunctionCall, "timeout", lambda value: FUNCTION_CALL | {"timeout": value}),
        (HostBaseModel, "reconnect_interval", lambda value: HOST | {"reconnect_interval": value}),
        (
            HostBaseModel,
            "enumeration_interval",
            lambda value: HOST | {"reconnect_interval": 1, "enumeration_interval": value},
        ),
        (
            SensorHostModel,
            "reconnect_interval",
            lambda value: HOST | {"label": "Brick daemon", "reconnect_interval": value},
        ),
        (TinkerforgeSensorConfigModel, "interval", lambda value: CHANNEL | {"interval": value}),
        (LabnodeSensorConfigModel, "timeout", lambda value: CHANNEL | {"interval": 1, "timeout": value}),
        (GenericSensorModel, "interval", lambda value: GENERIC_SENSOR | {"interval": value}),
        (
            GenericSensorModel,
            "on_read.timeout",
            lambda value: GENERIC_SENSOR | {"on_read": FUNCTION_CALL | {"timeout": value}},
        ),
        (
            TinkerforgeSensorModel,
            "config.0.interval",
            lambda value: {"label": None, "uid": 1, "config": {"0": CHANNEL | {"interval": value}}},
        ),
        (
            LabnodeSensorModel,
            "config.0.timeout",
            lambda value: {"label": None, "uid": 1, "config": {"0": CHANNEL | {"interval": 1, "timeout": value}}},
        ),
    ],
)
def test_the_times_are_finite(model, field, document, value):
    """Infinity and NaN are no intervals or timeouts. They cannot be written as JSON either."""
    model.model_validate(document(1.5))

    with pytest.raises(ValidationError) as error:
        model.model_validate(document(value))
    # A field with a default factory, that uses the validated fields, is reported as well, if a field before it fails
    locations = {".".join(str(part) for part in details["loc"]) for details in error.value.errors()}
    assert locations - {"date_modified"} == {field}


def float_schemas(schema: Any) -> list[dict[str, Any]]:
    """Return the schema of every float found in a core schema of pydantic."""
    if isinstance(schema, dict):
        found = [schema] if schema.get("type") == "float" else []
        return found + [result for value in schema.values() for result in float_schemas(value)]
    if isinstance(schema, (list, tuple)):
        return [result for value in schema for result in float_schemas(value)]
    return []


def test_no_model_accepts_a_float_that_is_not_finite():
    """Every float field of the package is a FiniteFloat, so that a new field is not forgotten."""
    models: list[type[BaseModel]] = [
        model
        for model in (getattr(kraken_config_models, name) for name in kraken_config_models.__all__)
        if isinstance(model, type) and issubclass(model, BaseModel)
    ]
    schemas = [model.__pydantic_core_schema__ for model in models] + [kraken_config_models.SENSOR_ADAPTER.core_schema]

    floats = [schema for model_schema in schemas for schema in float_schemas(model_schema)]
    assert len(floats) >= 9  # The schemas were searched
    assert all(schema.get("allow_inf_nan") is False for schema in floats)


def test_the_collections_of_the_configuration_database():
    """The collection names and unique indexes are those the daemon creates."""
    assert {collection.name: collection for collection in COLLECTIONS} == {"SensorHost": SENSOR_HOST, "Sensor": SENSOR}
    assert SENSOR_HOST.model is SensorHostModel
    assert SENSOR_HOST.unique_indexes == (UniqueIndex(("hostname", "port"), {"enabled": True}),)
    assert set(SENSOR_HOST.unique_fields) | set(SENSOR_HOST.unique_filter or {}) <= set(SensorHostModel.model_fields)


def test_the_collections_before_the_shared_sensor_collection():
    """The collections of the old schema are kept for the programs, that still read it, but not created any more."""
    assert {
        collection.name: (collection.model, collection.unique_fields, collection.unique_filter)
        for collection in (TINKERFORGE_SENSOR, LABNODE_SENSOR, kraken_config_models.GENERIC_SENSOR)
    } == {
        "TinkerforgeSensor": (TinkerforgeSensorModel, ("uid",), None),
        "LabnodeSensor": (LabnodeSensorModel, ("uid",), None),
        "GenericSensor": (GenericSensorModel, ("host",), None),
    }
    assert not {"TinkerforgeSensor", "LabnodeSensor", "GenericSensor"} & {collection.name for collection in COLLECTIONS}
