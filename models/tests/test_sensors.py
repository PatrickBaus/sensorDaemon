"""Unit tests for the models of the shared Sensor collection."""

# The tests compare the exact types of the models and channels: isinstance() would also accept a subclass, e.g. a
# TinkerforgeChannel instead of the StoredTinkerforgeChannel subclass requested.
# pylint: disable=unidiomatic-typecheck

from typing import Any
from uuid import UUID

import pytest
from kraken_config_models import (
    COLLECTIONS,
    SENSOR,
    SENSOR_ADAPTER,
    SENSOR_HOST,
    Channel,
    GenericSensor,
    LabnodeChannel,
    LabnodeSensor,
    Sensor,
    SensorOf,
    TinkerforgeChannel,
    TinkerforgeSensor,
    UniqueIndex,
)
from pydantic import BaseModel, TypeAdapter, ValidationError

SENSOR_ID = UUID("00000000-0000-4000-8000-000000000001")
HOST_ID = UUID("00000000-0000-4000-8000-000000000002")

TINKERFORGE: dict[str, Any] = {
    "_id": str(SENSOR_ID),
    "label": "Bench thermometer",
    "type": "tinkerforge",
    "uid": 4242,
    "channels": [{"sid": 0, "topic": "lab/bench/temperature", "unit": "°C", "interval": 1}],
}
LABNODE: dict[str, Any] = {
    "_id": str(SENSOR_ID),
    "label": "Laser controller",
    "type": "labnode",
    "uid": 7,
    "channels": [{"sid": -25, "topic": "lab/laser/current", "interval": 1000, "timeout": 0.5}],
}
GENERIC: dict[str, Any] = {
    "_id": str(SENSOR_ID),
    "label": "Wavemeter",
    "type": "generic",
    "host": str(HOST_ID),
    "driver": "scpi",
    "interval": 0.5,
    "on_read": {"function": "read", "timeout": 1},
    "channels": [
        {"sid": 0, "topic": "lab/wavemeter/frequency", "unit": "THz"},
        {"sid": 1, "topic": "lab/wavemeter/power", "unit": "W"},
    ],
}


# A channel with a setting of another program, e.g. how long a web interface keeps the data of the channel
class StoredChannel(Channel):
    """A channel, whose data is kept for some days."""

    retention_days: int = 30


class StoredTinkerforgeChannel(TinkerforgeChannel, StoredChannel):
    """A Tinkerforge channel, whose data is kept for some days."""


class StoredLabnodeChannel(LabnodeChannel, StoredChannel):
    """A LabNode channel, whose data is kept for some days."""


StoredSensor = SensorOf[StoredTinkerforgeChannel, StoredLabnodeChannel, StoredChannel]
STORED_SENSOR_ADAPTER: TypeAdapter[StoredSensor] = TypeAdapter(StoredSensor)


@pytest.mark.parametrize(
    "document, model, channel",
    [
        (TINKERFORGE, TinkerforgeSensor[TinkerforgeChannel], TinkerforgeChannel),
        (LABNODE, LabnodeSensor[LabnodeChannel], LabnodeChannel),
        (GENERIC, GenericSensor[Channel], Channel),
    ],
)
def test_the_type_selects_the_model_and_its_channels(document, model, channel):
    """One validation picks the model of the sensor type and the channel type of that sensor."""
    sensor = SENSOR_ADAPTER.validate_python(document)

    assert type(sensor) is model
    assert sensor.id == SENSOR_ID
    assert {type(entry) for entry in sensor.channels} == {channel}


@pytest.mark.parametrize("sensor_type", [None, "", "gadget"])
def test_an_unknown_sensor_type_is_rejected(sensor_type):
    """A document without a known type cannot be validated."""
    document = {key: value for key, value in TINKERFORGE.items() if key != "type"}
    if sensor_type is not None:
        document["type"] = sensor_type

    with pytest.raises(ValidationError, match="type"):
        SENSOR_ADAPTER.validate_python(document)


def test_the_id_is_stored_as_the_id_of_the_document():
    """The id is dumped as _id for the database, and can be validated by either name."""
    sensor = SENSOR_ADAPTER.validate_python(TINKERFORGE)
    document = sensor.model_dump(by_alias=True)

    assert document["_id"] == SENSOR_ID
    assert "id" not in document
    assert SENSOR_ADAPTER.validate_python(document) == sensor
    by_name = {key: value for key, value in document.items() if key != "_id"} | {"id": SENSOR_ID}
    assert SENSOR_ADAPTER.validate_python(by_name).id == SENSOR_ID


def test_a_new_sensor_gets_an_id_and_no_channels():
    """The id defaults to a random UUID, the channels to none."""
    first = TinkerforgeSensor[TinkerforgeChannel](label="Bricklet", uid=1)
    second = TinkerforgeSensor[TinkerforgeChannel](label="Bricklet", uid=2)

    assert first.id != second.id
    assert first.type == "tinkerforge"
    assert first.channels == []


def test_the_daemon_ignores_the_fields_of_other_programs():
    """The default models drop fields they do not know, e.g. the storage settings of a web interface."""
    document = TINKERFORGE | {
        "dashboard": "bench",
        "channels": [TINKERFORGE["channels"][0] | {"retention_days": 7}],
    }

    sensor = SENSOR_ADAPTER.validate_python(document)

    assert "dashboard" not in sensor.model_dump()
    assert "retention_days" not in sensor.channels[0].model_dump()


@pytest.mark.parametrize(
    "document, model, channel",
    [
        (TINKERFORGE, TinkerforgeSensor[StoredTinkerforgeChannel], StoredTinkerforgeChannel),
        (LABNODE, LabnodeSensor[StoredLabnodeChannel], StoredLabnodeChannel),
        (GENERIC, GenericSensor[StoredChannel], StoredChannel),
    ],
)
def test_other_programs_extend_the_channels(document, model, channel):
    """A union built with other channel types keeps their fields, with the fields of the sensor types."""
    channels = [entry | {"retention_days": 7} for entry in document["channels"]]

    sensor = STORED_SENSOR_ADAPTER.validate_python(document | {"channels": channels})

    assert type(sensor) is model
    assert all(type(entry) is channel and entry.retention_days == 7 for entry in sensor.channels)
    assert sensor.model_dump(by_alias=True)["channels"][0]["retention_days"] == 7
    # The default is used for a channel without the setting, e.g. one created by the daemon's models
    assert STORED_SENSOR_ADAPTER.validate_python(document).channels[0].retention_days == 30


def test_the_union_is_a_type():
    """The union can be the type of a field, e.g. of a request of a web interface."""

    class Request(BaseModel):
        """A request, that carries a sensor"""

        sensor: Sensor
        stored: StoredSensor

    request = Request.model_validate({"sensor": LABNODE, "stored": GENERIC})

    assert isinstance(request.sensor, LabnodeSensor)
    assert isinstance(request.stored, GenericSensor)


@pytest.mark.parametrize("adapter", [SENSOR_ADAPTER, STORED_SENSOR_ADAPTER])
@pytest.mark.parametrize("document", [TINKERFORGE, LABNODE, GENERIC])
@pytest.mark.parametrize(
    "field, change", [("sid", {"topic": "lab/other"}), ("topic", {"sid": -9})], ids=["sid", "topic"]
)
def test_the_sids_and_the_topics_are_unique_within_a_sensor(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    adapter, document, field, change
):
    """Two channels of a sensor must not share a sid or a topic, whatever the channel type."""
    first = document["channels"][0]
    duplicate = first | change

    with pytest.raises(ValidationError, match=f"Two channels share the {field}"):
        adapter.validate_python(document | {"channels": [first, duplicate]})


def test_a_sid_may_be_negative():
    """A LabNode uses negative sids, e.g. -11."""
    channels = [LABNODE["channels"][0] | {"sid": -11}]

    assert SENSOR_ADAPTER.validate_python(LABNODE | {"channels": channels}).channels[0].sid == -11


@pytest.mark.parametrize(
    "document, channel_change",
    [
        (TINKERFORGE, {"topic": ""}),
        (TINKERFORGE, {"interval": -1}),
        (TINKERFORGE, {"interval": 2**32 / 1000}),  # The devices store the period as uint32 in ms
        (LABNODE, {"sid": 0}),  # The getters have negative ids
        (LABNODE, {"sid": 31}),
        (LABNODE, {"interval": 2**32}),
        (LABNODE, {"timeout": -1}),
        (GENERIC, {"topic": ""}),
    ],
)
def test_the_limits_of_a_channel(document, channel_change):
    """The topic and the settings of the devices are checked."""
    channels = [document["channels"][0] | channel_change]

    with pytest.raises(ValidationError):
        SENSOR_ADAPTER.validate_python(document | {"channels": channels})


@pytest.mark.parametrize(
    "topic",
    [
        "lab/#",
        "lab/+/power",
        "ä" * 32768,  # 65536 bytes
        "lab/a\x00b",
        "lab/a\nb",
        "lab/a\x85b",
        "lab/a\ufdd0b",
        "lab/a\U0001ffffb",
    ],
    ids=["multi level", "single level", "too long", "null", "control", "C1 control", "noncharacter", "plane 1"],
)
@pytest.mark.parametrize("document", [TINKERFORGE, LABNODE, GENERIC], ids=["tinkerforge", "labnode", "generic"])
def test_a_topic_that_cannot_be_published_is_refused(document, topic):
    """The MQTT client or the broker refuses such a topic."""
    channels = [document["channels"][0] | {"topic": topic}]

    with pytest.raises(ValidationError) as exc_info:
        SENSOR_ADAPTER.validate_python(document | {"channels": channels})

    assert [error["loc"][-1] for error in exc_info.value.errors()] == ["topic"]


@pytest.mark.parametrize("topic", ["Lab 1/Tür/°C", "$SYS/lab", "/lab/", "a" * 65535, "lab/\ue000"])
def test_a_topic_that_can_be_published_is_accepted(topic):
    """Unusual topics, that the brokers accept, must not be refused."""
    channels = [GENERIC["channels"][0] | {"topic": topic}]

    assert SENSOR_ADAPTER.validate_python(GENERIC | {"channels": channels}).channels[0].topic == topic


@pytest.mark.parametrize(
    "document, change",
    [
        (TINKERFORGE, {"uid": -1}),
        (TINKERFORGE, {"uid": 2**32}),
        (LABNODE, {"uid": 2**32}),
        (GENERIC, {"driver": ""}),
        (GENERIC, {"interval": -1}),
        (GENERIC, {"host": "not a uuid"}),
        (GENERIC, {"on_read": {"function": "", "timeout": 1}}),
    ],
)
def test_the_limits_of_a_sensor(document, change):
    """The uids are uint32, and a generic sensor needs a host, a driver and a function to read."""
    with pytest.raises(ValidationError):
        SENSOR_ADAPTER.validate_python(document | change)


NOT_FINITE = [float("inf"), float("-inf"), float("nan")]


@pytest.mark.parametrize("adapter", [SENSOR_ADAPTER, STORED_SENSOR_ADAPTER])
@pytest.mark.parametrize("value", NOT_FINITE)
@pytest.mark.parametrize(
    "document, change, location",
    [
        (
            TINKERFORGE,
            lambda value: {"channels": [TINKERFORGE["channels"][0] | {"interval": value}]},
            ("tinkerforge", "channels", 0, "interval"),
        ),
        (
            TINKERFORGE,
            lambda value: {"on_connect": [{"function": "reset", "timeout": value}]},
            ("tinkerforge", "on_connect", 0, "timeout"),
        ),
        (
            LABNODE,
            lambda value: {"channels": [LABNODE["channels"][0] | {"timeout": value}]},
            ("labnode", "channels", 0, "timeout"),
        ),
        (GENERIC, lambda value: {"interval": value}, ("generic", "interval")),
        (GENERIC, lambda value: {"on_read": {"function": "read", "timeout": value}}, ("generic", "on_read", "timeout")),
    ],
)
def test_the_times_are_finite(adapter, document, change, location, value):
    """Infinity and NaN are no intervals or timeouts. They cannot be written as JSON either."""
    adapter.validate_python(document | change(1.5))

    with pytest.raises(ValidationError) as error:
        adapter.validate_python(document | change(value))
    assert [details["loc"] for details in error.value.errors()] == [location]


def test_a_generic_sensor_needs_no_further_functions():
    """Only on_read is required, the other function calls of a generic sensor default to none."""
    sensor = SENSOR_ADAPTER.validate_python(GENERIC)

    assert isinstance(sensor, GenericSensor)
    assert (sensor.on_connect, sensor.on_after_read, sensor.on_disconnect) == ([], [], [])


def test_the_unique_indexes_of_the_sensor_collection():
    """The topics of the enabled sensors, the uids per sensor type and the hosts of the generic sensors are unique."""
    assert SENSOR.name == "Sensor"
    assert SENSOR.model is SENSOR_ADAPTER
    assert SENSOR.unique_indexes == (
        UniqueIndex(("channels.topic",), {"enabled": True, "channels.topic": {"$exists": True}}),
        UniqueIndex(("uid",), {"type": "tinkerforge"}),
        UniqueIndex(("uid",), {"type": "labnode"}),
        UniqueIndex(("host",), {"type": "generic"}),
    )
    # Each index is on fields of the sensor type it applies to
    models: dict[str, type[BaseModel]] = {
        "tinkerforge": TinkerforgeSensor,
        "labnode": LabnodeSensor,
        "generic": GenericSensor,
    }
    for index in SENSOR.unique_indexes[1:]:
        assert index.filter is not None
        assert set(index.fields) <= set(models[index.filter["type"]].model_fields)


def test_the_sensor_collection_is_created_by_the_daemon():
    """The daemon creates the indexes of the collections of COLLECTIONS: the hosts and the shared sensor collection."""
    assert COLLECTIONS == (SENSOR_HOST, SENSOR)


def test_the_unique_fields_of_a_collection_are_its_first_index():
    """The unique index of the unique fields is the first of the unique indexes of a collection."""
    assert SENSOR_HOST.unique_indexes[0] == UniqueIndex(SENSOR_HOST.unique_fields, SENSOR_HOST.unique_filter)
