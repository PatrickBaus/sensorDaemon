"""
Tests of the shared sensor collection in the daemon: the queries and the change stream of the sensor context, and the
unique indexes of the collection. They run on the MongoDB replica set of the tests, see tests/conftest.py, except for
the dispatching of the changes, which is tested with a fake change stream.
"""

# The tests intentionally exercise private helpers.
# pylint: disable=protected-access

import asyncio
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import kraken_config_models as config_models
import pymongo
import pytest

import databases
from async_event_bus import event_bus
from data_types import ChangeType
from tests.test_databases import (
    generic_document,
    insert,
    labnode_document,
    notify_when_opened,
    tinkerforge_document,
)

# The longest a test waits for MongoDB, e.g. for a change. It is only reached, if a test fails.
TIMEOUT = 10  # in s


def published_by(monkeypatch, listening: bool = True) -> list[tuple[str, Any]]:
    """
    Record the events published on the event bus. A config is recorded as "config". The drivers of the sensors listen
    to their updates, unless `listening` is False.
    """
    published: list[tuple[str, Any]] = []
    monkeypatch.setattr(databases.event_bus, "has_subscribers", lambda topic: listening)
    monkeypatch.setattr(
        databases.event_bus,
        "publish",
        lambda topic, event: published.append((topic, "config" if isinstance(event, dict) else event)),
    )
    return published


async def publish_changes(context: databases.SensorContext, monkeypatch, *changes) -> None:
    """Let the context publish the changes, as if they were read from the change stream."""

    async def monitor(*_args):
        for change in changes:
            yield change

    monkeypatch.setattr(context, "_monitor_database", monitor)
    await context.monitor_changes(timeout=1)


@pytest.mark.asyncio
async def test_the_changes_are_published_in_the_form_of_the_type_of_the_sensor(monkeypatch):
    """The drivers of each type get the changes on the topics, that they listened to with the old collections."""
    bricklet, labnode, generic = tinkerforge_document(), labnode_document(), generic_document()
    removed = uuid4()
    published = published_by(monkeypatch)

    await publish_changes(
        databases.SensorContext(MagicMock()),
        monkeypatch,
        *[(ChangeType.ADD, sensor) for sensor in (bricklet, labnode, generic)],
        *[(ChangeType.UPDATE, sensor.model_copy(update={"label": "New"})) for sensor in (bricklet, labnode, generic)],
        (ChangeType.REMOVE, removed),
    )

    assert published == [
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/tinkerforge/{bricklet.uid}/update", "config"),
        (f"nodes/by_uuid/{labnode.id}/add", "config"),
        (f"nodes/by_uuid/{generic.host}/add", "config"),
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/tinkerforge/{bricklet.uid}/update", "config"),
        (f"nodes/by_uuid/{labnode.id}/update", "config"),
        (f"nodes/by_uuid/{generic.id}/update", "config"),
        # The type of a deleted sensor is unknown, so the removal is published in the forms of all types
        (f"nodes/by_uuid/{removed}/remove", None),
        (f"nodes/by_uuid/{removed}/update", None),
    ]


@pytest.mark.asyncio
async def test_the_drivers_get_the_channels_of_the_sensor(monkeypatch):
    """The config of a sensor has the fields of its model, with the id as `uuid`, and the channels as a list."""
    generic = generic_document()
    configs = []
    monkeypatch.setattr(databases.event_bus, "publish", lambda topic, event: configs.append(event))

    await publish_changes(databases.SensorContext(MagicMock()), monkeypatch, (ChangeType.ADD, generic))

    assert configs == [generic.model_dump(exclude={"id"}) | {"uuid": generic.id}]
    assert [(channel["sid"], channel["topic"], channel["unit"]) for channel in configs[0]["channels"]] == [
        (0, "sensors/g", "V"),
        (1, "sensors/g1", "W"),
    ]


@pytest.mark.asyncio
async def test_an_update_that_changes_nothing_the_daemon_uses_is_not_published(monkeypatch):
    """
    E.g. a change of the fields of another program, which the models ignore, or of the time of the last change only,
    does not reconfigure the sensor. A change after a removal is published again.
    """
    labnode = labnode_document()
    published = published_by(monkeypatch)

    await publish_changes(
        databases.SensorContext(MagicMock()),
        monkeypatch,
        (ChangeType.ADD, labnode),
        (ChangeType.UPDATE, labnode.model_copy()),
        (ChangeType.UPDATE, labnode.model_copy(update={"date_modified": labnode.date_modified.replace(year=2030)})),
        (ChangeType.UPDATE, labnode.model_copy(update={"enabled": False})),
        (ChangeType.REMOVE, labnode.id),
        (ChangeType.UPDATE, labnode.model_copy(update={"enabled": False})),
    )

    assert published == [
        (f"nodes/by_uuid/{labnode.id}/add", "config"),
        (f"nodes/by_uuid/{labnode.id}/update", "config"),
        (f"nodes/by_uuid/{labnode.id}/remove", None),
        (f"nodes/by_uuid/{labnode.id}/update", None),
        (f"nodes/by_uuid/{labnode.id}/update", "config"),
    ]


@pytest.mark.asyncio
async def test_a_sensor_whose_type_changes_is_removed_and_added_again(monkeypatch):
    """The drivers of the old type drop the config, the transport or driver of the new type gets a new sensor."""
    labnode = labnode_document()
    generic = generic_document(id=labnode.id)
    published = published_by(monkeypatch)

    await publish_changes(
        databases.SensorContext(MagicMock()),
        monkeypatch,
        (ChangeType.ADD, labnode),
        (ChangeType.UPDATE, generic),
    )

    assert published == [
        (f"nodes/by_uuid/{labnode.id}/add", "config"),
        (f"nodes/by_uuid/{labnode.id}/remove", None),
        (f"nodes/by_uuid/{labnode.id}/update", None),
        (f"nodes/by_uuid/{generic.host}/add", "config"),
    ]


@pytest.mark.asyncio
async def test_a_generic_sensor_whose_host_or_driver_changes_is_removed_and_added_again(monkeypatch):
    """
    The driver of a generic sensor is created by the transport of its host. A sensor, that moves to another host or
    gets another driver, is removed, then added to its host. So is a sensor, whose host and driver are not known.
    """
    generic = generic_document()
    moved = generic.model_copy(update={"host": uuid4()})
    other_driver = moved.model_copy(update={"driver": "hp3478a2"})
    unknown = generic_document()
    published = published_by(monkeypatch)

    await publish_changes(
        databases.SensorContext(MagicMock()),
        monkeypatch,
        (ChangeType.ADD, generic),
        (ChangeType.UPDATE, moved),
        (ChangeType.UPDATE, other_driver),
        (ChangeType.UPDATE, other_driver.model_copy(update={"label": "New"})),
        (ChangeType.UPDATE, unknown),
    )

    assert published == [
        (f"nodes/by_uuid/{generic.host}/add", "config"),
        (f"nodes/by_uuid/{generic.id}/remove", None),
        (f"nodes/by_uuid/{generic.id}/update", None),
        (f"nodes/by_uuid/{moved.host}/add", "config"),
        (f"nodes/by_uuid/{generic.id}/remove", None),
        (f"nodes/by_uuid/{generic.id}/update", None),
        (f"nodes/by_uuid/{moved.host}/add", "config"),
        (f"nodes/by_uuid/{generic.id}/update", "config"),  # Only the label changed: the driver takes the new config
        (f"nodes/by_uuid/{unknown.id}/remove", None),
        (f"nodes/by_uuid/{unknown.id}/update", None),
        (f"nodes/by_uuid/{unknown.host}/add", "config"),
    ]


@pytest.mark.asyncio
async def test_a_generic_sensor_without_a_driver_is_added_again(monkeypatch):
    """
    If no driver listens to the updates of a generic sensor, e.g. because its config was invalid, when its host was
    connected, an update is published to the transport of its host instead, even if it restores the config known last.
    The sensors of the other types are found by their devices.
    """
    generic, labnode = generic_document(), labnode_document()
    published = published_by(monkeypatch, listening=False)

    await publish_changes(
        databases.SensorContext(MagicMock()),
        monkeypatch,
        (ChangeType.ADD, generic),
        (ChangeType.UPDATE, generic.model_copy()),
        (ChangeType.ADD, labnode),
        (ChangeType.UPDATE, labnode.model_copy()),
    )

    assert published == [
        (f"nodes/by_uuid/{generic.host}/add", "config"),
        (f"nodes/by_uuid/{generic.id}/remove", None),
        (f"nodes/by_uuid/{generic.id}/update", None),
        (f"nodes/by_uuid/{generic.host}/add", "config"),
        (f"nodes/by_uuid/{labnode.id}/add", "config"),
    ]


@pytest.mark.asyncio
async def test_the_queries_select_the_type_of_the_sensor(mongodb_database):
    """A Tinkerforge sensor is found by its uid, a LabNode by its id, a generic sensor by its host, each by its type."""
    bricklet = tinkerforge_document(uid=7)
    labnode = labnode_document(uid=7, channels=[])  # The same uid as the bricklet, but another type
    generic = generic_document()
    for sensor in (bricklet, labnode, generic):
        await insert(mongodb_database, sensor)

    async with databases.SensorContext(mongodb_database):
        tinkerforge_config = await event_bus.call("db_tinkerforge_sensors/get_config", 7)
        labnode_config = await event_bus.call("db_labnode_sensors/get_config", labnode.id)
        generic_config = await event_bus.call("db_generic_sensors/get_config", generic.host)
        # A sensor of another type with the key is not found
        assert await event_bus.call("db_labnode_sensors/get_config", bricklet.id) is None
        assert await event_bus.call("db_generic_sensors/get_config", generic.id) is None

    assert (tinkerforge_config["uuid"], tinkerforge_config["type"]) == (bricklet.id, "tinkerforge")
    assert (labnode_config["uuid"], labnode_config["type"]) == (labnode.id, "labnode")
    assert (generic_config["uuid"], generic_config["type"]) == (generic.id, "generic")


@pytest.mark.asyncio
async def test_an_update_of_a_queried_config_is_compared_to_it(mongodb_database, monkeypatch):
    """A config served by a query is the config of the sensor, so an update, that changes nothing, is not published."""
    await insert(mongodb_database, tinkerforge_document())
    # As read from the database, e.g. by the change stream. It stores the times in ms.
    bricklet = config_models.SENSOR_ADAPTER.validate_python(await mongodb_database.Sensor.find_one())
    assert isinstance(bricklet, config_models.TinkerforgeSensor)
    context = databases.SensorContext(mongodb_database)

    async with context:
        await event_bus.call("db_tinkerforge_sensors/get_config", bricklet.uid)
        published = published_by(monkeypatch)
        await publish_changes(
            context,
            monkeypatch,
            (ChangeType.UPDATE, bricklet.model_copy()),
            (ChangeType.UPDATE, bricklet.model_copy(update={"uid": 54321})),
        )

    assert published == [
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        ("nodes/tinkerforge/54321/update", "config"),
    ]


@pytest.mark.asyncio
async def test_the_changes_of_the_sensor_collection_are_published(mongodb_database, monkeypatch):
    """
    End to end: the context watches the collection Sensor and publishes its changes. A change of a field of another
    program, e.g. of a channel, is not published, a change of the type is a removal followed by an addition.
    """
    published: list[tuple[str, Any]] = []
    changed = asyncio.Event()

    def publish(topic, event):
        published.append((topic, None if event is None else event.get("type")))
        changed.set()

    monkeypatch.setattr(databases.event_bus, "publish", publish)
    context = databases.SensorContext(mongodb_database)
    stream_opened = notify_when_opened(context, monkeypatch)
    monitor = asyncio.create_task(context.monitor_changes(timeout=0))
    await asyncio.wait_for(stream_opened.wait(), TIMEOUT)
    sensors = mongodb_database[databases.SENSORS.name]
    bricklet = tinkerforge_document()

    async def change(count: int, update=None) -> None:
        """Wait, until `count` events were published, then apply `update`."""
        while len(published) < count:
            changed.clear()
            await asyncio.wait_for(changed.wait(), TIMEOUT)
        if update is not None:
            await update()

    try:
        await insert(mongodb_database, bricklet)
        await change(2, lambda: sensors.update_one({"_id": bricklet.id}, {"$set": {"channels.0.retention_days": 30}}))
        # Not published. The next change is.
        await sensors.update_one({"_id": bricklet.id}, {"$set": {"label": "Renamed"}})
        labnode = {"type": "labnode", "channels.0.sid": -1, "channels.0.timeout": None}
        await change(4, lambda: sensors.update_one({"_id": bricklet.id}, {"$set": labnode}))
        await change(7, lambda: sensors.delete_one({"_id": bricklet.id}))
        await change(9)
    finally:
        monitor.cancel()

    assert published == [
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/tinkerforge/{bricklet.uid}/update", "tinkerforge"),
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/tinkerforge/{bricklet.uid}/update", "tinkerforge"),
        # The bricklet became a LabNode
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/by_uuid/{bricklet.id}/update", None),
        (f"nodes/by_uuid/{bricklet.id}/add", "labnode"),
        (f"nodes/by_uuid/{bricklet.id}/remove", None),
        (f"nodes/by_uuid/{bricklet.id}/update", None),
    ]


# ----------------------------------------------------------------------------------------------------------------------
# The unique indexes of the shared sensor collection: several partial indexes, some on the same field
# ----------------------------------------------------------------------------------------------------------------------


def test_an_index_without_a_filter_applies_to_all_documents():
    """A unique index without a filter is not a partial index."""
    model = databases.unique_index_model(config_models.UniqueIndex(("label",)))
    assert model.document == {"key": {"label": 1}, "name": "label_1", "unique": True}


async def connect(database) -> None:
    """Let the daemon connect to the database, which creates the indexes."""
    async with databases.MongoDb(database=database.name, host="mongodb://db.example:27017"):
        pass


@pytest.mark.asyncio
async def test_the_topics_of_the_enabled_sensors_are_unique(daemon_database):
    """Disabled sensors keep their topics. Sensors without channels do not share a (missing) topic."""
    await connect(daemon_database)
    labnode = labnode_document()
    channel = labnode.channels[0]

    await insert(daemon_database, labnode)
    await insert(daemon_database, tinkerforge_document(enabled=False, channels=[channel.model_dump()]))
    await insert(daemon_database, tinkerforge_document(uid=2, enabled=False, channels=[channel.model_dump()]))
    await insert(daemon_database, labnode_document(uid=2, channels=[]))
    await insert(daemon_database, labnode_document(uid=3, channels=[]))
    with pytest.raises(pymongo.errors.DuplicateKeyError, match="channels.topic"):
        await insert(daemon_database, generic_document(channels=[{"sid": 0, "topic": channel.topic}]))


@pytest.mark.asyncio
async def test_the_uids_are_unique_per_type_and_the_hosts_of_the_generic_sensors(daemon_database):
    """A Tinkerforge sensor and a LabNode may share a uid, two sensors of a type may not, even if disabled."""
    await connect(daemon_database)
    generic = generic_document()
    await insert(daemon_database, tinkerforge_document(uid=5))
    await insert(daemon_database, labnode_document(uid=5))
    await insert(daemon_database, generic)

    for sensor in (
        tinkerforge_document(uid=5, enabled=False, channels=[]),
        labnode_document(uid=5, enabled=False, channels=[]),
        generic_document(host=generic.host, enabled=False, channels=[]),
    ):
        with pytest.raises(pymongo.errors.DuplicateKeyError):
            await insert(daemon_database, sensor)


@pytest.mark.asyncio
async def test_the_duplicates_of_each_index_of_the_sensors_are_logged(daemon_database, caplog):
    """
    The indexes, that existing duplicates violate, are logged and skipped, the others are created. Two channels of the
    same sensor do not violate the index of the topics, like MongoDB would not refuse them.
    """
    await connect(daemon_database)  # Migrated, then the indexes are dropped
    await daemon_database.Sensor.drop_indexes()
    shared = {"sid": 0, "topic": "sensors/shared", "interval": 1}
    for sensor in (
        tinkerforge_document(label="First", uid=5, channels=[shared]),
        tinkerforge_document(label="Second", uid=5, channels=[shared]),
        tinkerforge_document(label="Disabled", uid=6, channels=[shared], enabled=False),
        labnode_document(
            label="Twice", channels=[{"sid": -1, "topic": "sensors/twice", "interval": 1, "timeout": None}]
        ),
    ):
        await insert(daemon_database, sensor)
    await daemon_database.Sensor.update_one(
        {"label": "Twice"}, {"$push": {"channels": {"sid": -2, "topic": "sensors/twice"}}}
    )
    caplog.clear()  # The first connection warns about disabled migrations, if there are any

    with caplog.at_level("ERROR"):
        await connect(daemon_database)

    # Without the messages about the migrations, e.g. about a disabled one
    assert [record.getMessage() for record in caplog.records if record.name == "databases"] == [
        "Worker (MongoDB): Cannot create the unique index channels.topic_1_enabled_True_channels.topic_exists_True of"
        " the Sensor collection. The configs 'First', 'Second' share channels.topic='sensors/shared'. Running without"
        " the index until the duplicates are fixed.",
        "Worker (MongoDB): Cannot create the unique index uid_1_type_tinkerforge of the Sensor collection. The configs"
        " 'First', 'Second' share uid=5. Running without the index until the duplicates are fixed.",
    ]
    indexes = await daemon_database.Sensor.index_information()
    assert sorted(name for name, index in indexes.items() if index.get("unique")) == [
        "host_1_type_generic",
        "uid_1_type_labnode",
    ]


@pytest.mark.asyncio
async def test_an_outdated_index_of_the_sensors_is_replaced(daemon_database, caplog):
    """An index on the fields of unique indexes, that is none of them, e.g. on all uids, is replaced by them."""
    await daemon_database.Sensor.create_index([("uid", 1)])
    await daemon_database.Sensor.create_index([("label", 1)])

    with caplog.at_level("WARNING"):
        for _ in range(2):  # The second time, the indexes are up to date
            await connect(daemon_database)

    assert [message for message in caplog.messages if "Replacing" in message] == [
        "Worker (MongoDB): Replacing the index uid_1 of the Sensor collection by the unique indexes of the documents"
        " matching {'type': 'tinkerforge'}, and of the documents matching {'type': 'labnode'}."
    ]
    indexes = await daemon_database.Sensor.index_information()
    assert {"uid_1_type_tinkerforge", "uid_1_type_labnode", "label_1"} <= set(indexes)
    assert "uid_1" not in indexes
