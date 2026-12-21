"""
Tests of the migration, that moves the sensors from the collections TinkerforgeSensor, LabnodeSensor and GenericSensor
to the shared collection Sensor, on the MongoDB replica set of the tests, see tests/conftest.py. The documents are those
of the old schema, as Kraken and the web interface stored them, with the fields of the web interface.

The migration is shipped disabled. These tests apply it, like the version of Kraken, that enables it. See
tests/test_shared_sensor_migration_disabled.py for what this version does with it.
"""

import copy
import dataclasses
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from bson import ObjectId
from kraken_config_models import SENSOR_ADAPTER

from database import migrations
from database.migrations import MIGRATIONS_PATH, Migration, current_migration, load_migration, migrate, migrate_back
from errors import MigrationError

MIGRATION = "2026-12-21T001215Z_shared_sensor_collection"
OWNER = "kraken-test/1"
OLD_COLLECTIONS = ("TinkerforgeSensor", "LabnodeSensor", "GenericSensor")
CREATED = datetime(2025, 3, 4, 5, 6, 7)

BRICKLET_ID = UUID("00000000-0000-4000-8000-0000000000b1")
SPARE_ID = UUID("00000000-0000-4000-8000-0000000000b2")
LABNODE_ID = UUID("00000000-0000-4000-8000-0000000000c1")
GENERIC_ID = UUID("00000000-0000-4000-8000-0000000000d1")
HOST_ID = UUID("00000000-0000-4000-8000-0000000000e1")
OTHER_HOST_ID = UUID("00000000-0000-4000-8000-0000000000e2")


@pytest.fixture(autouse=True)
def enable_the_migration(monkeypatch):
    """Load the migration enabled, so that `migrate()` and `migrate_back()` apply it from `MIGRATIONS_PATH`."""
    load = migrations.load_migration

    def load_enabled(path: Path, name: str) -> Migration:
        migration = load(path, name)
        return dataclasses.replace(migration, enabled=True) if name == MIGRATION else migration

    monkeypatch.setattr(migrations, "load_migration", load_enabled)


def problems(error: pytest.ExceptionInfo[MigrationError], direction: str) -> list[str]:
    """The lines of the error raised by the migration, that the runner wraps in an error naming the migration step."""
    assert str(error.value).startswith(f"Cannot migrate {direction} {MIGRATION}: ")
    assert isinstance(error.value.__cause__, MigrationError)
    return str(error.value.__cause__).splitlines()


def bricklet() -> dict[str, Any]:
    """A Tinkerforge bricklet with two sensors and the settings of the web interface."""
    return {
        "_id": BRICKLET_ID,
        "date_created": CREATED,
        "date_modified": CREATED,
        "enabled": True,
        "label": "Cold box humidity",
        "description": "",
        "uid": 4242,
        # The config entries are not sorted by their sid
        "config": {
            "1": {
                "interval": 1.0,
                "trigger_only_on_change": True,
                "description": "Temperature",
                "topic": "fictitious/coldbox/temperature",
                "unit": "°C",
                "database": {"retention_days": 30, "store": True},
            },
            "0": {
                "interval": 1.0,
                "trigger_only_on_change": False,
                "description": "Humidity",
                "topic": "fictitious/coldbox/humidity",
                "unit": "%rH",
                "database": {"retention_days": 7, "store": False},
            },
        },
        "on_connect": [{"function": "set_status_led_config", "args": [0], "kwargs": {}, "timeout": 1.0}],
        "webui": {"group": "Cold box"},
    }


def spare_bricklet() -> dict[str, Any]:
    """A disabled bricklet, that keeps the topic of the bricklet it replaced."""
    document = copy.deepcopy(bricklet())
    document |= {"_id": SPARE_ID, "enabled": False, "label": "Spare humidity", "uid": 4343}
    del document["config"]["1"]
    return document


def labnode() -> dict[str, Any]:
    """A LabNode with one channel."""
    return {
        "_id": LABNODE_ID,
        "date_created": CREATED,
        "date_modified": CREATED,
        "enabled": True,
        "label": "Laser current controller",
        "description": "",
        "uid": 17,
        "config": {
            "16": {
                "interval": 1000,
                "description": "",
                "topic": "fictitious/laser/current",
                "unit": "A",
                "timeout": 2.0,
                "database": {"retention_days": 30, "store": True},
            }
        },
        "on_connect": [],
    }


def generic() -> dict[str, Any]:
    """A generic SCPI sensor of a host."""
    return {
        "_id": GENERIC_ID,
        "date_created": CREATED,
        "date_modified": CREATED,
        "enabled": True,
        "label": "Bench voltmeter",
        "description": "",
        "host": HOST_ID,
        "driver": "generic_scpi2",
        "interval": 0.5,
        "on_connect": [],
        "on_read": {"function": "read", "args": [], "kwargs": {}, "timeout": 1.0},
        "on_after_read": [],
        "on_disconnect": [],
        "topic": "fictitious/bench/voltage",
        "unit": "V",
        "database": {"retention_days": 14, "store": True},
    }


async def store(database, collection: str, *sensors: dict[str, Any]) -> None:
    """Store documents of the old schema."""
    await database[collection].insert_many([copy.deepcopy(sensor) for sensor in sensors])


async def store_all(database) -> None:
    """Store a sensor of each type and a disabled bricklet, that shares a topic."""
    await store(database, "TinkerforgeSensor", bricklet(), spare_bricklet())
    await store(database, "LabnodeSensor", labnode())
    await store(database, "GenericSensor", generic())


async def collections(database) -> set[str]:
    """The sensor collections of the database"""
    return set(await database.list_collection_names()) & {*OLD_COLLECTIONS, "Sensor"}


async def documents(database, collection: str) -> list[dict[str, Any]]:
    """The documents of a collection, sorted by their id."""
    return await database[collection].find({}).sort("_id").to_list(None)


@pytest.mark.asyncio
async def test_the_sensors_are_moved_to_the_shared_collection(mongodb_client, mongodb_database):
    """
    Each sensor keeps its id, and each channel the sid of its config entry, because the stored data is keyed by them.
    The fields of the web interface are kept: those of the sensor in the sensor, those of a config entry in its channel.
    """
    await store_all(mongodb_database)

    await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert await collections(mongodb_database) == {"Sensor"}
    assert await current_migration(mongodb_database) == MIGRATION
    sensors = await documents(mongodb_database, "Sensor")
    old_bricklet, old_generic = bricklet(), generic()
    assert sensors[0] == {
        "_id": BRICKLET_ID,
        "type": "tinkerforge",
        **{key: value for key, value in old_bricklet.items() if key not in ("_id", "config")},
        "channels": [
            {"sid": 0, **old_bricklet["config"]["0"]},
            {"sid": 1, **old_bricklet["config"]["1"]},
        ],
    }
    assert [channel["sid"] for channel in sensors[1]["channels"]] == [0]  # The spare bricklet
    assert sensors[2]["channels"] == [{"sid": 16, **labnode()["config"]["16"]}]
    assert sensors[3] == {
        "_id": GENERIC_ID,
        "type": "generic",
        **{key: value for key, value in old_generic.items() if key not in ("_id", "topic", "unit")},
        "channels": [{"sid": 0, "topic": "fictitious/bench/voltage", "unit": "V"}],
    }
    # Each sensor is valid in the new schema
    assert [SENSOR_ADAPTER.validate_python(sensor).type for sensor in sensors] == [
        "tinkerforge",
        "tinkerforge",
        "labnode",
        "generic",
    ]


@pytest.mark.asyncio
async def test_the_values_the_new_schema_does_not_allow_are_converted(mongodb_client, mongodb_database, caplog):
    """
    A unit stored as the ObjectId of a unit document becomes empty, which is logged with the sensor and the sid. A
    description of null becomes "", empty function calls are dropped, and `enabled` is set, if it is missing.
    """
    document = bricklet()
    del document["enabled"]
    document["config"]["1"]["unit"] = ObjectId("0123456789abcdef01234567")
    document["config"]["0"]["description"] = None
    document["on_connect"] = [None]
    await store(mongodb_database, "TinkerforgeSensor", document)

    with caplog.at_level("WARNING"):
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    (sensor,) = await documents(mongodb_database, "Sensor")
    assert sensor["enabled"] is True
    assert sensor["on_connect"] == []
    assert [(channel["unit"], channel["description"]) for channel in sensor["channels"]] == [
        ("%rH", ""),
        ("", "Temperature"),
    ]
    assert [record.getMessage() for record in caplog.records if record.levelname == "WARNING"] == [
        f"The unit of the sensor 'Cold box humidity' ({BRICKLET_ID}) in TinkerforgeSensor, sid 1, was stored as the id"
        " 0123456789abcdef01234567 of a unit document. It is empty now. Set it again in the sensor config."
    ]


@pytest.mark.asyncio
async def test_an_empty_database_is_migrated(mongodb_client, mongodb_database):
    """A new database has no sensors. The daemon creates the collection Sensor with its indexes."""
    await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert await current_migration(mongodb_database) == MIGRATION
    assert not await collections(mongodb_database)


def conflicting_sensors() -> dict[str, list[dict[str, Any]]]:
    """Sensors, that violate each unique index of the shared collection, and sensors, that cannot be converted."""
    second_bricklet = bricklet() | {"_id": SPARE_ID, "label": "Second bricklet", "enabled": False}
    second_bricklet["config"] = {"0": dict(bricklet()["config"]["0"], topic="fictitious/second/humidity")}
    shared_topic = labnode()
    shared_topic["config"]["16"]["topic"] = "fictitious/coldbox/temperature"  # The topic of the bricklet
    shared_host = generic() | {"_id": UUID("00000000-0000-4000-8000-0000000000d2"), "label": "Second voltmeter"}
    shared_host["topic"] = "fictitious/second/voltage"
    shared_id = generic() | {"_id": BRICKLET_ID, "label": "Same id", "host": OTHER_HOST_ID, "topic": "fictitious/id"}
    invalid_keys = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000c2"), "label": "Invalid keys", "uid": 1}
    invalid_keys["config"] = {
        "zero": {},
        "1": "not a channel",
        "2": {"interval": 1, "topic": "", "timeout": None},
        "3": {"topic": "fictitious/twice"},
        "4": {"topic": "fictitious/twice"},
    }
    not_a_mapping = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000c3"), "label": "No map", "uid": 2}
    not_a_mapping["config"] = ["not", "a", "mapping"]
    same_sid = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000c4"), "label": "Same sid", "uid": 3}
    same_sid["config"] = {key: dict(labnode()["config"]["16"], topic=f"fictitious/{key}") for key in ("1", "01")}
    used_field = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000c5"), "label": "Used field", "uid": 4}
    used_field |= {"channels": [], "config": {}}
    return {
        "TinkerforgeSensor": [bricklet(), second_bricklet | {"uid": 4242}],
        "LabnodeSensor": [shared_topic, invalid_keys, not_a_mapping, same_sid, used_field],
        "GenericSensor": [generic(), shared_host, shared_id],
    }


@pytest.mark.asyncio
async def test_all_conflicts_and_sensors_that_cannot_be_converted_are_listed_and_nothing_is_changed(
    mongodb_client, mongodb_database, caplog
):
    """
    The migration checks for the conflicts, that the unique indexes of the shared collection refuse, and for the
    sensors, that cannot be converted, before it writes anything. It lists all of them at once, so that a dry run shows
    everything to fix. The unit, that would be lost, is logged as well.
    """
    sensors = conflicting_sensors()
    sensors["TinkerforgeSensor"][0]["config"]["0"]["unit"] = ObjectId("0123456789abcdef01234567")
    for collection, collection_sensors in sensors.items():
        await store(mongodb_database, collection, *collection_sensors)

    with caplog.at_level("WARNING"), pytest.raises(MigrationError) as error:
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    labnode_name = f"({LABNODE_ID}) in LabnodeSensor"
    assert problems(error, "forward") == [
        "Cannot move the sensor configs to the collection Sensor, nothing was changed. Fix these sensor configs first:",
        "  - The sensor 'Invalid keys' (00000000-0000-4000-8000-0000000000c2) in LabnodeSensor has the config key"
        " 'zero', which is not a sid (a number >= 0).",
        "  - The config entry '1' of the sensor 'Invalid keys' (00000000-0000-4000-8000-0000000000c2) in LabnodeSensor"
        " is not a mapping.",
        "  - Two channels of the sensor 'Invalid keys' (00000000-0000-4000-8000-0000000000c2) in LabnodeSensor share"
        " the topic 'fictitious/twice'.",
        "  - The config of the sensor 'No map' (00000000-0000-4000-8000-0000000000c3) in LabnodeSensor is not a"
        " mapping of sids to channels.",
        "  - Two channels of the sensor 'Same sid' (00000000-0000-4000-8000-0000000000c4) in LabnodeSensor share the"
        " sid 1.",
        "  - The sensor 'Used field' (00000000-0000-4000-8000-0000000000c5) in LabnodeSensor has the field"
        " 'channels', which the shared collection uses for its own purpose.",
        f"  - The sensors 'Cold box humidity' ({BRICKLET_ID}) in TinkerforgeSensor, 'Same id' ({BRICKLET_ID}) in"
        f" GenericSensor share the id {BRICKLET_ID}.",
        f"  - The enabled sensors 'Cold box humidity' ({BRICKLET_ID}) in TinkerforgeSensor, 'Laser current"
        f" controller' {labnode_name} share the topic 'fictitious/coldbox/temperature'.",
        f"  - The sensors 'Cold box humidity' ({BRICKLET_ID}) in TinkerforgeSensor, 'Second bricklet' ({SPARE_ID}) in"
        " TinkerforgeSensor share the uid of a tinkerforge sensor 4242.",
        f"  - The sensors 'Bench voltmeter' ({GENERIC_ID}) in GenericSensor, 'Second voltmeter'"
        f" (00000000-0000-4000-8000-0000000000d2) in GenericSensor share the host {HOST_ID!r}.",
    ]
    assert "sid 0, was stored as the id 0123456789abcdef01234567" in caplog.text
    assert await collections(mongodb_database) == set(OLD_COLLECTIONS)
    assert await current_migration(mongodb_database) is None
    assert len(await documents(mongodb_database, "LabnodeSensor")) == 5


@pytest.mark.asyncio
async def test_the_values_are_not_validated(mongodb_client, mongodb_database):
    """
    A config with a value, that is invalid, e.g. out of range, or without its topic, is migrated as it is. The daemon
    ignores it, as it did before the migration.
    """
    document = generic()
    del document["topic"]
    document["interval"] = -1
    await store(mongodb_database, "GenericSensor", document)

    await migrate(mongodb_client, mongodb_database, owner=OWNER)

    (sensor,) = await documents(mongodb_database, "Sensor")
    assert (sensor["interval"], sensor["channels"]) == (-1, [{"sid": 0, "unit": "V"}])


@pytest.mark.asyncio
async def test_the_migration_is_rolled_back(mongodb_client, mongodb_database):
    """The rollback restores the old collections, including the fields of the web interface, and drops Sensor."""
    await store_all(mongodb_database)
    before = {collection: await documents(mongodb_database, collection) for collection in OLD_COLLECTIONS}
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    # The default description of a channel, e.g. set by the web interface, has no place, but is not lost either
    await mongodb_database.Sensor.update_one({"_id": GENERIC_ID}, {"$set": {"channels.0.description": ""}})

    await migrate_back(mongodb_client, mongodb_database, owner=OWNER, target=None)

    assert await collections(mongodb_database) == set(OLD_COLLECTIONS)
    assert await current_migration(mongodb_database) is None
    after = {collection: await documents(mongodb_database, collection) for collection in OLD_COLLECTIONS}
    # The config entries are sorted by their sid now
    assert after == before
    assert list(after["TinkerforgeSensor"][0]["config"]) == ["0", "1"]


@pytest.mark.asyncio
async def test_a_rollback_without_a_place_for_a_channel_is_refused(mongodb_client, mongodb_database):
    """
    The old schema has a place for the channel 0 of a generic sensor only, and for no other settings of the channel.
    The rollback lists the sensors, instead of dropping their channels, and changes nothing.
    """
    await store_all(mongodb_database)
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    sensors = mongodb_database.Sensor
    await sensors.update_one(
        {"_id": GENERIC_ID}, {"$push": {"channels": {"sid": 1, "topic": "fictitious/bench/current", "unit": "A"}}}
    )
    second = {key: value for key, value in generic().items() if key not in ("topic", "unit")}
    second |= {"_id": UUID("00000000-0000-4000-8000-0000000000d2"), "host": OTHER_HOST_ID, "type": "generic"}
    second |= {"channels": [{"sid": 0, "topic": "fictitious/x", "description": "Voltage", "database": {}}]}
    without_channels = generic() | {"_id": UUID("00000000-0000-4000-8000-0000000000d3"), "type": "generic"}
    without_channels |= {"channels": [], "topic": "fictitious/top"}
    unknown_type = {"_id": UUID("00000000-0000-4000-8000-0000000000f1"), "label": "Unknown", "type": "camera"}
    bad_channels = {"_id": UUID("00000000-0000-4000-8000-0000000000f2"), "label": "Bad", "type": "labnode"}
    bad_channels["channels"] = [{"topic": "no sid"}]
    used_field = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000f3"), "type": "labnode", "channels": []}
    for document in (second, without_channels, unknown_type, bad_channels, used_field):
        await sensors.insert_one(document)
    before = await documents(mongodb_database, "Sensor")

    with pytest.raises(MigrationError) as error:
        await migrate_back(mongodb_client, mongodb_database, owner=OWNER, target=None)

    assert problems(error, "backward") == [
        "Cannot move the sensor configs back to the old collections, nothing was changed. Fix these sensor configs"
        " first:",
        f"  - The generic sensor 'Bench voltmeter' ({GENERIC_ID}) in Sensor has the channels [0, 1]. The old schema"
        " only has a place for the channel 0. Delete the other channels to roll back.",
        "  - The channel 0 of the generic sensor 'Bench voltmeter' (00000000-0000-4000-8000-0000000000d2) in Sensor"
        " has the fields ['database', 'description'], which the old schema has no place for. Remove them to roll"
        " back.",
        "  - The sensor 'Bench voltmeter' (00000000-0000-4000-8000-0000000000d3) in Sensor has the field 'topic',"
        " which the old schema uses for its own purpose.",
        "  - The sensor 'Bench voltmeter' (00000000-0000-4000-8000-0000000000d3) in Sensor has the field 'unit',"
        " which the old schema uses for its own purpose.",
        "  - The generic sensor 'Bench voltmeter' (00000000-0000-4000-8000-0000000000d3) in Sensor has the channels"
        " []. The old schema only has a place for the channel 0. Delete the other channels to roll back.",
        "  - The sensor 'Unknown' (00000000-0000-4000-8000-0000000000f1) in Sensor has the unknown type 'camera'.",
        "  - The channels of the sensor 'Bad' (00000000-0000-4000-8000-0000000000f2) in Sensor are not a list of"
        " channels with a sid.",
        "  - The sensor 'Laser current controller' (00000000-0000-4000-8000-0000000000f3) in Sensor has the field"
        " 'config', which the old schema uses for its own purpose.",
    ]
    assert await documents(mongodb_database, "Sensor") == before
    assert await collections(mongodb_database) == {"Sensor"}
    assert await current_migration(mongodb_database) == MIGRATION


@pytest.mark.asyncio
async def test_the_old_collections_are_dropped_again_after_a_crash(mongodb_client, mongodb_database):
    """
    after_forward() runs again, each time Kraken connects. Old collections, whose sensors are all in Sensor, e.g.
    because Kraken crashed after the commit, are dropped. Running it again changes nothing.
    """
    await store_all(mongodb_database)
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    await store(mongodb_database, "TinkerforgeSensor", bricklet())  # As if it had not been dropped
    sensors = await documents(mongodb_database, "Sensor")

    for _ in range(2):
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert await collections(mongodb_database) == {"Sensor"}
    assert await documents(mongodb_database, "Sensor") == sensors


@pytest.mark.asyncio
async def test_an_old_collection_with_sensors_not_moved_is_kept(mongodb_client, mongodb_database, caplog):
    """A sensor written to an old collection after the migration, e.g. by an old web interface, is not dropped."""
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    await store(mongodb_database, "LabnodeSensor", labnode())

    with caplog.at_level("ERROR"):
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert await collections(mongodb_database) == {"LabnodeSensor"}
    assert caplog.messages == [
        "Keeping the collection LabnodeSensor, because it contains sensors, that are not in Sensor:"
        f" {LABNODE_ID}. They were probably written by an old version of a program after the migration. Move them or"
        " delete the collection."
    ]


@pytest.mark.asyncio
async def test_a_sensor_collection_left_by_a_rollback_is_replaced(mongodb_client, mongodb_database, caplog):
    """
    A rollback, whose after_backward() did not finish, leaves the collection Sensor behind. Its sensors are replaced by
    those of the old collections, which may have been edited since the rollback.
    """
    await store_all(mongodb_database)
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    migration = load_migration(MIGRATIONS_PATH, MIGRATION)
    async with mongodb_client.start_session() as session:
        await session.with_transaction(lambda session: migration.backward(mongodb_database, session))
    await mongodb_database.migrations_log.update_many({}, {"$set": {"is_current": False}})  # The rollback is recorded
    await mongodb_database.LabnodeSensor.update_one({"_id": LABNODE_ID}, {"$set": {"label": "Edited"}})

    with caplog.at_level("WARNING"):
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert await collections(mongodb_database) == {"Sensor"}
    sensors = await documents(mongodb_database, "Sensor")
    assert [sensor["label"] for sensor in sensors] == [
        "Cold box humidity",
        "Spare humidity",
        "Edited",
        "Bench voltmeter",
    ]
    assert "Replacing 4 sensor(s) left in the collection Sensor by an earlier migration." in caplog.messages


@pytest.mark.asyncio
async def test_an_unknown_sensor_in_the_sensor_collection_stops_the_migration(mongodb_client, mongodb_database):
    """A sensor in Sensor, that is not in the old collections, was not written by this migration. It is not dropped."""
    await store(mongodb_database, "LabnodeSensor", labnode())
    await store(mongodb_database, "Sensor", {"_id": GENERIC_ID, "label": "Early", "type": "generic"})

    with pytest.raises(MigrationError) as error:
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    assert problems(error, "forward")[1:] == [
        f"  - The collection Sensor already contains the sensor 'Early' ({GENERIC_ID}) in Sensor, which is not in the"
        " old collections. Delete it or the whole collection, if it is a leftover, or move it to the old collections."
    ]
    assert await collections(mongodb_database) == {"LabnodeSensor", "Sensor"}


@pytest.mark.asyncio
async def test_the_rollback_replaces_leftovers_and_refuses_unknown_sensors(mongodb_client, mongodb_database):
    """
    The rollback treats the old collections like the migration treats Sensor: a sensor of Sensor is replaced, any
    other sensor stops the rollback.
    """
    await store(mongodb_database, "LabnodeSensor", labnode())
    await migrate(mongodb_client, mongodb_database, owner=OWNER)
    await store(mongodb_database, "LabnodeSensor", labnode() | {"label": "Stale"})
    await store(mongodb_database, "GenericSensor", generic())

    with pytest.raises(MigrationError) as error:
        await migrate_back(mongodb_client, mongodb_database, owner=OWNER, target=None)
    assert problems(error, "backward")[1:] == [
        f"  - The collection GenericSensor already contains the sensor 'Bench voltmeter' ({GENERIC_ID}) in"
        " GenericSensor, which is not in the collection Sensor. Delete it or the whole collection, if it is a"
        " leftover, or move it to the collection Sensor."
    ]

    await mongodb_database.drop_collection("GenericSensor")
    await migrate_back(mongodb_client, mongodb_database, owner=OWNER, target=None)
    assert await documents(mongodb_database, "LabnodeSensor") == [labnode()]
    assert await collections(mongodb_database) == {"LabnodeSensor"}


@pytest.mark.asyncio
async def test_the_sensor_collection_is_kept_after_a_rollback_if_it_has_unknown_sensors(mongodb_database, caplog):
    """after_backward() does not drop sensors, that are not in the old collections."""
    migration = load_migration(MIGRATIONS_PATH, MIGRATION)
    await store(mongodb_database, "Sensor", {"_id": GENERIC_ID, "label": "New", "type": "generic"})
    await store(mongodb_database, "GenericSensor", generic() | {"_id": BRICKLET_ID})

    assert migration.after_backward is not None
    with caplog.at_level("ERROR"):
        await migration.after_backward(mongodb_database)

    assert await collections(mongodb_database) == {"Sensor", "GenericSensor"}
    assert "Keeping the collection Sensor, because it contains sensors, that are not in" in caplog.text


@pytest.mark.asyncio
async def test_values_that_are_not_numbers_or_strings_are_compared_as_stored(mongodb_client, mongodb_database):
    """A uid or a topic, that is e.g. a list, is compared as it is stored, because the unique indexes apply to it."""
    first = labnode() | {"uid": [7], "label": "First"}
    first["config"] = {"0": {"topic": ["fictitious", "list"]}, "1": {"topic": ["fictitious", "list"]}}
    second = labnode() | {"_id": UUID("00000000-0000-4000-8000-0000000000c2"), "uid": [7], "label": "Second"}
    second["config"] = {"16": {"topic": ["fictitious", "list"]}}
    await store(mongodb_database, "LabnodeSensor", first, second)

    with pytest.raises(MigrationError) as error:
        await migrate(mongodb_client, mongodb_database, owner=OWNER)

    second_name = "'Second' (00000000-0000-4000-8000-0000000000c2) in LabnodeSensor"
    assert problems(error, "forward")[1:] == [
        f"  - Two channels of the sensor 'First' ({LABNODE_ID}) in LabnodeSensor share the topic"
        " \"['fictitious', 'list']\".",
        f"  - The enabled sensors 'First' ({LABNODE_ID}) in LabnodeSensor, {second_name} share the topic"
        " \"['fictitious', 'list']\".",
        f"  - The sensors 'First' ({LABNODE_ID}) in LabnodeSensor, {second_name} share the uid of a labnode sensor"
        " '[7]'.",
    ]
