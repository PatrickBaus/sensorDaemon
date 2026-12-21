"""
Move the sensor configs from the collections TinkerforgeSensor, LabnodeSensor and GenericSensor into the shared
collection Sensor, one document per sensor with a `type` and a list of `channels`.

The data stored by other programs is keyed by the id of a sensor and the sid of a channel, so both are kept:

* Each sensor keeps its `_id`.
* A config entry of a Tinkerforge sensor or a LabNode becomes the channel with its key as the sid, e.g. `config.1`
  becomes the channel with `sid: 1`. The channels are sorted by their sid.
* The top level `topic` and `unit` of a generic sensor become its channel with `sid: 0`.

The fields of other programs, e.g. the web interface, are kept: the unknown fields of a sensor stay in the sensor, the
unknown fields of a config entry move into its channel. The values are copied as they are and not validated: a config,
that is invalid, e.g. with an interval out of range, stays invalid, and the daemon ignores it, as before. Only the
values, that the old schema allowed, but the new one does not, are converted, so that a valid config stays valid:

* A unit stored as the ObjectId of a unit document, by older configs, becomes "" (no unit). Each one is logged.
* A description of a config entry stored as null becomes "", because a channel has a description.
* Empty entries (null) of the lists of function calls are dropped.
* A missing `enabled` is set to `true`, its default, so that the unique index of the topics of the enabled sensors
  covers the sensor, which the daemon runs.

Before anything is written, the migration checks, what it needs to build the new documents and their unique indexes:
the config of a Tinkerforge sensor or LabNode must be a mapping of sids (integers written with the digits 0-9 and an
optional minus sign, e.g. "0", "16", "-11" or "01", which is the sid 1) to mappings, no two channels of a sensor may
share a sid or a topic, an old document must not have the fields `type` or `channels`, and no id may be used in two
collections. The unique indexes of the shared
collection refuse topics shared by enabled sensors, uids shared by two sensors of the same type and hosts shared by two
generic sensors. If any problem is found, the migration fails with the list of all of them, and nothing is changed.

A document already in Sensor is a leftover of a rollback, whose `after_backward()` did not finish, if a sensor with its
id is in the old collections. It is replaced by the converted config of the old collections, which the programs edited
since the rollback. Any other document in Sensor stops the migration, because it was not written by this migration.

The old collections are dropped after the commit, once each of their documents is in Sensor. The rollback does the
reverse. It refuses a generic sensor, that has a channel other than sid 0 or settings in its channel, which the old
schema has no place for, instead of dropping them.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import logging
import re
from collections import defaultdict
from typing import Any

from bson import ObjectId

from errors import MigrationError

# Shipped disabled: enabled together with the daemon's switch to the collection Sensor
ENABLED = False

SENSOR_COLLECTION = "Sensor"
# A key of the config of a Tinkerforge sensor or LabNode: its sid, an integer, which may be negative
SID_KEY = re.compile(r"-?[0-9]+")
# The collections of the old schema by the type of their sensors
OLD_COLLECTIONS = {"tinkerforge": "TinkerforgeSensor", "labnode": "LabnodeSensor", "generic": "GenericSensor"}
# The lists of function calls, that may contain empty entries in the old schema
FUNCTION_LISTS = ("on_connect", "on_after_read", "on_disconnect")
# The fields of a generic sensor of the old schema, that make up its channel
GENERIC_CHANNEL_FIELDS = ("topic", "unit")
# The fields of a sensor in the shared collection, that are moved back to the fields of the old schema
SENSOR_FIELDS = ("type", "channels")


def _name(document: dict[str, Any], collection: str) -> str:
    """Name a sensor in a message: its label, its id and its collection."""
    return f"{document.get('label')!r} ({document.get('_id')}) in {collection}"


def _channel(sid: int, entry: dict[str, Any], name: str, warnings: list[str]) -> dict[str, Any]:
    """Convert a config entry of the old schema to a channel. Its unknown fields are kept."""
    channel = {"sid": sid, **entry}
    if isinstance(channel.get("unit"), ObjectId):
        warnings.append(
            f"The unit of the sensor {name}, sid {sid}, was stored as the id {channel['unit']} of a unit document. It"
            " is empty now. Set it again in the sensor config."
        )
        channel["unit"] = ""
    if "description" in channel and channel["description"] is None:
        channel["description"] = ""
    return channel


def _hashable(value: Any) -> Any:
    """The value, or its representation, if it cannot be hashed, e.g. a list, to compare it."""
    try:
        hash(value)
    except TypeError:
        return repr(value)
    return value


def _duplicates(channels: list[dict[str, Any]], name: str) -> list[str]:
    """Return the problems of the channels of a sensor, that share a sid or a topic."""
    problems = []
    for field in ("sid", "topic"):
        values = [_hashable(channel[field]) for channel in channels if field in channel]
        for value in sorted({value for value in values if values.count(value) > 1}, key=repr):
            problems.append(f"Two channels of the sensor {name} share the {field} {value!r}.")
    return problems


def _convert(sensor_type: str, document: dict[str, Any], warnings: list[str]) -> tuple[dict[str, Any], list[str]]:
    """
    Convert a sensor of the old schema to a document of the shared collection. The values are not validated.

    Returns
    -------
    tuple of dict and list of str
        The document and the reasons, why it cannot be converted. The document is incomplete, if there are any.
    """
    name = _name(document, OLD_COLLECTIONS[sensor_type])
    problems = [
        f"The sensor {name} has the field {field!r}, which the shared collection uses for its own purpose."
        for field in SENSOR_FIELDS
        if field in document
    ]
    moved = GENERIC_CHANNEL_FIELDS if sensor_type == "generic" else ("config",)
    sensor = {"_id": document["_id"], "type": sensor_type}
    sensor |= {key: value for key, value in document.items() if key not in moved}
    sensor.setdefault("enabled", True)
    for key in FUNCTION_LISTS:
        if isinstance(sensor.get(key), list):
            sensor[key] = [function for function in sensor[key] if function is not None]

    if sensor_type == "generic":
        # Channel 0 gets the topic and the unit, that the sensor has. A missing topic is not a problem of the
        # structure: the channel is built without it, which the daemon ignores, like the config before.
        entry = {key: document[key] for key in GENERIC_CHANNEL_FIELDS if key in document}
        sensor["channels"] = [_channel(0, entry, name, warnings)]
        return sensor, problems

    config = document.get("config", {})
    if not isinstance(config, dict):
        sensor["channels"] = []
        return sensor, [*problems, f"The config of the sensor {name} is not a mapping of sids to channels."]
    channels = []
    for key, entry in config.items():
        if SID_KEY.fullmatch(key) is None:
            problems.append(f"The sensor {name} has the config key {key!r}, which is not a sid (an integer).")
        elif not isinstance(entry, dict):
            problems.append(f"The config entry {key!r} of the sensor {name} is not a mapping.")
        else:
            channels.append(_channel(int(key), entry, name, warnings))
    sensor["channels"] = sorted(channels, key=lambda channel: channel["sid"])
    return sensor, problems + _duplicates(channels, name)


def _conflicts(sensors: list[tuple[dict[str, Any], str]]) -> list[str]:
    """
    Find the conflicts of the sensors, that the unique indexes of the shared collection refuse, with the values as they
    are stored. The index of the topics applies to the sensors, whose `enabled` is true, those of the uids and the hosts
    to all sensors.

    Parameters
    ----------
    sensors: list of tuple of dict and str
        The converted documents and their names

    Returns
    -------
    list of str
        The conflicts
    """
    shared: dict[tuple[str, Any], list[str]] = defaultdict(list)
    for sensor, name in sensors:
        shared[("id", sensor["_id"])].append(name)
        if sensor["enabled"] is True:
            # Two channels of the same sensor are a problem of the sensor, see _duplicates()
            for topic in {_hashable(channel["topic"]) for channel in sensor["channels"] if "topic" in channel}:
                shared[("topic", topic)].append(name)
        if sensor["type"] == "generic":
            shared[("host", _hashable(sensor.get("host")))].append(name)
        else:
            shared[(f"uid of a {sensor['type']} sensor", _hashable(sensor.get("uid")))].append(name)
    descriptions = {"id": "The sensors {} share the id {}.", "topic": "The enabled sensors {} share the topic {!r}."}
    return [
        descriptions.get(kind, f"The sensors {{}} share the {kind} {{!r}}.").format(", ".join(names), value)
        for (kind, value), names in shared.items()
        if len(names) > 1
    ]


async def _remove_leftovers(database: Any, session: Any, collection: str, ids: set[Any], source: str) -> list[str]:
    """
    Delete the documents of the collection, that are to be written again from `source` with an id in `ids`, because
    they were left behind by a migration, whose step after the commit did not finish. Any other document is a problem.

    Returns
    -------
    list of str
        The problems
    """
    leftovers = []
    problems = []
    async for document in database[collection].find({}, session=session):
        if document["_id"] in ids:
            leftovers.append(document["_id"])
        else:
            problems.append(
                f"The collection {collection} already contains the sensor {_name(document, collection)}, which is not"
                f" in {source}. Delete it or the whole collection, if it is a leftover, or move it to {source}."
            )
    if leftovers:
        logging.getLogger(__name__).warning(
            "Replacing %d sensor(s) left in the collection %s by an earlier migration.", len(leftovers), collection
        )
        await database[collection].delete_many({"_id": {"$in": leftovers}}, session=session)
    return problems


def _fail(problems: list[str], action: str) -> None:
    """Raise an error, that lists the problems, if there are any."""
    if problems:
        raise MigrationError(
            f"Cannot {action}, nothing was changed. Fix these sensor configs first:\n"
            + "\n".join(f"  - {problem}" for problem in problems)
        )


async def forward(database: Any, session: Any) -> None:
    """Copy the sensors of the old collections to the shared collection Sensor."""
    sensors: list[tuple[dict[str, Any], str]] = []
    problems: list[str] = []
    warnings: list[str] = []
    for sensor_type, collection in OLD_COLLECTIONS.items():
        async for document in database[collection].find({}, session=session):
            sensor, conversion_problems = _convert(sensor_type, document, warnings)
            problems += conversion_problems
            sensors.append((sensor, _name(document, collection)))
    problems += _conflicts(sensors)
    problems += await _remove_leftovers(
        database, session, SENSOR_COLLECTION, {sensor["_id"] for sensor, _ in sensors}, "the old collections"
    )
    # Logged before the problems are raised, so that a dry run shows every unit, that is lost
    for warning in warnings:
        logging.getLogger(__name__).warning(warning)
    _fail(problems, "move the sensor configs to the collection Sensor")

    if sensors:
        await database[SENSOR_COLLECTION].insert_many([sensor for sensor, _ in sensors], session=session)


def _revert(sensor: dict[str, Any]) -> tuple[str | None, dict[str, Any], list[str]]:
    """
    Convert a sensor of the shared collection back to a document of the old schema.

    Returns
    -------
    tuple of str or None, dict and list of str
        The type of the sensor, the document and the reasons, why it cannot be converted
    """
    sensor_type = sensor.get("type")
    name = _name(sensor, SENSOR_COLLECTION)
    if sensor_type not in OLD_COLLECTIONS:
        return None, {}, [f"The sensor {name} has the unknown type {sensor_type!r}."]
    channels = sensor.get("channels", [])
    if not isinstance(channels, list) or not all(
        isinstance(channel, dict) and isinstance(channel.get("sid"), int) for channel in channels
    ):
        return None, {}, [f"The channels of the sensor {name} are not a list of channels with a sid."]
    moved = GENERIC_CHANNEL_FIELDS if sensor_type == "generic" else ("config",)
    problems = [
        f"The sensor {name} has the field {field!r}, which the old schema uses for its own purpose."
        for field in moved
        if field in sensor
    ]
    document = {key: value for key, value in sensor.items() if key not in SENSOR_FIELDS}
    if sensor_type != "generic":
        document["config"] = {
            str(channel["sid"]): {key: value for key, value in channel.items() if key != "sid"} for channel in channels
        }
        return sensor_type, document, problems

    if [channel["sid"] for channel in channels] != [0]:
        problems.append(
            f"The generic sensor {name} has the channels {[channel['sid'] for channel in channels]}. The old schema"
            " only has a place for the channel 0. Delete the other channels to roll back."
        )
        return sensor_type, document, problems
    channel = {key: value for key, value in channels[0].items() if key != "sid"}
    if channel.get("description") == "":
        del channel["description"]
    unplaced = sorted(set(channel) - set(GENERIC_CHANNEL_FIELDS))
    if unplaced:
        problems.append(
            f"The channel 0 of the generic sensor {name} has the fields {unplaced}, which the old schema has no place"
            " for. Remove them to roll back."
        )
    document |= channel
    return sensor_type, document, problems


async def backward(database: Any, session: Any) -> None:
    """Copy the sensors of the shared collection Sensor back to the old collections."""
    documents: dict[str, list[dict[str, Any]]] = defaultdict(list)
    problems: list[str] = []
    async for sensor in database[SENSOR_COLLECTION].find({}, session=session):
        sensor_type, document, revert_problems = _revert(sensor)
        problems += revert_problems
        if sensor_type is not None:
            documents[sensor_type].append(document)
    ids = {document["_id"] for type_documents in documents.values() for document in type_documents}
    for collection in OLD_COLLECTIONS.values():
        problems += await _remove_leftovers(database, session, collection, ids, f"the collection {SENSOR_COLLECTION}")
    _fail(problems, "move the sensor configs back to the old collections")

    for sensor_type, type_documents in documents.items():
        await database[OLD_COLLECTIONS[sensor_type]].insert_many(type_documents, session=session)


async def _drop_if_moved(database: Any, collection: str, targets: list[str]) -> None:
    """
    Drop the collection, if each of its documents is in one of the targets. Otherwise keep it and log the documents,
    that are not, e.g. because an old version of a program wrote them after the migration.
    """
    missing = set(await database[collection].distinct("_id"))
    for target in targets:
        missing -= set(await database[target].distinct("_id", {"_id": {"$in": list(missing)}}))
    if missing:
        logging.getLogger(__name__).error(
            "Keeping the collection %s, because it contains sensors, that are not in %s: %s. They were probably written"
            " by an old version of a program after the migration. Move them or delete the collection.",
            collection,
            ", ".join(targets),
            ", ".join(sorted(str(uuid) for uuid in missing)),
        )
        return
    await database.drop_collection(collection)


async def after_forward(database: Any) -> None:
    """Drop the old collections, once their sensors are in the shared collection. It is safe to run again."""
    for collection in OLD_COLLECTIONS.values():
        await _drop_if_moved(database, collection, [SENSOR_COLLECTION])


async def after_backward(database: Any) -> None:
    """Drop the shared collection, once its sensors are in the old collections."""
    await _drop_if_moved(database, SENSOR_COLLECTION, list(OLD_COLLECTIONS.values()))
