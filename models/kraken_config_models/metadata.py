"""
The MongoDB collections of the configuration database, their documents and their unique indexes.

This is plain data, so that a program without pymongo knows them. The Kraken daemon creates the unique indexes of the
collections from it.
"""

from dataclasses import dataclass
from typing import Any

from .models import (
    GenericSensorModel,
    LabnodeSensorModel,
    SensorHostModel,
    TinkerforgeSensorModel,
)
from .sensors import SENSOR_ADAPTER


@dataclass(frozen=True)
class UniqueIndex:
    """
    A unique (ascending) index of a collection.

    Parameters
    ----------
    fields: tuple[str, ...]
        The fields of the index, e.g. ``("channels.topic",)`` for the topics of the channels of all documents
    filter: dict or None
        If set, the index only applies to the documents that match this filter (the ``partialFilterExpression`` of a
        partial index), e.g. ``{"enabled": True}``. None, if it applies to all documents.
    """

    fields: tuple[str, ...]
    filter: dict[str, Any] | None = None


@dataclass(frozen=True)
class CollectionMetadata:
    """
    A collection of the configuration database.

    Parameters
    ----------
    name: str
        The name of the MongoDB collection
    model: Any
        The model of the documents in the collection: a pydantic model, or a TypeAdapter of a union of models, if the
        collection holds documents of several types
    unique_fields: tuple[str, ...]
        The fields of the unique (ascending) index of a collection with one unique index. Empty, if the collection has
        no unique index apart from the one of the id, or if it is given by `unique_indexes`.
    unique_filter: dict or None
        If set, the unique index of `unique_fields` only applies to the documents that match this filter (the
        ``partialFilterExpression`` of a partial index), e.g. ``{"enabled": True}``. None, if it applies to all
        documents.
    unique_indexes: tuple[UniqueIndex, ...]
        All unique indexes of the collection, apart from the one of the id. The index of `unique_fields`, if any, is
        added as the first one.
    """

    name: str
    model: Any
    unique_fields: tuple[str, ...] = ()
    unique_filter: dict[str, Any] | None = None
    unique_indexes: tuple[UniqueIndex, ...] = ()

    def __post_init__(self) -> None:
        if self.unique_fields:
            # A frozen dataclass can only be changed through object.__setattr__ while it is being created
            object.__setattr__(
                self, "unique_indexes", (UniqueIndex(self.unique_fields, self.unique_filter), *self.unique_indexes)
            )


# Only one enabled host may use a hostname and port. A disabled host may keep them: a hostname may move to another
# device, which gets a new host config.
SENSOR_HOST = CollectionMetadata(
    name="SensorHost", model=SensorHostModel, unique_fields=("hostname", "port"), unique_filter={"enabled": True}
)

# The shared collection of all sensors, see sensors.py. It replaced TinkerforgeSensor, LabnodeSensor and GenericSensor
# with the migration `2026-12-21T001215Z_shared_sensor_collection`.
# * The topic of a channel is unique across all enabled sensors, of every type. A disabled sensor keeps its topics, e.g.
#   a broken sensor, that was replaced by a new one, which publishes on the same topics. The filter on the topics
#   leaves out the sensors without channels: MongoDB would index an empty array as one (missing) key, so that only one
#   sensor without channels could exist.
# * The uid of a Tinkerforge sensor and of a LabNode, and the host of a generic sensor, is unique, enabled or not, as in
#   the collections before. The daemon looks the configs up by them.
SENSOR = CollectionMetadata(
    name="Sensor",
    model=SENSOR_ADAPTER,
    unique_indexes=(
        UniqueIndex(("channels.topic",), {"enabled": True, "channels.topic": {"$exists": True}}),
        UniqueIndex(("uid",), {"type": "tinkerforge"}),
        UniqueIndex(("uid",), {"type": "labnode"}),
        UniqueIndex(("host",), {"type": "generic"}),
    ),
)

# The collections of the configuration database, whose unique indexes the daemon creates
COLLECTIONS: tuple[CollectionMetadata, ...] = (SENSOR_HOST, SENSOR)

# The collections of the sensors before the migration to the shared collection `Sensor`. They are no longer read by the
# daemon, and dropped by the migration. They are kept for the programs, that still read the old schema, and will be
# removed with the old models in models.py.
TINKERFORGE_SENSOR = CollectionMetadata(name="TinkerforgeSensor", model=TinkerforgeSensorModel, unique_fields=("uid",))
LABNODE_SENSOR = CollectionMetadata(name="LabnodeSensor", model=LabnodeSensorModel, unique_fields=("uid",))
GENERIC_SENSOR = CollectionMetadata(name="GenericSensor", model=GenericSensorModel, unique_fields=("host",))
