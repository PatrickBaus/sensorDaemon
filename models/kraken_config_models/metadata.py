"""
The MongoDB collections of the configuration database, their documents and their unique indexes.

This is plain data, so that a program without pymongo or beanie knows them. The Kraken daemon builds the settings of its
beanie documents from it.
"""

from dataclasses import dataclass

from .models import (
    DeviceDocument,
    GenericSensorModel,
    LabnodeSensorModel,
    SensorHostModel,
    TinkerforgeSensorModel,
)


@dataclass(frozen=True)
class CollectionMetadata:
    """
    A collection of the configuration database.

    Parameters
    ----------
    name: str
        The name of the MongoDB collection
    model: type[DeviceDocument]
        The model of the documents in the collection
    unique_fields: tuple[str, ...]
        The fields of the unique (ascending) index of the collection. Empty, if the collection has no unique index
        apart from the one of the id.
    """

    name: str
    model: type[DeviceDocument]
    unique_fields: tuple[str, ...] = ()


# The daemon has never created a unique index on (hostname, port) for the hosts
SENSOR_HOST = CollectionMetadata(name="SensorHost", model=SensorHostModel)
TINKERFORGE_SENSOR = CollectionMetadata(name="TinkerforgeSensor", model=TinkerforgeSensorModel, unique_fields=("uid",))
LABNODE_SENSOR = CollectionMetadata(name="LabnodeSensor", model=LabnodeSensorModel, unique_fields=("uid",))
GENERIC_SENSOR = CollectionMetadata(name="GenericSensor", model=GenericSensorModel, unique_fields=("host",))

COLLECTIONS: tuple[CollectionMetadata, ...] = (SENSOR_HOST, TINKERFORGE_SENSOR, LABNODE_SENSOR, GENERIC_SENSOR)
