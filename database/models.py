"""
This file contains all database data models that represent either sensor
hosts/nodes or sensors.

The fields, defaults and validators are defined by the plain pydantic models of the package `kraken_config_models`
(see models/ in this repository). The documents here add beanie and the settings of the collections. The order of the
base classes keeps the order of the fields, and therefore of the keys of model_dump(), the same as before the split.
"""

from uuid import UUID, uuid4

import kraken_config_models as config_models
import pymongo
from beanie import Document, PydanticObjectId
from kraken_config_models import CollectionMetadata, FunctionCall, HostBaseModel
from pydantic import Field

__all__ = [
    "BaseDocument",
    "DeviceDocument",
    "FunctionCall",
    "GenericSensorModel",
    "HostBaseModel",
    "LabnodeSensorConfigModel",
    "LabnodeSensorModel",
    "SensorHostModel",
    "TimeStampedDocument",
    "TinkerforgeSensorConfigModel",
    "TinkerforgeSensorModel",
]


def _unique_indexes(collection: CollectionMetadata) -> list[pymongo.IndexModel]:
    """Return the unique index of a collection."""
    keys = [(field, pymongo.ASCENDING) for field in collection.unique_fields]
    if collection.unique_filter is None:
        return [pymongo.IndexModel(keys, unique=True)]
    return [pymongo.IndexModel(keys, unique=True, partialFilterExpression=collection.unique_filter)]


class BaseDocument(config_models.BaseDocument, Document):  # pylint: disable=too-many-ancestors
    """The base model used by all database entries. It makes sure that the id is a universally/globally unique id"""

    # UUIDs instead of Beanie's default ObjectId; Beanie supports overriding the id type
    id: UUID = Field(default_factory=uuid4)  # type: ignore[assignment]


class TimeStampedDocument(BaseDocument, config_models.TimeStampedDocument):  # pylint: disable=too-many-ancestors
    """
    A base class that implements a minimal audit trail by recording the
    creation date and the date of the last change.
    """


class DeviceDocument(TimeStampedDocument, config_models.DeviceDocument):  # pylint: disable=too-many-ancestors
    """The database base model used by device drivers."""


class SensorHostModel(DeviceDocument, config_models.SensorHostModel):  # pylint: disable=too-many-ancestors
    """
    An ethernet connected sensor host (inherited from the HostBaseModel).
    """

    # pylint: disable=too-few-public-methods

    class Settings:
        """Defines the database 'table' name."""

        name = config_models.SENSOR_HOST.name
        indexes = _unique_indexes(config_models.SENSOR_HOST)


class TinkerforgeSensorConfigModel(config_models.TinkerforgeSensorConfigModel):
    """
    The configuration of a sensor made by Tinkerforge GmbH.
    """

    # pylint: disable=too-few-public-methods
    # Old configs may reference a unit document by its ObjectId
    unit: PydanticObjectId | str = ""  # type: ignore[assignment]


class TinkerforgeSensorModel(
    DeviceDocument, config_models.TinkerforgeSensorModel
):  # pylint: disable=too-many-ancestors
    """
    The configuration of a sensor node, which is called a stack by Tinkerforge.
    """

    # pylint: disable=too-few-public-methods
    config: dict[str, TinkerforgeSensorConfigModel]  # type: ignore[assignment]  # bson does not allow int keys

    class Settings:  # pylint: disable=too-few-public-methods
        """Sets the index used. Also defines the database 'table' name."""

        name = config_models.TINKERFORGE_SENSOR.name
        indexes = _unique_indexes(config_models.TINKERFORGE_SENSOR)


class LabnodeSensorConfigModel(config_models.LabnodeSensorConfigModel):
    """
    The configuration of a LabNode sensor.
    """

    # pylint: disable=too-few-public-methods
    # Old configs may reference a unit document by its ObjectId
    unit: PydanticObjectId | str = ""  # type: ignore[assignment]


class LabnodeSensorModel(DeviceDocument, config_models.LabnodeSensorModel):  # pylint: disable=too-many-ancestors
    """Labnode driver config"""

    config: dict[str, LabnodeSensorConfigModel]  # type: ignore[assignment]  # bson does not allow int keys

    class Settings:  # pylint: disable=too-few-public-methods
        """Sets the index used. Also defines the database 'table' name."""

        name = config_models.LABNODE_SENSOR.name
        indexes = _unique_indexes(config_models.LABNODE_SENSOR)


class GenericSensorModel(DeviceDocument, config_models.GenericSensorModel):  # pylint: disable=too-many-ancestors
    """Generic driver config. Used by the GPIB/SCPI devices."""

    class Settings:  # pylint: disable=too-few-public-methods
        """Sets the index used. Also defines the database 'table' name."""

        name = config_models.GENERIC_SENSOR.name
        indexes = _unique_indexes(config_models.GENERIC_SENSOR)
