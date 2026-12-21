"""
This file contains all database data models that represent either sensor
hosts/nodes or sensors.

The fields, defaults and validators are defined by the plain pydantic models of the package `kraken_config_models`
(see models/ in this repository). The documents here add the id stored as the `_id` of a MongoDB document, the
collection of each document and the units of old configs, that are stored as an ObjectId. The order of the base classes
keeps the order of the fields, and therefore of the keys of model_dump(), the same as before the split.
"""

from typing import Annotated, Any, ClassVar
from uuid import UUID, uuid4

import kraken_config_models as config_models
from bson import ObjectId
from kraken_config_models import CollectionMetadata, FunctionCall, HostBaseModel
from pydantic import BeforeValidator, ConfigDict, Field

__all__ = [
    "BaseDocument",
    "DeviceDocument",
    "FunctionCall",
    "GenericSensorModel",
    "HostBaseModel",
    "LabnodeSensorConfigModel",
    "LabnodeSensorModel",
    "ObjectIdStr",
    "SensorHostModel",
    "TimeStampedDocument",
    "TinkerforgeSensorConfigModel",
    "TinkerforgeSensorModel",
]


def _object_id_to_str(value: Any) -> Any:
    """Convert an ObjectId to its hex string, the way the drivers publish it. Other values are validated as a str."""
    return str(value) if isinstance(value, ObjectId) else value


# A str, that may be stored as an ObjectId. Old configs reference a unit document by its ObjectId instead of naming the
# unit.
ObjectIdStr = Annotated[str, BeforeValidator(_object_id_to_str)]


class BaseDocument(config_models.BaseDocument):
    """
    The base model used by all database entries. It makes sure that the id is a universally/globally unique id. The
    id is stored as the `_id` of the MongoDB document, model_dump() keeps the key `id`.
    """

    # The id can be set by either name: by `_id` from the database, by `id` in the code
    model_config = ConfigDict(validate_by_name=True, validate_by_alias=True)

    # The collection of the documents of a model, that is stored in the database
    collection: ClassVar[CollectionMetadata]

    id: UUID = Field(default_factory=uuid4, alias="_id")


class TimeStampedDocument(BaseDocument, config_models.TimeStampedDocument):
    """
    A base class that implements a minimal audit trail by recording the
    creation date and the date of the last change.
    """


class DeviceDocument(TimeStampedDocument, config_models.DeviceDocument):
    """The database base model used by device drivers."""


class SensorHostModel(DeviceDocument, config_models.SensorHostModel):  # pylint: disable=too-many-ancestors
    """
    An ethernet connected sensor host (inherited from the HostBaseModel).
    """

    collection = config_models.SENSOR_HOST


class TinkerforgeSensorConfigModel(config_models.TinkerforgeSensorConfigModel):
    """
    The configuration of a sensor made by Tinkerforge GmbH.
    """

    unit: ObjectIdStr = ""


class TinkerforgeSensorModel(
    DeviceDocument, config_models.TinkerforgeSensorModel
):  # pylint: disable=too-many-ancestors
    """
    The configuration of a sensor node, which is called a stack by Tinkerforge.
    """

    collection = config_models.TINKERFORGE_SENSOR

    config: dict[str, TinkerforgeSensorConfigModel]  # type: ignore[assignment]  # bson does not allow int keys


class LabnodeSensorConfigModel(config_models.LabnodeSensorConfigModel):
    """
    The configuration of a LabNode sensor.
    """

    unit: ObjectIdStr = ""


class LabnodeSensorModel(DeviceDocument, config_models.LabnodeSensorModel):  # pylint: disable=too-many-ancestors
    """Labnode driver config"""

    collection = config_models.LABNODE_SENSOR

    config: dict[str, LabnodeSensorConfigModel]  # type: ignore[assignment]  # bson does not allow int keys


class GenericSensorModel(DeviceDocument, config_models.GenericSensorModel):  # pylint: disable=too-many-ancestors
    """Generic driver config. Used by the GPIB/SCPI devices."""

    collection = config_models.GENERIC_SENSOR
