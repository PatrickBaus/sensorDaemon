"""
This file contains the database data models of the documents, that the daemon reads with a model of its own: the sensor
hosts/nodes.

The fields, defaults and validators are defined by the plain pydantic models of the package `kraken_config_models`
(see models/ in this repository). The documents here add the id stored as the `_id` of a MongoDB document and the
collection of each document. The order of the base classes keeps the order of the fields, and therefore of the keys of
model_dump(), the same as before the split.

The sensors are stored in the shared collection `Sensor` and validated with the models of the package as they are, see
`kraken_config_models.sensors`.
"""

from typing import ClassVar
from uuid import UUID, uuid4

import kraken_config_models as config_models
from kraken_config_models import CollectionMetadata, FunctionCall, HostBaseModel
from pydantic import ConfigDict, Field

__all__ = [
    "BaseDocument",
    "DeviceDocument",
    "FunctionCall",
    "HostBaseModel",
    "SensorHostModel",
    "TimeStampedDocument",
]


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
