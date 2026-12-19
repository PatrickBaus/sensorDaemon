"""
The models of the shared `Sensor` collection: one document per sensor, of every type, with one entry per channel in
`channels`. They replace the collections TinkerforgeSensor, LabnodeSensor and GenericSensor, see the models in
`models.py`, once the configuration database has been migrated.

The sensor models are generic in the type of their channels, so that another program can store more settings per
channel in the same document, without redefining the sensor types. E.g. a web interface, that stores how long the data
of a channel is kept:

    class StoredChannel(Channel):
        retention_days: int = 30

    class StoredTinkerforgeChannel(TinkerforgeChannel, StoredChannel): ...

    StoredSensor, STORED_SENSOR_ADAPTER = sensor_union(
        tinkerforge=StoredTinkerforgeChannel, labnode=StoredLabnodeChannel, generic=StoredChannel
    )

Notes for the programs sharing the documents:

* The daemon validates the documents with the default models (`Sensor`, `SENSOR_ADAPTER`) and ignores the fields it
  does not know, e.g. the settings of the web interface. A change of those fields only must therefore not reconfigure a
  sensor in the daemon.
* Migrations must update the fields they change with `$set` (and `$unset`), and never replace whole documents, so that
  the fields of the other programs survive.
* The documents are stored with their id as `_id`: dump them with `model_dump(by_alias=True)` for the database. They
  can be validated from the database (`_id`) and from Python (`id`).
"""

from functools import reduce
from operator import or_
from typing import Annotated, Any, Generic, Literal, TypeAlias, TypeVar
from uuid import UUID, uuid4

from pydantic import (  # pylint: disable=no-name-in-module  # <-- BaseModel
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    field_validator,
)

from .models import DeviceDocument, FunctionCall


class Channel(BaseModel):
    """
    A channel of a sensor: one of the readings of the sensor, published on its own topic. `sid` is the number of the
    reading, e.g. the index of a value read from a generic sensor.
    """

    # pylint: disable=too-few-public-methods
    sid: int = Field(ge=0)
    topic: str = Field(min_length=1)
    unit: str = ""  # Empty, e.g. for a dimensionless PID output
    description: str = ""


class TinkerforgeChannel(Channel):
    """A channel of a sensor made by Tinkerforge GmbH."""

    # pylint: disable=too-few-public-methods
    # The callback period in s. The devices store it as uint32 in ms.
    interval: float = Field(ge=0, le=(2**32 - 1) / 1000)
    trigger_only_on_change: bool | None = True


class LabnodeChannel(Channel):
    """A channel of a LabNode."""

    # pylint: disable=too-few-public-methods
    interval: int = Field(ge=0, le=2**32 - 1)
    timeout: float | None = Field(ge=0)


ChannelT = TypeVar("ChannelT", bound=Channel)


class SensorBase(DeviceDocument, Generic[ChannelT]):
    """
    The fields of every sensor of the shared `Sensor` collection. The sid and the topic of each channel must be unique
    within a sensor. A unique index of the collection makes the topics of the enabled sensors unique across all sensors,
    but MongoDB does not compare the entries of an array within one document.
    """

    # The id is stored as the _id of the document. It can be set by either name.
    model_config = ConfigDict(validate_by_name=True, validate_by_alias=True)

    id: UUID = Field(default_factory=uuid4, alias="_id")
    channels: list[ChannelT] = []

    @field_validator("channels")
    @classmethod
    def validate_unique_channels(cls, channels: list[ChannelT]) -> list[ChannelT]:
        """Make sure, that no two channels of the sensor share a sid or a topic."""
        for name in ("sid", "topic"):
            seen: set[Any] = set()
            for channel in channels:
                value = getattr(channel, name)
                if value in seen:
                    raise ValueError(f"Two channels share the {name} {value!r}. It must be unique within a sensor.")
                seen.add(value)
        return channels


class TinkerforgeSensor(SensorBase[ChannelT], Generic[ChannelT]):
    """A sensor made by Tinkerforge GmbH, called a bricklet, identified by its uid."""

    # pylint: disable=too-few-public-methods
    type: Literal["tinkerforge"] = "tinkerforge"
    uid: int = Field(ge=0, le=2**32 - 1)  # The devices use a uint32 as their uid, base58 encoded for humans
    on_connect: list[FunctionCall] = []


class LabnodeSensor(SensorBase[ChannelT], Generic[ChannelT]):
    """A LabNode, identified by its serial number."""

    # pylint: disable=too-few-public-methods
    type: Literal["labnode"] = "labnode"
    uid: int = Field(ge=0, le=2**32 - 1)  # The serial number of the LabNode, a uint32
    on_connect: list[FunctionCall] = []


class GenericSensor(SensorBase[ChannelT], Generic[ChannelT]):
    """
    A sensor driven by a generic driver, e.g. a GPIB or SCPI device, connected to a host. Each value returned by
    `on_read` is published on the channel with the index of the value as its sid.
    """

    # pylint: disable=too-few-public-methods
    type: Literal["generic"] = "generic"
    host: UUID
    driver: str = Field(min_length=1)
    interval: float = Field(ge=0)
    on_connect: list[FunctionCall] = []
    on_read: FunctionCall
    on_after_read: list[FunctionCall] = []
    on_disconnect: list[FunctionCall] = []


def sensor_union(
    *, tinkerforge: type[TinkerforgeChannel], labnode: type[LabnodeChannel], generic: type[Channel]
) -> tuple[Any, TypeAdapter[Any]]:
    """
    Build the union of the sensor types with the given channel types, that tells the types apart by their `type`
    field.

    Parameters
    ----------
    tinkerforge: type of TinkerforgeChannel
        The channels of the Tinkerforge sensors
    labnode: type of LabnodeChannel
        The channels of the LabNodes
    generic: type of Channel
        The channels of the generic sensors

    Returns
    -------
    tuple
        The union, to be used as a type, e.g. of a field, and a TypeAdapter, that validates a document of any sensor
        type and returns the model of its type
    """
    members = (TinkerforgeSensor[tinkerforge], LabnodeSensor[labnode], GenericSensor[generic])  # type: ignore[valid-type]
    # Built at runtime from the channel types, so the type checker cannot follow it
    union: Any = Annotated[reduce(or_, members), Field(discriminator="type")]
    return union, TypeAdapter(union)


# The models of the daemon
Sensor: TypeAlias = Annotated[
    TinkerforgeSensor[TinkerforgeChannel] | LabnodeSensor[LabnodeChannel] | GenericSensor[Channel],
    Field(discriminator="type"),
]
SENSOR_ADAPTER: TypeAdapter[Sensor] = TypeAdapter(Sensor)
