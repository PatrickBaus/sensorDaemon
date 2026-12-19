"""
The data models of the configuration database of Kraken: the sensor hosts/nodes and the sensors.

These are plain pydantic models. The Kraken daemon turns them into beanie documents in `database/models.py`, other
programs, e.g. a web interface, can validate the documents with them without installing beanie, motor or pymongo.
"""

from datetime import UTC, datetime
from typing import Annotated, Self
from uuid import UUID, uuid4

from pydantic import (  # pylint: disable=no-name-in-module  # <-- BaseModel
    BaseModel,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)


class FunctionCall(BaseModel):
    """
    Abstracted function call that can be called on a sensor.
    """

    # pylint: disable=too-few-public-methods
    function: str = Field(min_length=1)
    args: list | None = []
    kwargs: dict | None = {}
    timeout: float | None = Field(ge=0)

    def execute(self, sensor) -> None:
        """
        Execute the function call on a sensor object.
        Parameters
        ----------
        sensor: TinkerforgeSensorModel
            A sensor that implements the function
        """
        assert self.args is not None
        assert self.kwargs is not None
        getattr(sensor, self.function)(*self.args, **self.kwargs)


class HostBaseModel(BaseModel):
    """
    The base model all network hosts must implement.
    """

    # pylint: disable=too-few-public-methods
    # Surrounding whitespace is stripped, so that " 192.0.2.1 " is stored, and found as a duplicate, as "192.0.2.1". A
    # hostname must not be empty.
    hostname: int | Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    port: int = Field(ge=1, le=65535)
    pad: int | None = Field(ge=0, le=30)
    sad: int | None = None  # Validator below
    driver: str = Field(min_length=1)
    node_id: UUID | None = UUID("{00000000-0000-0000-0000-000000000000}")
    reconnect_interval: float | None = Field(ge=0)
    # Only used by Tinkerforge hosts: the time in seconds between two enumerations of the devices of the host. It is
    # optional, so that the host configs, that do not have it, are still valid. None selects the default of the driver.
    enumeration_interval: float | None = Field(default=None, gt=0)

    @field_validator("sad")
    def validate_sad(cls, field_value):
        """Make sure that the secondary address is either 0 or between 96 and 126. 0 means disabled."""
        if field_value is None or field_value == 0 or 0x60 <= field_value <= 0x7E:
            # TODO: Move to UnionDoc
            return field_value
        raise ValueError("Invalid secondary address. Address must either be 0 or in the range (0x60, 0x7E)")


class BaseDocument(BaseModel):
    """The base model used by all database entries. It makes sure that the id is a universally/globally unique id"""

    # UUIDs instead of the ObjectIds MongoDB uses by default. The id is stored as the _id of the document.
    id: UUID = Field(default_factory=uuid4)


class TimeStampedDocument(BaseDocument):
    """
    A base class that implements a minimal audit trail by recording the
    creation date and the date of the last change.
    """

    # pylint: disable=too-few-public-methods
    date_created: datetime = Field(default_factory=lambda: datetime.now(UTC))
    # A new document has not been modified yet, so both dates are the same instant. Two calls of datetime.now() would
    # differ by a few microseconds. The factory gets the validated fields declared before date_modified.
    date_modified: datetime = Field(default_factory=lambda data: data["date_created"])


class DeviceDocument(TimeStampedDocument):
    """The database base model used by device drivers."""

    enabled: bool = True
    label: str | None
    description: str | None = ""


class SensorHostModel(DeviceDocument, HostBaseModel):
    """
    An ethernet connected sensor host (inherited from the HostBaseModel).
    """

    # pylint: disable=too-few-public-methods


class TinkerforgeSensorConfigModel(BaseModel):
    """
    The configuration of a sensor made by Tinkerforge GmbH.
    """

    # pylint: disable=too-few-public-methods
    # The callback period in s. The devices store it as uint32 in ms.
    interval: float = Field(ge=0, le=(2**32 - 1) / 1000)
    trigger_only_on_change: bool | None = True
    description: str | None = ""
    topic: str = Field(min_length=1)
    unit: str = ""  # Empty, e.g. for a dimensionless PID output


class TinkerforgeSensorModel(DeviceDocument):
    """
    The configuration of a sensor node, which is called a stack by Tinkerforge.
    """

    # pylint: disable=too-few-public-methods
    uid: int
    config: dict[str, TinkerforgeSensorConfigModel]  # bson does not allow int keys
    on_connect: list[FunctionCall] | list[None] = []


class LabnodeSensorConfigModel(BaseModel):
    """
    The configuration of a LabNode sensor.
    """

    # pylint: disable=too-few-public-methods
    interval: int = Field(ge=0, le=2**32 - 1)
    description: str | None = ""
    topic: str = Field(min_length=1)
    unit: str = ""  # Empty, e.g. for a dimensionless PID output
    timeout: float | None = Field(ge=0)


class LabnodeSensorModel(DeviceDocument):
    """Labnode driver config"""

    uid: int
    config: dict[str, LabnodeSensorConfigModel]  # bson does not allow int keys
    on_connect: list[FunctionCall] | list[None] = []


class GenericSensorConfigModel(BaseModel):
    """
    The configuration of a further reading of a generic sensor: its own topic and unit.
    """

    # pylint: disable=too-few-public-methods
    description: str | None = ""
    topic: str = Field(min_length=1)
    unit: str = ""  # Empty, e.g. for a dimensionless value


class GenericSensorModel(DeviceDocument):
    """
    Generic driver config. Used by the GPIB/SCPI devices.

    A read of a generic sensor may return several readings, e.g. the channels of a wavemeter. The readings are numbered
    by their position in the reply, which is their sid. The first reading (sid 0) is published to `topic` with `unit`.
    Each further reading needs an entry in `config`, keyed by its sid as a str like the configs of the Tinkerforge and
    LabNode sensors, with its own topic and unit. Readings without a topic are not published. All topics of a sensor
    must differ, so that each reading is a channel of its own.
    """

    host: UUID
    driver: str = Field(min_length=1)
    interval: float = Field(ge=0)
    on_connect: list[FunctionCall] | list[None] = []
    on_read: FunctionCall
    on_after_read: list[FunctionCall] | list[None]
    on_disconnect: list[FunctionCall] | list[None] = []
    topic: str = Field(min_length=1)  # The topic of the first reading (sid 0)
    unit: str = ""  # The unit of the first reading (sid 0)
    # The further readings by their sid (1, 2, ...). Optional, so that the configs of the sensors, that return a single
    # reading, are still valid. bson does not allow int keys.
    config: dict[str, GenericSensorConfigModel] = {}

    @field_validator("config")
    @classmethod
    def validate_sids(cls, config: dict[str, GenericSensorConfigModel]) -> dict[str, GenericSensorConfigModel]:
        """The keys are the sids of the further readings: positive integers in their canonical decimal form."""
        for sid in config:
            if not (sid.isascii() and sid.isdecimal()) or str(int(sid)) != sid:
                raise ValueError(f"Invalid sid {sid!r}. The sids of the readings are integers, e.g. '1'.")
            if sid == "0":
                raise ValueError("The first reading (sid 0) is configured by 'topic' and 'unit', not in 'config'.")
        return config

    @model_validator(mode="after")
    def validate_unique_topics(self) -> Self:
        """Each reading is published to a topic of its own."""
        sids_by_topic: dict[str, list[str]] = {self.topic: ["0"]}
        for sid, channel in self.config.items():
            sids_by_topic.setdefault(channel.topic, []).append(sid)
        duplicates = {topic: sids for topic, sids in sids_by_topic.items() if len(sids) > 1}
        if duplicates:
            details = ", ".join(f"{topic!r} (sids {', '.join(sids)})" for topic, sids in duplicates.items())
            raise ValueError(f"Each reading needs a topic of its own. Topics used more than once: {details}")
        return self
