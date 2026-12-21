"""
The data models of the configuration database of Kraken: the sensor hosts/nodes and the sensors.

These are plain pydantic models. The Kraken daemon adds the `_id` and the collection of the hosts to them in
`database/models.py`, other programs, e.g. a web interface, can validate the documents with them without installing
pymongo.

The sensor models of this module (`TinkerforgeSensorModel`, `LabnodeSensorModel`, `GenericSensorModel` and their config
models) describe the collections TinkerforgeSensor, LabnodeSensor and GenericSensor of the schema before the migration
`2026-12-21T001215Z_shared_sensor_collection`. The daemon no longer reads them, see `sensors.py` for the shared
collection `Sensor`, that replaced them. They are kept for the programs, that still read the old schema, and will be
removed in a later release.
"""

from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID, uuid4

from pydantic import (  # pylint: disable=no-name-in-module  # <-- BaseModel
    BaseModel,
    Field,
    FiniteFloat,
    StringConstraints,
    field_validator,
)

# The float fields are FiniteFloat: neither infinity nor NaN are valid times, and `Field(ge=0)` alone accepts +inf.
# JSON has no such numbers either, so a program, that serializes a document containing one, creates invalid JSON.


class FunctionCall(BaseModel):
    """
    Abstracted function call that can be called on a sensor.
    """

    # pylint: disable=too-few-public-methods
    function: str = Field(min_length=1)
    args: list | None = []
    # The keys are passed as keyword arguments, so they must be names that Python accepts as such
    kwargs: dict | None = {}
    timeout: FiniteFloat | None = Field(ge=0)

    @field_validator("kwargs")
    @classmethod
    def validate_kwargs(cls, field_value: dict | None) -> dict | None:
        """Make sure that every key of the keyword arguments is a valid name of a Python argument."""
        for key in field_value or {}:
            if not isinstance(key, str) or not key.isidentifier():
                raise ValueError(f"Invalid name of a keyword argument: {key!r}. It must be a Python identifier.")
        return field_value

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
    reconnect_interval: FiniteFloat | None = Field(ge=0)
    # Only used by Tinkerforge hosts: the time in seconds between two enumerations of the devices of the host. It is
    # optional, so that the host configs, that do not have it, are still valid. None selects the default of the driver.
    enumeration_interval: FiniteFloat | None = Field(default=None, gt=0)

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
    interval: FiniteFloat = Field(ge=0, le=(2**32 - 1) / 1000)
    trigger_only_on_change: bool | None = True
    description: str | None = ""
    topic: str = Field(min_length=1)
    unit: str = ""  # Empty, e.g. for a dimensionless PID output


class TinkerforgeSensorModel(DeviceDocument):
    """
    The configuration of a sensor node, which is called a stack by Tinkerforge.
    """

    # pylint: disable=too-few-public-methods
    uid: int = Field(ge=0, le=2**32 - 1)  # The devices use a uint32 as their uid, base58 encoded for humans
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
    timeout: FiniteFloat | None = Field(ge=0)


class LabnodeSensorModel(DeviceDocument):
    """Labnode driver config"""

    uid: int = Field(ge=0, le=2**32 - 1)  # The serial number of the LabNode, a uint32
    config: dict[str, LabnodeSensorConfigModel]  # bson does not allow int keys
    on_connect: list[FunctionCall] | list[None] = []


class GenericSensorModel(DeviceDocument):
    """Generic driver config. Used by the GPIB/SCPI devices."""

    host: UUID
    driver: str = Field(min_length=1)
    interval: FiniteFloat = Field(ge=0)
    on_connect: list[FunctionCall] | list[None] = []
    on_read: FunctionCall
    on_after_read: list[FunctionCall] | list[None]
    on_disconnect: list[FunctionCall] | list[None] = []
    topic: str = Field(min_length=1)
    unit: str = ""
