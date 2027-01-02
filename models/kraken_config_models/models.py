"""
The data models of the configuration database of Kraken: the sensor hosts/nodes and the sensors.

These are plain pydantic models. The Kraken daemon adds the `_id` and the collection of the hosts to them in
`database/models.py`, other programs, e.g. a web interface, can validate the documents with them without installing
pymongo.
"""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal, Self
from uuid import UUID, uuid4

from pydantic import (  # pylint: disable=no-name-in-module  # <-- BaseModel
    BaseModel,
    Field,
    FiniteFloat,
    StringConstraints,
    field_validator,
    model_validator,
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
        sensor: object
            A sensor that implements the function
        """
        assert self.args is not None
        assert self.kwargs is not None
        getattr(sensor, self.function)(*self.args, **self.kwargs)


NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
BoardIndex = Annotated[int, Field(ge=0)]

# The fields, that make up the address of a host, by its driver. A host must set all fields of its driver and none of
# the others. A Prologix controller is reached by its hostname and addresses its device on the GPIB bus, so it has both.
# The secondary GPIB address `sad` is optional, if there is a primary address `pad`.
HOST_ADDRESS_FIELDS: dict[str, tuple[str, ...]] = {
    "tinkerforge2": ("hostname", "port"),
    "labnode": ("hostname", "port"),
    "generic_ethernet2": ("hostname", "port"),
    "hislip": ("hostname", "port"),
    "vxi11": ("hostname",),
    "prologix_gpib2": ("hostname", "port", "pad"),
    "linux-gpib": ("board", "pad"),
}


class HostBaseModel(BaseModel):
    """
    The base model all hosts must implement. The driver decides, whether a host has a hostname and port, a GPIB address,
    or both, see `HOST_ADDRESS_FIELDS`. The address of a host with an unknown driver is not checked.
    """

    # pylint: disable=too-few-public-methods
    # Surrounding whitespace is stripped, so that " 192.0.2.1 " is stored, and found as a duplicate, as "192.0.2.1". A
    # hostname must not be empty.
    hostname: NonEmptyStr | None = None
    port: int | None = Field(default=None, ge=1, le=65535)
    # The GPIB board of the computer: its index, e.g. 0, or a name from the configuration of Linux-GPIB, e.g. "gpib0"
    board: BoardIndex | NonEmptyStr | None = None
    pad: int | None = Field(default=None, ge=0, le=30)
    sad: int = 0  # Validators below. 0 means disabled
    driver: str = Field(min_length=1)
    node_id: UUID | None = UUID("{00000000-0000-0000-0000-000000000000}")
    reconnect_interval: FiniteFloat | None = Field(ge=0)
    # Only used by hosts of SCPI instruments: what is added to each command, and what is removed from each reply. Over a
    # raw socket, the last character of read_termination ends a reply. The other connections mark the end of a message
    # themselves, so they rarely need anything else than the default.
    write_termination: Literal["", "\n", "\r", "\r\n"] = "\n"
    read_termination: Literal["\n", "\r", "\r\n"] = "\n"
    # Only used by Tinkerforge hosts: the time in seconds between two enumerations of the devices of the host. It is
    # optional, so that the host configs, that do not have it, are still valid. None selects the default of the driver.
    enumeration_interval: FiniteFloat | None = Field(default=None, gt=0)

    @field_validator("sad", mode="before")
    @classmethod
    def disable_missing_sad(cls, field_value: Any) -> Any:
        """A secondary address of None is a disabled one, which is stored as 0."""
        return 0 if field_value is None else field_value

    @field_validator("sad")
    @classmethod
    def validate_sad(cls, field_value: int) -> int:
        """Make sure that the secondary address is either 0 or between 96 and 126. 0 means disabled."""
        if field_value == 0 or 0x60 <= field_value <= 0x7E:
            return field_value
        raise ValueError("Invalid secondary address. Address must either be 0 or in the range (0x60, 0x7E)")

    @model_validator(mode="after")
    def validate_address(self) -> Self:
        """Make sure that the host has the address its driver needs, and no other one."""
        required = HOST_ADDRESS_FIELDS.get(self.driver)
        if required is None:
            return self
        missing = [name for name in required if getattr(self, name) is None]
        if missing:
            raise ValueError(f"A host with the driver {self.driver!r} needs the fields: {', '.join(missing)}.")
        unused = [
            name
            for name in ("hostname", "port", "board", "pad")
            if name not in required and getattr(self, name) is not None
        ]
        if self.sad and "pad" not in required:  # 0 means disabled
            unused.append("sad")
        if unused:
            raise ValueError(f"A host with the driver {self.driver!r} must not have the fields: {', '.join(unused)}.")
        return self


class BaseDocument(BaseModel):
    """The base model used by all database entries. It makes sure that the id is a universally/globally unique id"""

    # UUIDs instead of the ObjectIds MongoDB uses by default. The id is stored as the _id of the document.
    id: UUID = Field(default_factory=uuid4)


class TimeStampedDocument(BaseDocument):
    """
    A base class that implements a minimal audit trail by recording the creation date and the date of the last change.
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
    A sensor host, connected by ethernet or GPIB (inherited from the HostBaseModel).
    """

    # pylint: disable=too-few-public-methods
