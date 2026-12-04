"""
This file contains all custom data types used across the application
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from typing import Any
from uuid import UUID


class ChangeEvent:  # pylint: disable=too-few-public-methods
    """
    The base class to encapsulate any configuration/system change. The type of
    change is determined by inheritance.
    """

    @property
    def change(self) -> dict[str, Any] | UUID | None:
        """
        Returns
        -------
        dict or UUID or None
            The changed data.
        """
        return self.__change

    def __init__(self, change: dict[str, Any] | UUID | None) -> None:
        self.__change = change


@dataclass(frozen=True)
class DataEvent:
    """
    The base class to encapsulate any data event.
    """

    timestamp: float = field(init=False)
    sender: UUID
    sid: int
    topic: str
    value: Any
    unit: str

    def __post_init__(self):
        """Validate the event fields and initialize its timestamp."""
        if not isinstance(self.sender, UUID):
            raise TypeError(f"sender must be a UUID, not {type(self.sender).__name__}")
        if not isinstance(self.sid, int) or isinstance(self.sid, bool):
            raise TypeError(f"sid must be an int, not {type(self.sid).__name__}")
        if not isinstance(self.topic, str):
            raise TypeError(f"topic must be a str, not {type(self.topic).__name__}")
        if not isinstance(self.unit, str):
            raise TypeError(f"unit must be a str, not {type(self.unit).__name__}")

        # A slightly clumsy approach to setting the timestamp property, because this is frozen. Taken from:
        # https://docs.python.org/3/library/dataclasses.html#frozen-instances
        object.__setattr__(self, "timestamp", datetime.now(timezone.utc).timestamp())

    def __str__(self):
        return f"Data event from {self.sender}: {self.value} {self.unit}"


# The event bus topic of the DeviceFoundEvents and DeviceLostEvents sent by the transports
PRESENCE_EVENT_TOPIC = "presence/devices"


def _now() -> float:
    """The current time as a POSIX timestamp in seconds."""
    return datetime.now(timezone.utc).timestamp()


@dataclass(frozen=True)
class DeviceFoundEvent:
    """
    Sent when a host has discovered a device, e.g. when a LabNode was enumerated or a Tinkerforge bricklet got its
    config. The device is identified by its uuid, because the uid of a device can be changed.
    """

    host_uuid: UUID  # The uuid of the host config of the transport, that found the device
    host_label: str  # The label of the host
    driver: str  # The driver of the transport, e.g. tinkerforge2
    device_uuid: UUID  # The uuid of the device: the id of its sensor config. A LabNode uses its own uuid as this id.
    uid: int | None  # The uid of the device, e.g. the serial number of a LabNode, if it has one. Informational only.
    device_type: str  # A human-readable name of the type of device
    timestamp: float = field(default_factory=_now)  # The time, when the device was found


@dataclass(frozen=True)
class DeviceLostEvent:
    """
    Sent when a device is gone, e.g. when a Tinkerforge bricklet was disconnected. If the device uuid is None, all
    devices of the host are gone, e.g. because the connection to the host was closed.
    """

    host_uuid: UUID  # The uuid of the host config of the transport
    device_uuid: UUID | None = None  # The uuid of the device or None for all devices of the host


class ChangeType(Enum):
    """
    The type of changes sent out by the database.
    """

    ADD = auto()
    REMOVE = auto()
    UPDATE = auto()
