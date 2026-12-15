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


# The event bus topic of the presence events: The DeviceFoundEvents and DeviceLostEvents sent by the transports and the
# HostStateEvents and HostReleasedEvents sent by the sensor registry
PRESENCE_EVENT_TOPIC = "presence/devices"


def _now() -> float:
    """The current time as a POSIX timestamp in seconds."""
    return datetime.now(timezone.utc).timestamp()


@dataclass(frozen=True)
class DeviceFoundEvent:  # pylint: disable=too-many-instance-attributes
    """
    Sent when a host has discovered a device, e.g. when a LabNode or a Tinkerforge bricklet was enumerated, and when
    its config or the label or the enabled flag of its config changed. The device is identified by its uuid, because
    the uid of a device can be changed.
    """

    host_uuid: UUID  # The uuid of the host config of the transport, that found the device
    # The human-readable type of the device, e.g. Temperature Bricklet 2.0, PID Controller (LabNode) or the *IDN? reply
    # of a SCPI device, e.g. HEWLETT-PACKARD,34401A,0,11-5-2
    driver: str
    # The uuid of the device: the id of its sensor config. A LabNode uses its own uuid as this id. A Tinkerforge device
    # without a config uses the uuid derived from its uid, see device_presence.unconfigured_device_uuid().
    device_uuid: UUID
    label: str | None = None  # The label of the sensor config of the device
    enabled: bool = False  # True if the sensor config of the device is enabled
    # The uid of a Tinkerforge device, which its sensor config refers to, or the serial number of a LabNode. None for
    # generic sensors.
    uid: int | None = None
    # The numeric type of the device: the device identifier of a Tinkerforge device in tinkerforge-async, e.g. 2113 for
    # a Temperature Bricklet 2.0, or of a LabNode in labnode-async, e.g. 0 for a PID Controller. None for generic
    # sensors. Unlike the human-readable driver, it is stable.
    device_type: int | None = None
    configured: bool = True  # False if the device has no sensor config
    timestamp: float = field(default_factory=_now)  # The time, when the device was found


@dataclass(frozen=True)
class DeviceLostEvent:
    """
    Sent when a device is gone. If the device uuid is None, all devices of the host are gone.

    If `removed` is True, the device went away gracefully, or its sensor config was removed, and it is deleted: The info
    and online topics are removed. This is the case, when
      - its sensor config was removed or replaced by another one,
      - a Tinkerforge brick or bricklet was reported as disconnected by its host (EnumerationType.DISCONNECTED),
      - the connection to its host was closed without an error (host-wide), e.g. when the host is no longer served.

    Otherwise, e.g. after an error, a timeout or a connection reset, or when a sensor is replaced by a new one, the
    device is only offline. Its info is kept, so the device can still be seen. The connection to a LabNode is always
    treated as lost, because its transport cannot tell a clean close from an error.
    """

    host_uuid: UUID  # The uuid of the host config of the transport
    device_uuid: UUID | None = None  # The uuid of the device or None for all devices of the host
    removed: bool = False  # True if the device is deleted, not only offline


@dataclass(frozen=True)
class HostStateEvent:
    """
    Sent when this node starts to serve a host (transport), and when the state of the host changes, e.g. when its
    transport connects or disconnects. `started` is fixed while the host is served.
    """

    host_uuid: UUID  # The uuid of the host config
    driver: str  # The driver of the transport, e.g. tinkerforge2
    label: str | None  # The label of the host config
    address: str | None  # The address of the host as given by the uri of its transport, e.g. 192.168.1.50:4223
    enabled: bool  # True if the host config is enabled. A disabled host is served, but never connected.
    connected: bool  # True while the transport is connected to the host
    started: float  # The time, when this node started to serve the host. It does not change on (dis)connects.


@dataclass(frozen=True)
class HostReleasedEvent:
    """
    Sent when this node stops serving a host, e.g. because its config was removed or assigned to another node. All
    devices of the host are gone as well.
    """

    host_uuid: UUID  # The uuid of the host config


class ChangeType(Enum):
    """
    The type of changes sent out by the database.
    """

    ADD = auto()
    REMOVE = auto()
    UPDATE = auto()
