"""
Announce the devices found by a host on the event bus. The PresenceManager publishes them via MQTT.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid5

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent

# The namespace of the uuids of the devices without a config, see unconfigured_device_uuid(). Do not change it: clients
# may remember devices by their uuid.
UNCONFIGURED_DEVICE_NAMESPACE = UUID("36501185-a52f-420b-a5c3-d2bf2d76f326")


def unconfigured_device_uuid(driver: str, uid: int) -> UUID:
    """
    The uuid, by which a device without a config is announced: a name-based uuid (version 5) of its driver and its uid,
    e.g. "tinkerforge:<uid>". It is the same on every node and after every restart, so clients can keep track of it.

    Parameters
    ----------
    driver: str
        The driver of the device, e.g. "tinkerforge"
    uid: int
        The uid of the device

    Returns
    -------
    UUID
        The uuid of the device
    """
    return uuid5(UNCONFIGURED_DEVICE_NAMESPACE, f"{driver}:{uid}")


class DevicePresence:  # pylint: disable=too-many-instance-attributes
    """
    The presence of a device on a host. The device is announced by the id of its sensor config, because its uid can be
    changed. A device without a config is announced as not configured by its `unconfigured_uuid`, if it has one, e.g. a
    Tinkerforge bricklet (see unconfigured_device_uuid()). Otherwise, it is not announced. A LabNode uses its own uuid
    as the id of its config, so it is always announced by it.

    A device is deleted (its info and online topics are removed), when its sensor config is removed or changed to
    another id (`update`), or when it went away gracefully (`lost(removed=True)`), e.g. a Tinkerforge bricklet, that its
    host reported as disconnected. Otherwise, e.g. when its sensor stopped because of an error, a timeout or a lost
    connection, or was replaced by a new sensor, the device is only offline (`lost()`) and its info is kept.

    Parameters
    ----------
    host_uuid: UUID
        The uuid of the host config of the transport, that found the device
    driver: str
        The human-readable type of the device, published as `driver` in the device info, e.g. "Temperature Bricklet
        2.0" for a Tinkerforge bricklet, "PID Controller" for a LabNode (its device name) or the sensor driver
        of a generic device, e.g. "generic_scpi2" or "hp3478a2". It can be changed later, e.g. to the *IDN? reply of a
        generic SCPI device, e.g. "HEWLETT-PACKARD,34401A,0,11-5-2", once it was read, see `driver`.
    uid: int or None, default=None
        The uid of a Tinkerforge device, published as `uid` in the device info, so that a config can be created for it
    device_type: int or None, default=None
        The numeric type of the device, published as `device_type` in the device info: the device identifier of a
        Tinkerforge device (e.g. 2113 for a Temperature Bricklet 2.0) or of a LabNode (e.g. 0 for a PID Controller), as
        defined by tinkerforge-async and labnode-async. Unlike the display name in `driver`, it is stable, so clients
        can look up the device in these libraries. None for generic sensors.
    unconfigured_uuid: UUID or None, default=None
        The uuid, by which the device is announced while it has no config, see unconfigured_device_uuid(). None, if a
        device without a config is not announced.
    """

    def __init__(  # pylint: disable=too-many-arguments
        self,
        host_uuid: UUID,
        driver: str,
        uid: int | None = None,
        unconfigured_uuid: UUID | None = None,
        *,
        device_type: int | None = None,
    ) -> None:
        self.__host_uuid = host_uuid
        self.__driver = driver
        self.__uid = uid
        self.__device_type = device_type
        self.__unconfigured_uuid = unconfigured_uuid
        self.__device_uuid: UUID | None = None
        self.__label: str | None = None
        self.__enabled = False
        self.__configured = False

    @property
    def driver(self) -> str:
        """
        Returns
        -------
        str
            The type of the device, that is published as `driver` in the device info
        """
        return self.__driver

    @driver.setter
    def driver(self, driver: str) -> None:
        """
        Change the type of the device, e.g. once the *IDN? reply of a generic SCPI device was read. If the device is
        announced and the type changed, it is announced again. The type is kept, when the device is lost, so a device,
        that is announced again, e.g. after a reconnect, is announced with the type known last.

        Parameters
        ----------
        driver: str
            The type of the device
        """
        if driver == self.__driver:
            return
        self.__driver = driver
        self.__announce()

    def __announce(self) -> None:
        """Announce the device as found with its current id, config and type, if it has an id."""
        if self.__device_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceFoundEvent(
                    host_uuid=self.__host_uuid,
                    driver=self.__driver,
                    device_uuid=self.__device_uuid,
                    label=self.__label,
                    enabled=self.__enabled,
                    uid=self.__uid,
                    device_type=self.__device_type,
                    configured=self.__configured,
                ),
            )

    def update(self, device_uuid: UUID | str | None, config: dict[str, Any] | None = None) -> None:
        """
        Announce the device with the id, the label and the enabled flag of its current config. If the id changed, the
        device of the previous id was removed, e.g. the config of the device was removed or a device without a config
        got one. If only the config, the label or the enabled flag changed, the device is announced again.

        Parameters
        ----------
        device_uuid: UUID or str or None
            The id of the sensor config of the device. None, if the device has no config (anymore): it is then
            announced as not configured by its `unconfigured_uuid`, if it has one.
        config: dict or None
            The sensor config of the device. Its label and enabled flag are announced. None, if the device has no
            config, e.g. a LabNode, that was found, but is not configured.
        """
        new_uuid = UUID(str(device_uuid)) if device_uuid is not None else self.__unconfigured_uuid
        label = None if config is None else config.get("label")
        # A sensor config without the enabled flag is enabled, see SensorEntry.configure()
        enabled = config is not None and bool(config.get("enabled", True))
        configured = config is not None
        if (new_uuid, label, enabled, configured) == (
            self.__device_uuid,
            self.__label,
            self.__enabled,
            self.__configured,
        ):
            return
        if self.__device_uuid is not None and new_uuid != self.__device_uuid:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceLostEvent(host_uuid=self.__host_uuid, device_uuid=self.__device_uuid, removed=True),
            )
        self.__device_uuid, self.__label, self.__enabled, self.__configured = new_uuid, label, enabled, configured
        self.__announce()

    def lost(self, removed: bool = False) -> None:
        """
        Announce, that the device is gone. It is announced again by the next update.

        Parameters
        ----------
        removed: bool, default=False
            True if the device went away gracefully, e.g. a Tinkerforge bricklet, that its host reported as
            disconnected. The device is then deleted. Otherwise, e.g. if its sensor stopped because of an error, a
            timeout or a lost connection, it is only offline and its info is kept.
        """
        if self.__device_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceLostEvent(host_uuid=self.__host_uuid, device_uuid=self.__device_uuid, removed=removed),
            )
        self.__device_uuid, self.__label, self.__enabled, self.__configured = None, None, False, False
