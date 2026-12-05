"""
Announce the devices found by a host on the event bus. The PresenceManager publishes them via MQTT.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent


class DevicePresence:
    """
    The presence of a device on a host. The device is announced by the id of its sensor config, because its uid can be
    changed. A device without a config is not announced.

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
        2.0" for a Tinkerforge bricklet, "pid" for a LabNode (the name of its device identifier) or the sensor driver
        of a generic device, e.g. "generic_scpi2" or "hp3478a2". It can be changed later, e.g. to the *IDN? reply of a
        generic SCPI device, e.g. "HEWLETT-PACKARD,34401A,0,11-5-2", once it was read, see `driver`.
    """

    def __init__(self, host_uuid: UUID, driver: str) -> None:
        self.__host_uuid = host_uuid
        self.__driver = driver
        self.__device_uuid: UUID | None = None
        self.__label: str | None = None
        self.__enabled = False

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
        if self.__device_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceFoundEvent(
                    host_uuid=self.__host_uuid,
                    driver=driver,
                    device_uuid=self.__device_uuid,
                    label=self.__label,
                    enabled=self.__enabled,
                ),
            )

    def update(self, device_uuid: UUID | str | None, config: dict[str, Any] | None = None) -> None:
        """
        Announce the device with the id, the label and the enabled flag of its current config. If the id changed, the
        config of the previous id was removed. If only the label or the enabled flag changed, the device is announced
        again.

        Parameters
        ----------
        device_uuid: UUID or str or None
            The id of the sensor config of the device. None, if the config of the device was removed.
        config: dict or None
            The sensor config of the device. Its label and enabled flag are announced. None, if the device has no
            config, e.g. a LabNode, that was found, but is not configured.
        """
        new_uuid = None if device_uuid is None else UUID(str(device_uuid))
        label = None if config is None else config.get("label")
        # A sensor config without the enabled flag is enabled, see SensorEntry.configure()
        enabled = config is not None and bool(config.get("enabled", True))
        if (new_uuid, label, enabled) == (self.__device_uuid, self.__label, self.__enabled):
            return
        if self.__device_uuid is not None and new_uuid != self.__device_uuid:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceLostEvent(host_uuid=self.__host_uuid, device_uuid=self.__device_uuid, removed=True),
            )
        self.__device_uuid, self.__label, self.__enabled = new_uuid, label, enabled
        if new_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceFoundEvent(
                    host_uuid=self.__host_uuid, driver=self.__driver, device_uuid=new_uuid, label=label, enabled=enabled
                ),
            )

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
        self.__device_uuid, self.__label, self.__enabled = None, None, False
