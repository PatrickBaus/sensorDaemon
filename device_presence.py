"""
Announce the devices found by a host on the event bus. The PresenceManager publishes them via MQTT.
"""

from __future__ import annotations

from uuid import UUID

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent


class DevicePresence:  # pylint: disable=too-few-public-methods  # It only announces changes
    """
    The presence of a device on a host. The device is announced by the id of its sensor config, because its uid can be
    changed. A device without a config is not announced.

    Parameters
    ----------
    host_uuid: UUID
        The uuid of the host config of the transport, that found the device
    host_label: str
        The label of the host
    driver: str
        The driver of the transport
    device_type: str
        A human-readable name of the type of device
    uid: int or None
        The uid of the device, if it has one. It is informational only.
    """

    def __init__(  # pylint: disable=too-many-arguments  # All describe the device
        self, host_uuid: UUID, host_label: str, driver: str, device_type: str, uid: int | None = None
    ) -> None:
        self.__host_uuid = host_uuid
        self.__host_label = host_label
        self.__driver = driver
        self.__device_type = device_type
        self.__uid = uid
        self.__device_uuid: UUID | None = None

    def update(self, device_uuid: UUID | str | None) -> None:
        """
        Announce the device with the id of its current config. If the id changed, the device of the previous id is gone.

        Parameters
        ----------
        device_uuid: UUID or str or None
            The id of the sensor config of the device. None, if the device has no config (anymore) or is gone.
        """
        new_uuid = None if device_uuid is None else UUID(str(device_uuid))
        if new_uuid == self.__device_uuid:
            return
        if self.__device_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=self.__host_uuid, device_uuid=self.__device_uuid)
            )
        self.__device_uuid = new_uuid
        if new_uuid is not None:
            event_bus.publish(
                PRESENCE_EVENT_TOPIC,
                DeviceFoundEvent(
                    host_uuid=self.__host_uuid,
                    host_label=self.__host_label,
                    driver=self.__driver,
                    device_uuid=new_uuid,
                    uid=self.__uid,
                    device_type=self.__device_type,
                ),
            )
