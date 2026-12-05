"""
This is a wrapper for the Ethernet connection of an APQ LabNode. It wraps the LabNode library and adds the stream
interface via GenericEthernetTransport.
"""

import logging
from typing import Any
from uuid import UUID

from aiostream import async_, pipe
from labnode_async import IPConnection as LabnodeIPConnection

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceLostEvent
from device_presence import DevicePresence
from helper_functions import with_context
from sensor_registry import sensor_registry
from sensors.drivers.labnode import LabnodeSensor
from sensors.transports.generic_ethernet_transport import GenericEthernetTransport


class LabnodeTransport(GenericEthernetTransport, LabnodeIPConnection):
    """
    The transport wrapper for the Ethernet connection of an APQ LabNode
    """

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "labnode"

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.port}"

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        hostname: str,
        port: int,
        reconnect_interval: float | None,
        uuid: UUID,
        label: str,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid=uuid,
            database_topic="db_labnode_sensors",
            transport_name="APQ LabNode",
            reconnect_interval=reconnect_interval,
            label=label,
            hostname=hostname,
            port=port,
        )

    def notify_presence(self, sensor: LabnodeSensor) -> DevicePresence:
        """
        Tell the presence publisher via the event bus, that the LabNode was found on this host. The LabNode uses its own
        uuid as the id of its sensor config, so it is announced, even if it has no config (yet).

        Parameters
        ----------
        sensor: LabnodeSensor
            The enumerated LabNode

        Returns
        -------
        DevicePresence
            The presence of the LabNode. The sensor announces its config with it.
        """
        presence = DevicePresence(
            host_uuid=self.uuid,
            host_label=self.label or "",
            driver=self.driver(),
            device_type=sensor.device_type,
            uid=sensor.uid,
        )
        presence.update(sensor.uuid)
        return presence

    def on_connect(self) -> None:
        """Called when the connection to the LabNode is established."""
        logging.getLogger(__name__).info("Connected to APQ LabNode at %s (%s).", self.uri, self.label)
        sensor_registry.set_host_connected(self.uuid, True)

    def on_disconnect(self) -> None:
        """Called when the connection to the LabNode is closed for whatever reason. The LabNode is gone."""
        logging.getLogger(__name__).info("Disconnected from APQ LabNode at %s (%s).", self.uri, self.label)
        sensor_registry.set_host_connected(self.uuid, False)
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=self.uuid))

    def _stream_data(self, transport):
        config_stream = (
            with_context(transport, on_exit=transport.on_disconnect)
            | pipe.action(lambda _: transport.on_connect())
            | pipe.map(lambda device: LabnodeSensor(device, host=transport.uuid))
            | pipe.action(async_(lambda sensor: sensor.enumerate()))
            | pipe.switchmap(lambda sensor: sensor.stream_data(transport.notify_presence(sensor)))
        )

        return config_stream
