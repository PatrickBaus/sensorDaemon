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
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent
from helper_functions import with_context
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

    def notify_presence(self, sensor: LabnodeSensor) -> None:
        """
        Tell the presence publisher via the event bus, that the LabNode was found on this host.

        Parameters
        ----------
        sensor: LabnodeSensor
            The enumerated LabNode
        """
        event_bus.publish(
            PRESENCE_EVENT_TOPIC,
            DeviceFoundEvent(
                host_uuid=self.uuid,
                host_label=self.label or "",
                driver=self.driver(),
                uid=sensor.uid,
                device_type=sensor.device_type,
                device_uuid=sensor.uuid,
            ),
        )

    def on_disconnect(self) -> None:
        """Called when the connection to the LabNode is closed for whatever reason. The LabNode is gone."""
        logging.getLogger(__name__).info("Disconnected from APQ LabNode at %s (%s).", self.uri, self.label)
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=self.uuid))

    def _stream_data(self, transport):
        config_stream = (
            with_context(transport, on_exit=transport.on_disconnect)
            | pipe.action(
                lambda _: logging.getLogger(__name__).info(
                    "Connected to APQ LabNode at %s (%s).", transport.uri, transport.label
                )
            )
            | pipe.map(lambda device: LabnodeSensor(device, host=transport.uuid))
            | pipe.action(async_(lambda sensor: sensor.enumerate()))
            | pipe.action(transport.notify_presence)
            | pipe.switchmap(lambda sensor: sensor.stream_data())
        )

        return config_stream
