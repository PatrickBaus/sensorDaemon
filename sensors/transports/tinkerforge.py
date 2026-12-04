"""
This is the transport for Tinkerforge bricks and bricklets. It connects to a brick daemon, discovers the devices and
streams their data.
"""

from __future__ import annotations

import asyncio
import logging
from functools import partial
from typing import Any, cast
from uuid import UUID

from aiostream import Stream, pipe, stream
from tinkerforge_async import IPConnectionAsync
from tinkerforge_async.devices import Device
from tinkerforge_async.ip_connection import EnumerationType

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DataEvent, DeviceFoundEvent, DeviceLostEvent
from helper_functions import IterableQueue, context, describe_exit, retry
from sensors.drivers.tinkerforge import TinkerforgeSensor


class TinkerforgeTransport(IPConnectionAsync):
    """
    The transport wrapper for the tinkerforge ethernet connection
    """

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "tinkerforge2"

    @property
    def reconnect_interval(self) -> float:
        """
        Returns
        -------
        float
            The reconnect interval in seconds
        """
        return self.__reconnect_interval

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.port}"

    @property
    def label(self) -> str:
        """
        Returns
        -------
        str
            A label as a human-readable descriptor of the transport.
        """
        return self.__label

    @property
    def uuid(self) -> UUID:
        """
        Returns
        -------
        UUID
            The unique identifier of the host config of the transport
        """
        return self.__uuid

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        hostname: str,
        port: int,
        reconnect_interval: float | None,
        label: str,
        uuid: UUID,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        super().__init__(hostname, port)
        self.__label = label
        self.__uuid = uuid
        self.__reconnect_interval = 1 if reconnect_interval is None else reconnect_interval

    def notify_presence(self, enumeration: tuple[EnumerationType, Device]) -> None:
        """
        Tell the presence publisher via the event bus, that a device was found on this host or that it is gone.
        A CONNECTED or AVAILABLE enumeration means the device is present, a DISCONNECTED one that it is gone.

        Parameters
        ----------
        enumeration: tuple of EnumerationType and Device
            The enumeration received from the host
        """
        enumeration_type, device = enumeration
        event: DeviceFoundEvent | DeviceLostEvent
        if enumeration_type is EnumerationType.DISCONNECTED:
            event = DeviceLostEvent(host_uuid=self.uuid, uid=device.uid)
        else:
            event = DeviceFoundEvent(
                host_uuid=self.uuid,
                host_label=self.label or "",
                driver=self.driver(),
                uid=device.uid,
                device_type=getattr(device, "DEVICE_DISPLAY_NAME", type(device).__name__),
            )
        event_bus.publish(PRESENCE_EVENT_TOPIC, event)

    def on_disconnect(self, exit_code: Exception | None) -> None:
        """
        Called when the connection to the host is closed for whatever reason. All devices of this host are gone.

        Parameters
        ----------
        exit_code: Exception or None
            The error, that closed the connection, or None if it was closed on purpose
        """
        logging.getLogger(__name__).info(
            "Disconnected from Tinkerforge host at %s (%s). Reason: %s.",
            self.uri,
            self.label,
            describe_exit(exit_code),
        )
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=self.uuid))

    @staticmethod
    async def notify_device(enumeration: tuple[EnumerationType, Device]) -> None:
        """
        Call the "nodes/tinkerforge/{device.uid}/remove" event bus topic if the
        enumeration type is DISCONNECTED.

        Parameters
        ----------
        enumeration tuple of EnumerationType and Device
        """
        enumeration_type, device = enumeration
        if enumeration_type is EnumerationType.DISCONNECTED:
            event_bus.publish(f"nodes/tinkerforge/{device.uid}/remove", None)

    @staticmethod
    def route_enumeration(
        device_queues: dict[int, asyncio.Queue[Device]],
        enumeration: tuple[EnumerationType, Device],
        host: UUID | None = None,
    ) -> Stream[Any] | None:
        """
        Route an enumeration to the sensor of the device. There is only one sensor per uid. The first enumeration of a
        device creates a sensor stream for that uid. Subsequent CONNECTED enumerations, e.g. sent after a bricklet was
        reset or reconnected, replace the sensor of that uid. The old sensor is shut down (and its event bus topics are
        unregistered) before the new one is started, so that it is configured again.

        Parameters
        ----------
        device_queues: dict of int and asyncio.Queue
            The queues of the devices already known on this connection, indexed by their uid
        enumeration: tuple of EnumerationType and Device
            The enumeration received from the host
        host: UUID or None
            The id of the transport, that the device is connected to

        Returns
        -------
        Stream or None
            The data stream of a new device, or None if the device is already known or was disconnected
        """
        enumeration_type, device = enumeration
        if enumeration_type is EnumerationType.DISCONNECTED:
            # The sensor is notified via the event bus by notify_device() and shuts down.
            return None
        # The queues are unbounded and never shut down, so put_nowait() cannot raise asyncio.QueueFull (or
        # asyncio.QueueShutDown on Python 3.13+). A queue lives as long as the connection, because the dict of queues
        # is created anew for each connection by _stream_transport().
        queue = device_queues.get(device.uid)
        if queue is not None:
            if enumeration_type is EnumerationType.CONNECTED:
                # The device was reset or reconnected, so it needs to be configured again
                queue.put_nowait(device)
            return None
        queue = asyncio.Queue()
        device_queues[device.uid] = queue
        queue.put_nowait(device)
        # Each device put into the queue creates a new sensor. switchmap() streams the data of the latest sensor only:
        # When a new device arrives, switchmap() first closes the stream of the previous sensor, which exits its
        # context and unregisters its event bus topics, and only then starts the stream of the new sensor. This is
        # unlike flatmap(), which would run the old and the new sensor in parallel. Two sensors of the same uid would
        # then try to register the same event bus topics.
        return stream.iterate(IterableQueue(queue)) | pipe.switchmap(
            lambda new_device: TinkerforgeSensor(new_device, host=host).stream_data()
        )

    @staticmethod
    def _stream_transport(transport: TinkerforgeTransport):
        # The type hints of call() cannot infer the result of a coroutine function. It needs the type from the context.
        enumeration: Stream[None] = stream.call(transport.enumerate)
        sensor_stream = stream.chain(
            enumeration | pipe.filter(lambda x: False),  # drop the result, because we don't care
            # filter() cannot narrow the item type, so the type hints do not know that the None items were removed
            cast(
                Stream[Stream[DataEvent]],
                stream.iterate(transport.read_enumeration())
                | pipe.action(transport.notify_device)  # Notify clients to shut down if necessary
                | pipe.action(transport.notify_presence)  # Publish, which devices are found on this host
                # partial() binds a new, empty dict of device queues to route_enumeration(). This creates a closure
                # that keeps the device queues of this connection between the enumerations. They are discarded when
                # the connection is closed, and a new dict is created when _stream_transport() is called on reconnect.
                | pipe.map(partial(transport.route_enumeration, {}, host=transport.uuid))
                | pipe.filter(lambda sensor_stream: sensor_stream is not None),
            )
            | pipe.flatten(),
        ) | context.pipe(
            transport,
            on_enter=lambda: logging.getLogger(__name__).info(
                "Connected to Tinkerforge host at %s (%s).", transport.uri, transport.label
            ),
            on_exit=transport.on_disconnect,
            on_error=lambda exc: logging.getLogger(__name__).warning(
                "Failed to connect to Tinkerforge host at %s (%s). Retrying in %.0f s. Reason: %s",
                transport.uri,
                transport.label,
                transport.reconnect_interval,
                describe_exit(exc),
            ),
        )
        return sensor_stream

    def stream_data(self):
        """
        Connect to the brick daemon, discover all Tinkerforge devices connected via this transport, and stream their
        data. The connection is restarted after a connection error or a timeout.

        Returns
        -------
        Stream of DataEvent
            The data of the devices
        """
        data_stream = (
            stream.just(self)
            | pipe.action(
                lambda transport: logging.getLogger(__name__).info(
                    "Connecting to Tinkerforge host at %s (%s).", transport.uri, transport.label
                )
            )
            | pipe.switchmap(self._stream_transport)
            | retry.pipe((OSError, asyncio.TimeoutError), self.reconnect_interval)
        )
        return data_stream
