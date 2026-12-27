"""
This is the transport for Tinkerforge bricks and bricklets. It connects to a brick daemon, discovers the devices and
streams their data.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import aclosing
from functools import partial
from typing import Any, AsyncGenerator, Never, cast
from uuid import UUID

from aiostream import Stream, async_, pipe, stream
from tinkerforge_async import IPConnectionAsync
from tinkerforge_async.devices import Device
from tinkerforge_async.ip_connection import EnumerationType

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DataEvent, DeviceLostEvent
from helper_functions import IterableQueue, context, describe_exit, retry
from sensor_registry import sensor_registry
from sensors.drivers.tinkerforge import TinkerforgeSensor, enumeration_topic

# The time in seconds between two enumerations of the devices of a host, if its config does not set it
DEFAULT_ENUMERATION_INTERVAL = 5.0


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
    def enumeration_interval(self) -> float:
        """
        Returns
        -------
        float
            The time in seconds between two enumerations of the devices of the host, see _enumerate_regularly()
        """
        return self.__enumeration_interval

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
        enumeration_interval: float | None = None,
        **_kwargs: Any,
    ) -> None:
        super().__init__(hostname, port)
        self.__enumeration_interval = (
            DEFAULT_ENUMERATION_INTERVAL if enumeration_interval is None else enumeration_interval
        )
        self.__label = label
        self.__uuid = uuid
        self.__reconnect_interval = 1 if reconnect_interval is None else reconnect_interval

    def on_disconnect(self, exit_code: Exception | None) -> None:
        """
        Called when the connection to the host is closed for whatever reason, after the sensors of its devices have
        shut down. All devices of this host are gone. If the connection was closed without an error, e.g. because the
        host is no longer served, the devices are removed. After an error, e.g. a timeout or a connection reset, they
        are only offline.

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
        sensor_registry.set_host_connected(self.uuid, False)
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=self.uuid, removed=exit_code is None))

    def on_connect(self) -> None:
        """Called when the connection to the host is established."""
        logging.getLogger(__name__).info("Connected to Tinkerforge host at %s (%s).", self.uri, self.label)
        sensor_registry.set_host_connected(self.uuid, True)

    async def notify_device(self, enumeration: tuple[EnumerationType, Device]) -> None:
        """
        Tell the sensor of a device on this host about its enumeration via the event bus. The event is the uuid of this
        host, so another host of this node with a device of the same uid is not affected, see `enumeration_topic()`.
        The topic "nodes/tinkerforge/{device.uid}/remove" is published if the enumeration type is DISCONNECTED, the
        sensor shuts down and the device is removed, because it was disconnected gracefully. The topic
        "nodes/tinkerforge/{device.uid}/available" is published if the enumeration type is AVAILABLE: The device
        answered an enumeration, so a sensor, that was stopped because the device rejected a function, tries again.
        The devices are enumerated regularly, see _enumerate_regularly(). A CONNECTED enumeration replaces the sensor,
        see route_enumeration().

        Parameters
        ----------
        enumeration tuple of EnumerationType and Device
        """
        enumeration_type, device = enumeration
        if enumeration_type is EnumerationType.DISCONNECTED:
            event_bus.publish(enumeration_topic(device.uid, "remove"), self.uuid)
        elif enumeration_type is EnumerationType.AVAILABLE:
            event_bus.publish(enumeration_topic(device.uid, "available"), self.uuid)

    @staticmethod
    def route_enumeration(
        device_queues: dict[int, asyncio.Queue[Device]],
        disconnected: set[int],
        enumeration: tuple[EnumerationType, Device],
        host: UUID | None = None,
        host_label: str = "",
    ) -> Stream[Any] | None:
        """
        Route an enumeration to the sensor of the device. There is only one sensor per uid. The first enumeration of a
        device creates a sensor stream for that uid. Subsequent CONNECTED enumerations, e.g. sent after a bricklet was
        reset or reconnected, replace the sensor of that uid. The old sensor is shut down (and its event bus topics are
        unregistered) before the new one is started, so that it is configured again. The sensor of a device, that was
        reported as DISCONNECTED, has stopped, so the next enumeration of its uid, even an AVAILABLE one, starts a new
        sensor: a device, that is plugged in again, does not announce itself reliably, see _enumerate_regularly().

        Parameters
        ----------
        device_queues: dict of int and asyncio.Queue
            The queues of the devices already known on this connection, indexed by their uid
        disconnected: set of int
            The uids of the known devices, that were reported as disconnected and not enumerated since
        enumeration: tuple of EnumerationType and Device
            The enumeration received from the host
        host: UUID or None
            The id of the transport, that the device is connected to
        host_label: str
            The label of the transport

        Returns
        -------
        Stream or None
            The data stream of a new device, or None if the device is already known or was disconnected
        """
        enumeration_type, device = enumeration
        queue = device_queues.get(device.uid)
        if enumeration_type is EnumerationType.DISCONNECTED:
            # The sensor is notified via the event bus by notify_device() and shuts down.
            if queue is not None:
                disconnected.add(device.uid)
            return None
        # The queues are unbounded and never shut down, so put_nowait() cannot raise asyncio.QueueFull (or
        # asyncio.QueueShutDown on Python 3.13+). A queue lives as long as the connection, because the dict of queues
        # is created anew for each connection by _stream_transport().
        if queue is not None:
            if enumeration_type is EnumerationType.CONNECTED or device.uid in disconnected:
                # The device was reset, reconnected or plugged in again, so it needs to be configured again
                disconnected.discard(device.uid)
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
            lambda new_device: TinkerforgeSensor(new_device, host=host, host_label=host_label).stream_data()
        )

    @staticmethod
    async def _read_enumerations(
        transport: TinkerforgeTransport, enumerations: AsyncGenerator[tuple[EnumerationType, Device], None]
    ) -> AsyncGenerator[tuple[EnumerationType, Device], None]:
        """
        Enumerate the devices of the host, and read their enumerations. The host must be connected.

        A device is only enumerated on request (AVAILABLE) or once on its own, when it has started (CONNECTED). An
        enumeration that is received while nobody reads it, is dropped by the transport, and the device is never found.
        So the order matters: The reader listens first, then the enumeration is requested. A device, that is up,
        answers the request. A device, that is not ready yet, e.g. a bricklet that is rebooting after it was flashed,
        announces itself later. Either way its enumeration arrives after the reader started to listen. This is done for
        each connection, because the enumerations received with the previous connection are gone with its sensors.

        The reader fails with a ConnectionError, when the transport loses the connection (tinkerforge_async > 3.1.0).
        This restarts the transport, even if no sensor is sending requests, that would fail as well. The devices are
        then enumerated again.

        Parameters
        ----------
        transport: TinkerforgeTransport
            The transport of the host
        enumerations: AsyncGenerator of tuple of EnumerationType and Device
            The reader created by transport.read_enumeration()

        Yields
        ------
        tuple of EnumerationType and Device
            The enumerations of the devices
        """
        # The reader listens since it was created, before the connection was established (tinkerforge_async > 3.1.0).
        # Up to tinkerforge_async 3.1.0, it only starts to listen when it is iterated for the first time below. This is
        # still before the answers are processed, because there is no await between sending the request and the first
        # iteration, so the event loop does not run in between. There must not be anything else between these two steps.
        async with aclosing(enumerations):
            await transport.enumerate()
            async for enumeration in enumerations:
                yield enumeration

    @staticmethod
    def _enumerate_regularly(transport: TinkerforgeTransport) -> Stream[Never]:
        """
        Enumerate the devices of the host again and again. The host must be connected.

        A bricklet, that has started, announces itself (CONNECTED), but not reliably: A bricklet on a running brick
        injects the request for it into its own receive buffer one second after it started, which may collide with a
        request sent to it in the meantime, e.g. by its sensor. The announcement is then not received by anyone. A
        bricklet, that was not ready when the devices were enumerated after the connection was established, or that
        was in bootloader mode, may therefore come back without a word. Asking regularly finds them: The answer
        (AVAILABLE) of a device, that is not known yet, creates its sensor, and the answer of a known device tells its
        sensor, that the device is there, see notify_device(). A sensor, that was stopped because the device rejected
        a function, e.g. in bootloader mode, then tries again. For a sensor, that is running, the answer is a no-op.

        This does not find a bricklet, that was reset, because its answer is the same before and after a reset. The
        sensor of the device checks that on its own, see TinkerforgeSensor._monitor_device().

        Parameters
        ----------
        transport: TinkerforgeTransport
            The transport of the host

        Returns
        -------
        Stream
            A stream, that never produces a value. It fails with a ConnectionError, if the connection is lost. The
            transport is then restarted.
        """
        # The type hints of filter() cannot express that dropping all items results in an empty stream
        return cast(
            Stream[Never],
            stream.repeat(transport, interval=transport.enumeration_interval)
            # repeat() does not wait for the first item, but the devices were just enumerated by _read_enumerations()
            | pipe.skip(1)
            | pipe.action(async_(lambda transport: transport.enumerate()))
            | pipe.filter(lambda _: False),
        )

    @staticmethod
    def _stream_transport(transport: TinkerforgeTransport):
        # Listen for the enumerations before the connection is established by context() below, so that every
        # enumeration received with this connection is processed, see _read_enumerations().
        enumerations = transport.read_enumeration()
        # filter() cannot narrow the item type, so the type hints do not know that the None items were removed
        sensor_streams = cast(
            Stream[Stream[DataEvent]],
            stream.merge(
                stream.iterate(TinkerforgeTransport._read_enumerations(transport, enumerations)),
                # Never produces a value. It only asks for more enumerations.
                TinkerforgeTransport._enumerate_regularly(transport),
            )
            | pipe.action(transport.notify_device)  # Notify the sensors of the devices
            # partial() binds a new, empty dict of device queues and a new set of disconnected devices to
            # route_enumeration(). This creates a closure that keeps them between the enumerations of this connection.
            # They are discarded when the connection is closed, and new ones are created when _stream_transport() is
            # called on reconnect.
            | pipe.map(
                partial(transport.route_enumeration, {}, set(), host=transport.uuid, host_label=transport.label or "")
            )
            | pipe.filter(lambda sensor_stream: sensor_stream is not None),
        )
        sensor_stream = (
            sensor_streams
            | pipe.flatten()
            | context.pipe(
                transport,
                on_enter=transport.on_connect,
                on_exit=transport.on_disconnect,
                on_error=lambda exc: logging.getLogger(__name__).warning(
                    "Failed to connect to Tinkerforge host at %s (%s). Retrying in %.0f s. Reason: %s",
                    transport.uri,
                    transport.label,
                    transport.reconnect_interval,
                    describe_exit(exc),
                ),
            )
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
                lambda _: logging.getLogger(__name__).info(
                    "Connecting to Tinkerforge host at %s (%s).", self.uri, self.label
                )
            )
            | pipe.switchmap(self._stream_transport)
            | retry.pipe((OSError, asyncio.TimeoutError), self.reconnect_interval)
        )
        return data_stream
