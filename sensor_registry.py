"""
The registry of the sensors this Kraken node is currently connected to and of the sensor hosts it serves. The sensor
drivers add themselves while they are streaming and update their entry, when their configuration changes. The host
manager adds the hosts assigned to this node while it serves them, and the transports report, whether they are
connected. The numbers are published periodically to ``nodes/<node_id>/statistics/sensors`` as::

    {"connected": 12, "disabled": 1, "unconfigured": 2, "unconnected": 1}

``connected`` counts the sensors, that are streaming data, ``disabled`` those, whose configuration is disabled and
``unconfigured`` those, that were found, but have no configuration, e.g. a Tinkerforge bricklet without a config in
the database. ``unconnected`` counts the enabled hosts served by this node, whose transport is not connected, e.g.
because the host is unreachable.

The registry announces the state of each host on the event bus with HostStateEvents and HostReleasedEvents. The
PresenceManager publishes them to ``nodes/<node_id>/hosts/<host_uuid>/info`` and ``.../online``.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, AsyncIterable, Iterator
from uuid import UUID

from aiostream import pipable_operator, streamcontext

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, HostReleasedEvent, HostStateEvent


@dataclass(eq=False)
class SensorEntry:  # pylint: disable=too-many-instance-attributes
    """
    A sensor the node is connected to.

    Parameters
    ----------
    driver: str
        The driver of the sensor
    host: UUID or None
        The id of the sensor host (transport), the sensor is connected to. None, if unknown.
    uuid: UUID or None
        The id of the sensor configuration. None, if the sensor has no configuration.
    uid: int or None
        The hardware id of the sensor, e.g. the uid of a Tinkerforge bricklet. None, if the sensor has none.
    label: str or None
        The label of the sensor configuration
    configured: bool
        True if the sensor has a valid configuration
    enabled: bool
        True if the configuration of the sensor is enabled
    """

    driver: str
    host: UUID | None
    uuid: UUID | None = None
    uid: int | None = None
    label: str | None = None
    configured: bool = False
    enabled: bool = False
    since: float = field(default_factory=time.time)

    def configure(self, config: dict[str, Any] | None) -> None:
        """
        Update the entry with a new configuration of the sensor.

        Parameters
        ----------
        config: dict or None
            The configuration of the sensor. None, if the sensor has no (valid) configuration.
        """
        self.configured = config is not None
        self.enabled = bool(config is not None and config.get("enabled", True))
        if config is not None:
            self.uuid = config.get("uuid", self.uuid)
            self.label = config.get("label", self.label)


@dataclass(eq=False)
class HostEntry:
    """
    A sensor host (transport), that is served by this node.

    Parameters
    ----------
    uuid: UUID
        The id of the host config
    driver: str
        The driver of the host
    label: str or None
        The label of the host config
    address: str or None
        The address of the host as given by the uri of its transport, e.g. "192.168.1.50:5025"
    enabled: bool
        True if the host config is enabled. A disabled host is served, but its transport is never connected.
    connected: bool
        True while the transport is connected to the host
    since: float
        The time, when the host entered its current connected or unconnected state, i.e. when it was connected,
        disconnected, or when this node started to serve it.
    """

    uuid: UUID
    driver: str
    label: str | None = None
    address: str | None = None
    enabled: bool = True
    connected: bool = False
    since: float = field(default_factory=time.time)

    @classmethod
    def from_transport(cls, transport: Any, enabled: bool = True) -> HostEntry:
        """
        Create the entry of a transport.

        Parameters
        ----------
        transport: Any
            The transport of the host
        enabled: bool, default=True
            True if the host config is enabled

        Returns
        -------
        HostEntry
            The entry
        """
        driver = transport.driver() if hasattr(transport, "driver") else type(transport).__name__
        return cls(
            uuid=transport.uuid,
            driver=driver,
            label=getattr(transport, "label", None),
            address=getattr(transport, "uri", None),
            enabled=enabled,
        )

    def state(self) -> HostStateEvent:
        """
        Returns
        -------
        HostStateEvent
            The current state of the host
        """
        return HostStateEvent(
            host_uuid=self.uuid,
            driver=self.driver,
            label=self.label,
            address=self.address,
            enabled=self.enabled,
            connected=self.connected,
            since=self.since,
        )


class SensorRegistry:
    """Keeps track of the sensors this node is connected to."""

    def __init__(self) -> None:
        self.__sensors: dict[int, SensorEntry] = {}
        self.__hosts: dict[UUID, HostEntry] = {}

    @property
    def sensors(self) -> list[SensorEntry]:
        """
        Returns
        -------
        list of SensorEntry
            The sensors this node is connected to
        """
        return list(self.__sensors.values())

    @property
    def hosts(self) -> list[HostEntry]:
        """
        Returns
        -------
        list of HostEntry
            The hosts served by this node
        """
        return list(self.__hosts.values())

    @contextmanager
    def track_host(self, entry: HostEntry) -> Iterator[HostEntry]:
        """
        Add a host to the registry while the context is active. Its state is announced, when it is added, and it is
        released, when it is removed.

        Parameters
        ----------
        entry: HostEntry
            The host

        Yields
        ------
        HostEntry
            The host
        """
        entry.since = time.time()
        self.__hosts[entry.uuid] = entry
        event_bus.publish(PRESENCE_EVENT_TOPIC, entry.state())
        try:
            yield entry
        finally:
            # The host manager serves a host by one entry at a time, but never release the entry of another server
            if self.__hosts.get(entry.uuid) is entry:
                del self.__hosts[entry.uuid]
                event_bus.publish(PRESENCE_EVENT_TOPIC, HostReleasedEvent(host_uuid=entry.uuid))

    def set_host_connected(self, host_uuid: UUID, connected: bool) -> None:
        """
        Called by the transports, when they connect to or disconnect from their host. A change is announced. Does
        nothing, if the host is not served by this node, e.g. if the transport is not run by the host manager.

        Parameters
        ----------
        host_uuid: UUID
            The id of the host config of the transport
        connected: bool
            True if the transport is connected
        """
        entry = self.__hosts.get(host_uuid)
        if entry is None or entry.connected == connected:
            return
        entry.connected = connected
        entry.since = time.time()
        event_bus.publish(PRESENCE_EVENT_TOPIC, entry.state())

    @contextmanager
    def track(self, entry: SensorEntry) -> Iterator[SensorEntry]:
        """
        Add a sensor to the registry while the context is active.

        Parameters
        ----------
        entry: SensorEntry
            The sensor

        Yields
        ------
        SensorEntry
            The sensor
        """
        self.__sensors[id(entry)] = entry
        try:
            yield entry
        finally:
            self.__sensors.pop(id(entry), None)

    def add(self, entry: SensorEntry) -> None:
        """
        Add a sensor to the registry.

        Parameters
        ----------
        entry: SensorEntry
            The sensor
        """
        self.__sensors[id(entry)] = entry

    def remove(self, entry: SensorEntry) -> None:
        """
        Remove a sensor from the registry. Does nothing, if the sensor is not registered.

        Parameters
        ----------
        entry: SensorEntry
            The sensor
        """
        self.__sensors.pop(id(entry), None)

    def counts(self) -> dict[str, int]:
        """
        Returns
        -------
        dict of str and int
            The number of connected, disabled and unconfigured sensors and of the enabled hosts, that are not connected
        """
        sensors = self.sensors
        return {
            "connected": sum(1 for sensor in sensors if sensor.configured and sensor.enabled),
            "disabled": sum(1 for sensor in sensors if sensor.configured and not sensor.enabled),
            "unconfigured": sum(1 for sensor in sensors if not sensor.configured),
            "unconnected": sum(1 for host in self.hosts if host.enabled and not host.connected),
        }

    async def status(self) -> dict[str, int]:
        """
        A detail provider, that reports the number of sensors and unconnected hosts.

        Returns
        -------
        dict
            The numbers, see the module documentation
        """
        return self.counts()


sensor_registry = SensorRegistry()


@pipable_operator
async def tracked(source: AsyncIterable[Any], entry: SensorEntry) -> AsyncGenerator[Any, None]:
    """
    Add a sensor to the registry while its data is streamed.

    Parameters
    ----------
    source: AsyncIterable
        The data stream of the sensor
    entry: SensorEntry
        The sensor

    Yields
    -------
    Any
        The data of the sensor
    """
    with sensor_registry.track(entry):
        async with streamcontext(source) as streamer:
            async for item in streamer:
                yield item


@pipable_operator
async def tracked_host(source: AsyncIterable[Any], entry: HostEntry) -> AsyncGenerator[Any, None]:
    """
    Add a host to the registry while it is served, i.e. while the stream of its transport runs.

    Parameters
    ----------
    source: AsyncIterable
        The data stream of the host
    entry: HostEntry
        The host

    Yields
    -------
    Any
        The data of the host
    """
    with sensor_registry.track_host(entry):
        async with streamcontext(source) as streamer:
            async for item in streamer:
                yield item
