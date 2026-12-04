"""
The registry of the sensors this Kraken node is currently connected to and of the sensor hosts it serves. The sensor
drivers add themselves while they are streaming and update their entry, when their configuration changes. The host
manager adds the hosts assigned to this node while it serves them. The sensors are published periodically to
``nodes/<node_id>/statistics/sensors`` as::

    {
        "connected": 12,
        "disabled": 1,
        "unconfigured": 2,
        "unconnected": 1,
        "connected_sensors": [
            {
                "uuid": "…",
                "label": "Lab temperature",
                "driver": "tinkerforge",
                "host": "…",
                "uid": 12345,
                "configured": true,
                "enabled": true,
                "since": 1700000000.0
            }
        ],
        "unconnected_hosts": [
            {"host": "…", "label": "Lab DMM", "driver": "generic_ethernet2", "uri": "192.168.1.50:5025"}
        ]
    }

``connected`` counts the sensors, that are streaming data, ``disabled`` those, whose configuration is disabled and
``unconfigured`` those, that were found, but have no configuration, e.g. a Tinkerforge bricklet without a config in
the database. The list of connected sensors contains all of them. ``unconnected`` are the hosts served by this node,
that have no sensor connected, e.g. because the host is unreachable. Sensors, that are discovered by their uid, like
Tinkerforge bricklets, can be connected to any host of any node. Therefore, a missing bricklet can only be found by
comparing the configured bricklets with the connected sensors of all nodes.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, AsyncIterable, Iterator
from uuid import UUID

from aiostream import pipable_operator, streamcontext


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

    def as_dict(self) -> dict[str, Any]:
        """
        Returns
        -------
        dict
            The entry as it is published in the status of the node
        """
        return {
            "uuid": None if self.uuid is None else str(self.uuid),
            "label": self.label,
            "driver": self.driver,
            "host": None if self.host is None else str(self.host),
            "uid": self.uid,
            "configured": self.configured,
            "enabled": self.enabled,
            "since": self.since,
        }


@dataclass(eq=False)
class HostEntry:
    """
    A sensor host (transport), that is served by this node.

    Parameters
    ----------
    uuid: UUID or None
        The id of the host
    driver: str
        The driver of the host
    label: str or None
        The label of the host
    uri: str or None
        The address of the host, e.g. "192.168.1.50:5025"
    """

    uuid: UUID | None
    driver: str
    label: str | None = None
    uri: str | None = None

    @classmethod
    def from_transport(cls, transport: Any) -> HostEntry:
        """
        Create the entry of a transport.

        Parameters
        ----------
        transport: Any
            The transport of the host

        Returns
        -------
        HostEntry
            The entry
        """
        driver = transport.driver() if hasattr(transport, "driver") else type(transport).__name__
        return cls(
            uuid=getattr(transport, "uuid", None),
            driver=driver,
            label=getattr(transport, "label", None),
            uri=getattr(transport, "uri", None),
        )

    def as_dict(self) -> dict[str, Any]:
        """
        Returns
        -------
        dict
            The entry as it is published in the status of the node
        """
        return {
            "host": None if self.uuid is None else str(self.uuid),
            "label": self.label,
            "driver": self.driver,
            "uri": self.uri,
        }


class SensorRegistry:
    """Keeps track of the sensors this node is connected to."""

    def __init__(self) -> None:
        self.__sensors: dict[int, SensorEntry] = {}
        self.__hosts: dict[int, HostEntry] = {}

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
        Add a host to the registry while the context is active.

        Parameters
        ----------
        entry: HostEntry
            The host

        Yields
        ------
        HostEntry
            The host
        """
        self.__hosts[id(entry)] = entry
        try:
            yield entry
        finally:
            self.__hosts.pop(id(entry), None)

    def unconnected_hosts(self) -> list[HostEntry]:
        """
        Returns
        -------
        list of HostEntry
            The hosts served by this node, that have no sensor connected
        """
        hosts_with_sensors = {sensor.host for sensor in self.sensors}
        return [host for host in self.hosts if host.uuid not in hosts_with_sensors]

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
            The number of connected, disabled and unconfigured sensors and of the hosts without a connected sensor
        """
        sensors = self.sensors
        return {
            "connected": sum(1 for sensor in sensors if sensor.configured and sensor.enabled),
            "disabled": sum(1 for sensor in sensors if sensor.configured and not sensor.enabled),
            "unconfigured": sum(1 for sensor in sensors if not sensor.configured),
            "unconnected": len(self.unconnected_hosts()),
        }

    async def status(self) -> dict[str, Any]:
        """
        A detail provider, that reports the sensors.

        Returns
        -------
        dict
            The number of sensors and the lists of the connected sensors and the unconnected hosts, see the module
            documentation
        """
        sensors = sorted(
            self.sensors, key=lambda sensor: (sensor.driver, sensor.label or "", sensor.uid or 0, str(sensor.uuid))
        )
        hosts = sorted(self.unconnected_hosts(), key=lambda host: (host.driver, host.label or "", str(host.uuid)))
        return {
            **self.counts(),
            "connected_sensors": [sensor.as_dict() for sensor in sensors],
            "unconnected_hosts": [host.as_dict() for host in hosts],
        }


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
    Add a host to the registry while its data is streamed.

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
