"""
The registry of the sensors this Kraken node is currently connected to. The sensor drivers add themselves while they
are streaming and update their entry, when their configuration changes. The number of sensors is published
periodically to ``nodes/<node_id>/statistics/sensors`` as::

    {"connected": 12, "disabled": 1, "unconfigured": 2}

``connected`` counts the sensors, that are streaming data, ``disabled`` those, whose configuration is disabled and
``unconfigured`` those, that were found, but have no configuration, e.g. a Tinkerforge bricklet without a config in
the database.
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


class SensorRegistry:
    """Keeps track of the sensors this node is connected to."""

    def __init__(self) -> None:
        self.__sensors: dict[int, SensorEntry] = {}

    @property
    def sensors(self) -> list[SensorEntry]:
        """
        Returns
        -------
        list of SensorEntry
            The sensors this node is connected to
        """
        return list(self.__sensors.values())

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
            The number of connected, disabled and unconfigured sensors
        """
        sensors = self.sensors
        return {
            "connected": sum(1 for sensor in sensors if sensor.configured and sensor.enabled),
            "disabled": sum(1 for sensor in sensors if sensor.configured and not sensor.enabled),
            "unconfigured": sum(1 for sensor in sensors if not sensor.configured),
        }

    async def status(self) -> dict[str, Any]:
        """
        A detail provider, that reports the number of sensors.

        Returns
        -------
        dict
            The number of sensors, see the module documentation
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
