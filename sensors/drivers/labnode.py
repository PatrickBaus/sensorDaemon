"""
This is a wrapper for LabNode devices.
"""

from __future__ import annotations

# pylint: disable=duplicate-code
import logging
from typing import Any
from uuid import UUID

from aiostream import Stream, pipe, stream
from labnode_async.labnode import Labnode

from async_event_bus import event_bus
from data_types import DataEvent
from device_presence import DevicePresence
from errors import ConfigurationError, SensorNotReady
from helper_functions import call_safely, create_device_function
from sensor_registry import SensorEntry, tracked


class LabnodeSensor:
    """The sensor driver for an APQ LabNode. It configures the LabNode and streams its data."""

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the sensor factory
        """
        return "labnode"

    def __init__(self, device: Labnode, host: UUID | None = None) -> None:
        self._device = device
        self.__uuid: UUID | None = None
        self.__serial: int | None = None
        self._logger = logging.getLogger(__name__)
        # The sensor is registered as connected while its data is streamed
        self.__entry = SensorEntry(driver="labnode", host=host)

    @property
    def device_type(self) -> str:
        """
        Returns
        -------
        str
            The human-readable type of the LabNode, published as `driver` in its device info, e.g. "PID Controller"
        """
        return self._device.device_name()

    @property
    def device_identifier(self) -> int:
        """
        Returns
        -------
        int
            The device identifier of the LabNode in labnode-async, published as `device_type` in its device info, e.g.
            0 for a PID Controller
        """
        return int(self._device.device_identifier())

    @property
    def uuid(self) -> UUID:
        """
        Returns
        -------
        UUID
            The uuid of the LabNode. The LabNode sensor configs in the database use it as their id.

        Raises
        ------
        SensorNotReady
            If the sensor was not enumerated yet
        """
        if self.__uuid is None:
            raise SensorNotReady("You must enumerate the sensor before reading its uuid.")
        return self.__uuid

    @property
    def serial(self) -> int:
        """
        Returns
        -------
        int
            The serial number of the LabNode, published as `uid` in its device info

        Raises
        ------
        SensorNotReady
            If the sensor was not enumerated yet
        """
        if self.__serial is None:
            raise SensorNotReady("You must enumerate the sensor before reading its serial number.")
        return self.__serial

    async def enumerate(self) -> None:
        """Query the device for its UUID and serial number. This function must be called before streaming data."""
        self.__uuid = await self._device.get_uuid()
        self.__serial = await self._device.get_serial()
        self.__entry.uuid = self.__uuid

    def stream_data(self, presence: DevicePresence | None = None) -> Stream[DataEvent]:
        """
        Generate the initial configuration of the sensor, configure it, and finally stream the data from the sensor.
        If there is a configuration update, reconfigure the sensor and start streaming again.

        Parameters
        ----------
        presence: DevicePresence or None
            The presence of the LabNode on its host. The label and enabled flag of each new config are announced with
            it. None, if the LabNode is not announced.

        Returns
        -------
        Stream of DataEvent
            The data from the device
        """
        # Generates the first configuration
        # Query the database and if it does not have a config for the sensor, wait until there is one

        data_stream = (
            stream.chain(
                stream.call(
                    call_safely, "db_labnode_sensors/get_config", "db_labnode_sensors/status_update", self.__uuid
                )
                | pipe.takewhile(lambda config: config is not None),
                stream.merge(
                    *[
                        stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{self.__uuid}/{action}"))
                        for action in ("add", "update")
                    ]
                ),
            )
            | pipe.action(
                lambda config: logging.getLogger(__name__).info(
                    "Got new configuration for: %s",
                    self._device,
                )
            )
            | pipe.action(lambda config: self._announce(presence, config))
            | pipe.map(self._create_config)
            | pipe.action(self.__entry.configure)
            | pipe.switchmap(
                lambda config: (
                    stream.empty() if config is None or not config["enabled"] else (self._configure_and_stream(config))
                )
            )
            | tracked.pipe(self.__entry)
        )

        return data_stream

    def _announce(self, presence: DevicePresence | None, config: Any) -> None:
        """
        Announce the label and the enabled flag of the config of the LabNode. A LabNode without a config is still
        present, because it uses its own uuid as the id of its config.

        Parameters
        ----------
        presence: DevicePresence or None
            The presence of the LabNode. None, if it is not announced.
        config: dict or None
            The config of the LabNode. None, if it has none (anymore).
        """
        if presence is not None:
            presence.update(self.__uuid, config)

    def _create_config(self, config: dict[str, Any] | None) -> dict[str, Any] | None:
        if config is None:
            return None
        # A channel is read by calling the function, whose id is the sid. Only the getters, which have negative ids,
        # return a value. Any other function would be called without its parameter, e.g. a reset.
        readable = {function.value: function.name for function in self._device.function_ids() if function.value < 0}
        not_readable = [channel["sid"] for channel in config["channels"] if channel["sid"] not in readable]
        if not_readable:
            self._logger.error(
                "Invalid configuration for %s: the sids %s are not the ids of functions, that read a value. Use one"
                " of: %s.",
                self._device,
                not_readable,
                ", ".join(f"{sid} ({name})" for sid, name in sorted(readable.items(), reverse=True)),
            )
            return None
        try:
            on_connect = tuple(create_device_function(self._device, func_call) for func_call in config["on_connect"])
            config["on_connect"] = on_connect
        except ConfigurationError as exc:
            self._logger.error(
                "Invalid configuration for %s: %s. on_connect=%s", self._device, exc, config["on_connect"]
            )
            config = None

        return config

    def _read_sensor(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self, sid: int, interval: float, unit: str, topic: str, timeout: float
    ) -> Stream[DataEvent]:
        if self.__uuid is None:
            raise SensorNotReady("You must enumerate the sensor before reading.")
        # The uuid is not None after enumerate(), which never resets it. The local variable keeps it narrowed in the
        # lambda below.
        uuid = self.__uuid
        return (
            stream.repeat(stream.call(self._device.get_by_function_id, function_id=sid), interval=interval)
            | pipe.concat(task_limit=1)
            | pipe.timeout(timeout)
            | pipe.map(lambda value: DataEvent(sender=uuid, topic=topic, value=value, sid=sid, unit=str(unit)))
        )

    @staticmethod
    def _parse_configuration(channel: dict[str, Any]):
        return channel["sid"], channel["interval"], channel["unit"], channel["topic"], channel["timeout"]

    def _configure_and_stream(self, config: dict[str, Any] | None) -> Stream[DataEvent]:
        if config is None:
            return stream.empty()
        # Run all config steps in order (concat) and one at a time (task_limit=1). Drop the output. There is
        # nothing to compare them to (filter => false), then read all sensors of the node and process them in
        # parallel (flatten).
        return stream.chain(
            stream.iterate(config["on_connect"])
            | pipe.starmap(lambda func, timeout: stream.just(func()) | pipe.timeout(timeout))
            | pipe.concat(task_limit=1)
            | pipe.filter(lambda result: False),
            # The type hints of starmap() only accept variadic callables of the form f(arg, *args), not functions
            # with a fixed number of parameters.
            stream.iterate(config["channels"])
            | pipe.map(self._parse_configuration)
            | pipe.starmap(self._read_sensor)  # type: ignore[arg-type]
            | pipe.flatten(),
        )
