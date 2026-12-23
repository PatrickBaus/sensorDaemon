"""
This is a wrapper for Tinkerforge devices.
"""

from __future__ import annotations

# pylint: disable=duplicate-code
import asyncio
import logging
import struct
from contextlib import aclosing, asynccontextmanager
from functools import partial
from types import TracebackType
from typing import Any, AsyncGenerator, AsyncIterable, AsyncIterator, Never, Self, TypeAlias, cast
from uuid import UUID

from aiostream import Stream, async_, pipable_operator, pipe, stream, streamcontext
from tinkerforge_async import FunctionNotSupportedError
from tinkerforge_async.devices import (
    AdvancedCallbackConfiguration,
    Device,
    InvalidSidError,
    SimpleCallbackConfiguration,
    ThresholdOption,
)

from async_event_bus import event_bus
from data_types import DataEvent
from device_presence import DevicePresence, unconfigured_device_uuid
from errors import ConfigurationError
from helper_functions import call_safely, context, create_device_function
from sensor_registry import SensorEntry, sensor_registry
from sensors.drivers.shared import DeviceStatus

# The errors a device function raises for an invalid configuration: a wrong number or type of arguments (TypeError), a
# value the device does not accept (ValueError, which includes InvalidSidError), a value that cannot be converted
# (ArithmeticError, e.g. decimal.InvalidOperation), or a value out of range of the Tinkerforge protocol (struct.error).
INVALID_CONFIGURATION_ERRORS = (TypeError, ValueError, ArithmeticError, struct.error)


def error_name(exc: BaseException) -> str:
    """Return the name of the exception class, e.g. ValueError or struct.error. Built-in names are not qualified."""
    cls = type(exc)
    return cls.__qualname__ if cls.__module__ == "builtins" else f"{cls.__module__}.{cls.__qualname__}"


class DeviceResetError(Exception):
    """
    Raised when a device no longer has the callback configuration, that was set by its sensor. It lost its state, e.g.
    because it was reset, so it has to be configured again.
    """


# The time in seconds between two checks, whether a device still has its callback configuration
MONITOR_INTERVAL = 1.0

# The callback configuration as returned by the devices. The Isolator Bricklet returns a SimpleCallbackConfiguration.
CallbackConfiguration: TypeAlias = AdvancedCallbackConfiguration | SimpleCallbackConfiguration


def enumeration_topic(uid: int, kind: str) -> str:
    """
    The event bus topic, on which the transport of a host tells the sensor of a device about its enumerations. The
    event is the uuid of the host, that sent the enumeration. A sensor ignores the events of other hosts, so an
    enumeration only affects the sensor of the host, that sent it, even if another host of this node has a device with
    the same uid.

    Parameters
    ----------
    uid: int
        The uid of the device
    kind: str
        "remove" for a DISCONNECTED enumeration or "available" for an AVAILABLE enumeration

    Returns
    -------
    str
        The topic, e.g. "nodes/tinkerforge/<uid>/remove"
    """
    return f"nodes/tinkerforge/{uid}/{kind}"


class UidClaims:  # pylint: disable=too-few-public-methods  # A registry with a single operation
    """
    The uids of the Tinkerforge devices served by this node. Only one sensor per uid is served at a time, even if
    several hosts of this node have a device with the same uid, e.g. because a uid was changed. The sensor, that claims
    a uid first, serves it. Another sensor with the same uid logs a warning once and waits, without registering itself,
    streaming data or announcing the device, until the uid is released. Then it takes over.
    """

    def __init__(self) -> None:
        self.__holders: dict[int, TinkerforgeSensor] = {}
        # Set, when the uid is released. A new event is created for each claim.
        self.__released: dict[int, asyncio.Event] = {}

    @asynccontextmanager
    async def claim(self, sensor: TinkerforgeSensor) -> AsyncIterator[None]:
        """
        Claim the uid of the sensor while the context is active. If it is claimed by another sensor, wait until it is
        released.

        Parameters
        ----------
        sensor: TinkerforgeSensor
            The sensor of the device
        """
        uid = sensor.device.uid
        warned = False
        while (holder := self.__holders.get(uid)) is not None:
            if not warned:
                logging.getLogger(__name__).warning(
                    "The Tinkerforge device with uid %i on host %s (%s) is already served by host %s (%s) of this "
                    "node. Two devices with the same uid cannot be served at the same time. It is served, when the "
                    "other device is gone.",
                    uid,
                    sensor.host,
                    sensor.host_label,
                    holder.host,
                    holder.host_label,
                )
                warned = True
            await self.__released[uid].wait()
        self.__holders[uid] = sensor
        self.__released[uid] = released = asyncio.Event()
        try:
            yield
        finally:
            del self.__holders[uid]
            del self.__released[uid]
            released.set()  # Wake up the sensors waiting for the uid. The first one to run claims it.


uid_claims = UidClaims()


@pipable_operator
async def claimed(source: AsyncIterable[Any], sensor: TinkerforgeSensor) -> AsyncGenerator[Any, None]:
    """
    Stream the source while the sensor holds the claim of its uid, see `UidClaims`.

    Parameters
    ----------
    source: AsyncIterable
        The data stream of the sensor. It is only started, once the uid is claimed.
    sensor: TinkerforgeSensor
        The sensor

    Yields
    ------
    Any
        The items of the source
    """
    async with uid_claims.claim(sensor):
        async with streamcontext(source) as streamer:
            async for item in streamer:
                yield item


class TinkerforgeSensor:
    """
    The sensor driver for a Tinkerforge brick or bricklet. It configures the device and streams its data. Only one
    sensor per uid is served by this node, see `UidClaims`. A sensor, whose uid is served by the sensor of another host,
    waits until it is released. Its host can still stop it while it waits, e.g. when the device is disconnected.
    """

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the sensor factory
        """
        return "tinkerforge2"

    @property
    def device(self) -> Device:
        """
        Returns
        -------
        Device
            The raw Tinkerforge sensor device
        """
        return self.__device

    @property
    def host(self) -> UUID | None:
        """
        Returns
        -------
        UUID or None
            The uuid of the host config of the transport, that found the device
        """
        return self.__host

    @property
    def host_label(self) -> str:
        """
        Returns
        -------
        str
            The label of the host config of the transport, that found the device
        """
        return self.__host_label

    @property
    def device_type(self) -> str:
        """
        Returns
        -------
        str
            The human-readable type of the brick or bricklet, its display name, e.g. "Temperature Bricklet 2.0" or
            "Master Brick"
        """
        return self.__device.DEVICE_DISPLAY_NAME

    @property
    def device_identifier(self) -> int:
        """
        Returns
        -------
        int
            The device identifier of the brick or bricklet in tinkerforge-async, published as `device_type` in its
            device info, e.g. 2113 for a Temperature Bricklet 2.0
        """
        return int(self.__device.DEVICE_IDENTIFIER.value)

    def __init__(self, device: Device, host: UUID | None = None, host_label: str = "") -> None:
        self.__device = device
        self.__host = host
        self.__host_label = host_label
        # The bricklet is announced as found by its host, by the id of its config or, while it has none, by the uuid
        # derived from its uid. Without a host, it is not announced.
        self.__presence = (
            None
            if host is None
            else DevicePresence(
                host_uuid=host,
                driver=self.device_type,
                uid=device.uid,
                unconfigured_uuid=unconfigured_device_uuid("tinkerforge", device.uid),
                device_type=self.device_identifier,
            )
        )
        self._logger = logging.getLogger(__name__)
        # The sensor is registered as connected while it is enumerated by its host
        self.__entry = SensorEntry(driver="tinkerforge", host=host, uid=device.uid)
        # True once the host reported the device as disconnected, i.e. it was unplugged on purpose
        self.__disconnected = False

    async def __aenter__(self) -> Self:
        # The status is registered per uid by the sensor, that serves the uid, see UidClaims
        event_bus.register(f"nodes/tinkerforge/{self.__device.uid}/status", self.__get_sensor_status)
        sensor_registry.add(self.__entry)
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        event_bus.unregister(f"nodes/tinkerforge/{self.__device.uid}/status")
        sensor_registry.remove(self.__entry)
        # A bricklet, that the host reported as disconnected, went away gracefully and is removed. Otherwise, e.g. after
        # an error or when it is replaced by a new sensor, it is offline, but its info is kept.
        if self.__presence is not None:
            self.__presence.lost(removed=self.__disconnected)

    def _disconnected(self) -> None:
        """The host reported the device as disconnected (EnumerationType.DISCONNECTED). The sensor shuts down."""
        self.__disconnected = True

    def _announce(self, config: dict[str, Any] | None) -> None:
        """
        Tell the presence publisher via the event bus, that the host found this device, that it has no config or that
        its config was removed. The device is announced by the id of its config, because the uid of a bricklet can be
        changed. A device without a config is announced as not configured, see DevicePresence.

        Parameters
        ----------
        config: dict or None
            The config of the device. None, if it has none or it was removed.
        """
        if self.__presence is not None:
            self.__presence.update(None if config is None else config["uuid"], config)

    async def __get_sensor_status(self) -> DeviceStatus:
        """
        Gather the device status and return it as a dataclass.
        Returns
        -------
        DeviceStatus
            A dataclass containing the device status
        """
        return DeviceStatus()

    @staticmethod
    def _stream_config_updates(sensor: TinkerforgeSensor) -> Stream[dict[str, Any]]:
        """
        Tries to fetch a config from the database. It also listens to 'nodes/tinkerforge/$UID/update' for new configs
        from the database.
        Parameters
        ----------
        sensor: TinkerforgeSensor
            The brick or bricklet for which to fetch a config from the database

        Returns
        -------
        Stream of dict or None
            A dict containing the configuration of the device. None first, if the database has no config for it, so
            that the device is announced as not configured.
        """
        return stream.chain(
            stream.call(
                call_safely,
                "db_tinkerforge_sensors/get_config",
                "db_tinkerforge_sensors/status_update",
                sensor.device.uid,
            ),
            stream.iterate(event_bus.subscribe(f"nodes/tinkerforge/{sensor.device.uid}/update")),
        )

    def stream_data(self) -> Stream[DataEvent]:
        """
        Generate the initial configuration of the sensor, configure it, and finally stream the data from the sensor.
        If there is a configuration update, reconfigure the sensor and start streaming again.
        Returns
        -------
        Stream of DataEvent
            The data from the device
        """
        # Generates the first configuration
        # Query the database and if it does not have a config for the sensor, wait until there is one

        data_stream = stream.chain(
            stream.just(self),
            # The host reported the device as disconnected. A sensor, that waits for its uid, stops waiting.
            stream.iterate(event_bus.subscribe(enumeration_topic(self.device.uid, "remove")))
            | pipe.filter(lambda host: host == self.__host)
            | pipe.take(1)
            | pipe.action(lambda _: self._disconnected())
            | pipe.map(lambda x: None),
        ) | pipe.switchmap(
            lambda sensor: (
                stream.empty()
                if sensor is None
                else (
                    self._stream_config_updates(sensor)
                    | pipe.switchmap(
                        lambda config: (
                            # The device has no config (yet)
                            stream.just(None)
                            if config is None
                            else stream.chain(
                                # First inject the initial config into the stream,
                                stream.just(config),
                                # then listen for remove events and map those to None (no config) to unregister
                                # the sensor
                                stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{config['uuid']}/remove"))[:1]
                                | pipe.map(lambda x: None),
                            )
                        )
                    )
                    | pipe.action(
                        lambda config: logging.getLogger(__name__).info(
                            "Got new configuration for: %s" if config is not None else "No configuration for: %s",
                            sensor.device,
                        )
                    )
                    | pipe.action(self._announce)
                    | pipe.map(self._create_config)
                    | pipe.action(self.__entry.configure)
                    | pipe.switchmap(
                        lambda config: (
                            stream.empty()
                            if config is None or not config["enabled"]
                            else (self._configure_and_stream(config))
                        )
                    )
                )
                # The sensor is registered and the device announced, while the sensor serves the uid
                | context.pipe(self) | claimed.pipe(self)
            )
        )

        return data_stream

    def _create_config(self, config: dict[str, Any] | None) -> dict[str, tuple[partial, float] | Any] | None:
        """
        Maps the 'on_connect' key of the config to functions provided by the Tinkerforge device.
        Parameters
        ----------
        config: dict or None
            A dict that contains the key 'on_connect' which defines function calls to be made on the self.device object.
            If None is given, None will be returned.

        Returns
        -------
        dict or None
            A dict containing a key called 'on_connect' that holds a tuple[partial, float], with partials that run on
            the self.device object with a timeout in seconds (float).
            Returns None if the config input parameter is None as well.
        """
        if config is None:
            return None
        try:
            on_connect = tuple(create_device_function(self.device, func_call) for func_call in config["on_connect"])
            config["on_connect"] = on_connect
        except ConfigurationError as exc:
            self._logger.error(
                "Invalid configuration for %s: %s. on_connect=%s", self.device, exc, config["on_connect"]
            )
            return None

        return config

    @staticmethod
    def _check_callback_configuration(
        sid: int, callback_config: CallbackConfiguration, current_config: CallbackConfiguration
    ) -> None:
        """
        Compare the callback configuration of the sensor `sid` with the one, that was set. A device, that was reset,
        has lost all of its settings, so a callback configuration, that is gone, stands for the whole device.

        Parameters
        ----------
        sid: int
            The secondary id of the sensor
        callback_config: AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The callback configuration as it was read from the device after it was configured
        current_config: AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The callback configuration, that the device has now

        Raises
        ------
        DeviceResetError
            If the device has another callback configuration
        """
        if current_config != callback_config:
            raise DeviceResetError(
                f"The callback configuration of sid {sid} changed, its period is {current_config.period} s "
                f"instead of {callback_config.period} s."
            )

    def _monitor_device(self, sid: int, callback_config: CallbackConfiguration) -> Stream[Never]:
        """
        Check regularly, whether the device was reset, e.g. by the user or after its firmware was updated. A device,
        that was reset, lost all of its settings and stopped sending data. There is no other way to learn about it:
        The device does not announce itself reliably with a CONNECTED enumeration, while requests are sent to it, and
        its answer to an enumeration request (AVAILABLE) is the same before and after a reset. So one of the settings
        written to the device is read back instead, the callback configuration of one of its sensors. There is one
        monitor per device, not one per sensor, because a reset always affects the whole device.

        Parameters
        ----------
        sid: int
            The secondary id of the sensor, whose callback configuration is read
        callback_config: AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The callback configuration as it was read from the device after it was configured

        Returns
        -------
        Stream
            A stream, that never produces a value. It fails with a DeviceResetError, if the device was reset.
        """
        # The type hints of filter() cannot express that dropping all items results in an empty stream
        return cast(
            Stream[Never],
            stream.repeat(self.device, interval=MONITOR_INTERVAL)  # TODO: make interval configurable
            # repeat() does not wait for the first item. Skip it, so a device, that never keeps its configuration, is
            # not configured in a tight loop.
            | pipe.skip(1)
            | pipe.map(async_(lambda device: device.get_callback_configuration(sid=sid)))
            | pipe.action(partial(self._check_callback_configuration, sid, callback_config))
            | pipe.filter(lambda _: False),
        )

    def _read_sensor(self, source_uuid: UUID, sid: int, unit: str, topic: str) -> Stream[DataEvent]:
        return stream.iterate(self.device.read_events(sids=(sid,))) | pipe.map(
            lambda item: DataEvent(sender=source_uuid, topic=topic, value=item.payload, sid=item.sid, unit=str(unit))
        )

    @staticmethod
    def _parse_callback_configuration(channel: dict[str, Any]) -> tuple[int, str, str, AdvancedCallbackConfiguration]:
        """

        Parameters
        ----------
        channel: dict
            A channel of the config: a dictionary containing the keys 'sid', 'interval' (in s),
            'trigger_only_on_change', 'unit', and 'topic'

        Returns
        -------
        tuple of int, str, str, AdvancedCallbackConfiguration:
            The sid is an int specifying the secondary id of the sensor in the tree below the node
            The unit is a str naming the unit of measurement of this sensor
            The topic is a str defining where to publish the data
            The callback_config is an AdvancedCallbackConfiguration that specifies the configuration of this sensor
        """
        callback_config = AdvancedCallbackConfiguration(
            period=channel["interval"],  # in s, like the database
            value_has_to_change=channel["trigger_only_on_change"],
            option=ThresholdOption.OFF,
            minimum=None,
            maximum=None,
        )
        return channel["sid"], channel["unit"], channel["topic"], callback_config

    async def _apply_callback_configuration(self, sid: int, config: CallbackConfiguration) -> None:
        """
        Configure the callback of the sensor `sid`. The arguments are passed explicitly, because a configuration read
        from the device has no threshold option (None) if the channel has no thresholds, and the Isolator Bricklet
        returns a SimpleCallbackConfiguration without thresholds at all.

        Parameters
        ----------
        sid: int
            The secondary id of the sensor
        config: AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The callback configuration
        """
        if isinstance(config, SimpleCallbackConfiguration):
            await self.device.set_callback_configuration(
                sid=sid, period=config.period, value_has_to_change=config.value_has_to_change
            )
            return
        await self.device.set_callback_configuration(
            sid=sid,
            period=config.period,
            value_has_to_change=config.value_has_to_change,
            option=ThresholdOption.OFF if config.option is None else config.option,
            minimum=config.minimum,
            maximum=config.maximum,
        )

    async def _set_callback_configuration(self, sid: int, unit: str, topic: str, config: AdvancedCallbackConfiguration):
        try:
            await self._apply_callback_configuration(sid, config)
        except InvalidSidError as exc:
            # The sid does not exist or has no callback configuration. Disable only this sensor.
            self._logger.error("Invalid configuration: %s Sensor disabled. Config: %s", exc, config)
            return stream.empty()
        remote_callback_config: CallbackConfiguration
        remote_callback_config = await self.device.get_callback_configuration(sid=sid)
        if remote_callback_config.period == 0:
            self._logger.warning(
                "Callback configuration for %s: sid=%i, config=%s failed. Source disabled.",
                self.device,
                sid,
                config,
            )
            return stream.empty()
        return stream.just((sid, unit, topic, remote_callback_config))

    async def _configure(self, config: dict[str, Any]) -> bool:
        """
        Configure the sensor by calling all 'on_connect' functions set in the config, in order and one at a time. An
        invalid function call is logged and the remaining calls are skipped.

        Parameters
        ----------
        config: dict[str, tuple[partial, float]]
            A config dict that contains the key 'on_connect', which holds the function and a timeout when calling it.

        Returns
        -------
        bool
            True if all functions were called successfully, False if one of them was rejected as invalid.

        Raises
        ------
        TimeoutError
            If the device does not answer in time. This is a problem of the connection, not of the configuration.
        """
        func: partial
        for func, timeout in config["on_connect"]:
            try:
                await asyncio.wait_for(func(), timeout)
            except INVALID_CONFIGURATION_ERRORS as exc:
                arguments = [repr(arg) for arg in func.args] + [
                    f"{key}={value!r}" for key, value in func.keywords.items()
                ]
                self._logger.error(
                    "Invalid configuration for %s: on_connect call %s(%s) failed with %s: %s. Sensor disabled.",
                    self.device,
                    func.func.__name__,
                    ", ".join(arguments),
                    error_name(exc),
                    exc,
                )
                return False
        return True

    def _configure_and_stream(
        self,
        config: dict[str, Any] | None,
    ) -> Stream[DataEvent]:
        if config is None:
            return stream.empty()
        # Run all config steps first. If the configuration is invalid, the sensor is disabled. Otherwise, read all
        # sensors of the bricklet and process them in parallel (flatten).
        configured: Stream[bool] = stream.call(self._configure, config)
        return stream.iterate(
            self._unless_unsupported(
                configured
                | pipe.switchmap(
                    lambda is_configured: self._stream_sensors(config) if is_configured else stream.empty()
                )
            )
        )

    async def _unless_unsupported(self, source: Stream[DataEvent]) -> AsyncGenerator[DataEvent, None]:
        """
        Stream the data of the device and configure it again, when it lost its configuration.

        A device, that was reset, is found by its monitor, see `_monitor_device()`. It is configured again at once,
        including its `on_connect` functions.

        A device, that rejects a function as not supported, only stops this sensor, not the connection to the host and
        the other devices of the host. A bricklet in bootloader mode, e.g. while it is flashed, rejects all functions
        of its firmware. The sensor configures the device again, when the device answers an enumeration of its host
        (AVAILABLE), which the transport requests regularly and publishes via the event bus. A device, that is still
        in bootloader mode, rejects the configuration again, which is only logged once. The device stays announced as
        found, because it is still connected. A new config is applied as well.

        A CONNECTED enumeration replaces the sensor, so it is configured again as well. A device sends it, when it has
        started, but it is not received reliably, while requests are sent to the device.

        Parameters
        ----------
        source: Stream of DataEvent
            The configuration and the data of the device. It is iterated again for each attempt.

        Yields
        ------
        DataEvent
            The data of the device
        """
        rejected = False  # True, while the device rejects its configuration. It is only reported once.
        while "the device has to be configured":
            try:
                async with streamcontext(source) as streamer:
                    async for item in streamer:
                        if rejected:
                            rejected = False
                            self._logger.info("%s accepts requests again. It was configured.", self.device)
                        yield item
                return
            except DeviceResetError as exc:
                self._logger.info("%s lost its configuration: %s Was it reset? Configuring it again.", self.device, exc)
                continue
            except FunctionNotSupportedError as exc:
                self._logger.log(
                    logging.DEBUG if rejected else logging.WARNING,
                    "%s rejected a request: %s Is it in bootloader mode, e.g. while it is flashed? The sensor is"
                    " configured again, when the device answers an enumeration, reconnects or its config changes.",
                    self.device,
                    exc,
                )
                rejected = True
            # The subscription is registered by anext() without yielding to the event loop, so no enumeration received
            # after the rejection is missed. An enumeration received before it is older than the rejection.
            async with aclosing(event_bus.subscribe(enumeration_topic(self.device.uid, "available"))) as enumerations:
                # Wait for an enumeration by the host of this sensor. Those of other hosts are ignored.
                async for host in enumerations:  # pragma: no branch  # The subscription never ends on its own
                    if host == self.__host:
                        break

    async def _configure_sensors(self, config: dict[str, Any]) -> list[tuple[int, str, str, CallbackConfiguration]]:
        """
        Configure the callbacks of all sensors of the bricklet.

        Parameters
        ----------
        config: dict
            The config of the device. Its key 'channels' holds the configs of the sensors, each with its sid.

        Returns
        -------
        list of tuple of int, str, str, AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The sid, the unit, the topic and the callback configuration of each sensor, that sends data. A sensor,
            that could not be configured, is left out.
        """
        return await stream.list(
            stream.iterate(config["channels"])
            | pipe.map(self._parse_callback_configuration)
            # The type hints of starmap() only accept variadic callables of the form f(arg, *args), not functions with
            # a fixed number of parameters.
            | pipe.starmap(self._set_callback_configuration)  # type: ignore[arg-type]
            | pipe.flatten()
        )

    def _read_sensors(
        self, config: dict[str, Any], sensors: list[tuple[int, str, str, CallbackConfiguration]]
    ) -> Stream[DataEvent]:
        """
        Stream the data of all sensors of the bricklet in parallel and watch the device for a reset.

        Parameters
        ----------
        config: dict
            The config of the device
        sensors: list of tuple of int, str, str, AdvancedCallbackConfiguration or SimpleCallbackConfiguration
            The sid, the unit, the topic and the callback configuration of each sensor, that sends data

        Returns
        -------
        Stream of DataEvent
            The data of the sensors. It fails with a DeviceResetError, if the device was reset.
        """
        if not sensors:
            if config["on_connect"]:
                # There is nothing, that can be read back from the device, because the on_connect functions only set
                # values.
                self._logger.info(
                    "%s has no sensor, that sends data. A reset of the device cannot be detected, so its on_connect"
                    " functions are not called again after a reset.",
                    self.device,
                )
            return stream.empty()
        # Any of the sensors will do, because a reset clears all callback configurations.
        monitored_sid, _, _, callback_config = sensors[0]
        return stream.merge(
            self._monitor_device(monitored_sid, callback_config),
            *(self._read_sensor(config["uuid"], sid, unit, topic) for sid, unit, topic, _ in sensors),
        )

    def _stream_sensors(self, config: dict[str, Any]) -> Stream[DataEvent]:
        """Configure the callbacks of all sensors of the bricklet and stream their data in parallel."""
        sensors: Stream[list[tuple[int, str, str, CallbackConfiguration]]]
        sensors = stream.call(self._configure_sensors, config)
        return sensors | pipe.switchmap(partial(self._read_sensors, config))
