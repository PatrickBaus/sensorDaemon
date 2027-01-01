"""
This is the generic driver mixin, which adds the streaming interface to device drivers like the SCPI driver.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from functools import partial
from typing import Any, AsyncGenerator, AsyncIterable, Callable, Iterable, Never, cast

from aiostream import Stream, pipable_operator, pipe, stream, streamcontext

from async_event_bus import event_bus
from data_types import DataEvent
from device_presence import DevicePresence
from errors import ConfigurationError
from helper_functions import (
    FunctionCallConfig,
    catch,
    create_device_function,
    finally_action,
    is_command,
    is_query,
    retry,
    timeout_with_reason,
)
from sensor_registry import SensorEntry, tracked


@pipable_operator
async def call_after_each(source: AsyncIterable[Any], calls: AsyncIterable[Any]) -> AsyncGenerator[Any, None]:
    """
    Forward the items of a stream and iterate `calls` after each item, before the next item is requested from the
    source.

    Parameters
    ----------
    source: AsyncIterable
        The source stream
    calls: AsyncIterable
        A stream that is iterated (and its results dropped) after each item of the source

    Yields
    -------
    Any
        The items of the source stream
    """
    async with streamcontext(source) as streamer:
        async for item in streamer:
            yield item
            async with streamcontext(calls) as calls_streamer:
                async for _ in calls_streamer:
                    pass


class GenericDriverMixin:
    """This mixin adds the streaming interface to a driver class."""

    def __init__(self, uuid, *args: Any, **kwargs: Any) -> None:
        self.__uuid = uuid
        # A mixin comes before the base class in the method resolution order, so the base class gets the other arguments
        super().__init__(*args, **kwargs)

    async def _clean_up(self, funcs):
        results = await asyncio.gather(
            *[asyncio.wait_for(func(), timeout) for func, timeout in funcs], return_exceptions=True
        )
        for result in results:
            if isinstance(result, Exception):
                logging.getLogger(__name__).error("Error during shutdown of: %s", self, exc_info=result)

    def _call_functions(self, funcs: Iterable[tuple[partial, float]]) -> Stream[Never]:
        """
        Call the functions one after another, each with its own timeout, and drop their results.

        Parameters
        ----------
        funcs: Iterable of tuple of partial and float
            The functions to call and their timeouts in seconds

        Returns
        -------
        Stream
            An empty stream that calls the functions when iterated.
        """
        # The type hints of starmap() require tuples with a single item type, so widen the (function, timeout) tuples
        calls: Stream[tuple[Any, ...]] = stream.iterate(funcs)
        # The type hints of filter() cannot express that dropping all items results in an empty stream
        return cast(
            Stream[Never],
            calls
            | pipe.starmap(lambda func, timeout: stream.just(func()) | self._timeout(func, timeout))
            | pipe.concat(task_limit=1)
            | pipe.filter(lambda result: False),
        )

    def _timeout(self, func: partial, timeout: float | None) -> Callable[[AsyncIterable[Any]], Stream[Any]]:
        """
        A timeout for a call to the device. When it expires, the TimeoutError names the device, the function and the
        timeout, which are logged when the connection is closed.

        Parameters
        ----------
        func: partial
            The function called
        timeout: float or None
            The timeout in seconds from the config

        Returns
        -------
        Callable
            The pipable timeout operator
        """
        return timeout_with_reason.pipe(
            timeout, lambda: f"{self}: {func.func.__name__}() got no reply within the timeout of {timeout} s"
        )

    def _with_after_read(self, read_stream, config: dict[str, Any]):
        """
        Call the 'on_after_read' functions of the config after the data of a read has been streamed.

        Parameters
        ----------
        read_stream: Stream
            The data of a single read
        config: dict
            The device config that may contain the key 'on_after_read'

        Returns
        -------
        Stream
            The data of the read followed by the calls to the 'on_after_read' functions
        """
        after_read = config.get("on_after_read")
        if not after_read:
            return read_stream
        return stream.chain(read_stream, self._call_functions(after_read))

    def _read_device(self, config: dict[str, Any]) -> Stream[tuple[int, Any]]:
        on_read: partial
        timeout: float
        on_read, timeout = config["on_read"]
        if inspect.isasyncgenfunction(on_read.func):
            data_stream = (
                stream.iterate(on_read()) | pipe.map(lambda value: (0, value)) | self._timeout(on_read, timeout)
            )
            if config.get("on_after_read"):
                # Call the 'on_after_read' functions after each value produced by the generator
                data_stream = data_stream | call_after_each.pipe(self._call_functions(config["on_after_read"]))
            return data_stream | retry.pipe(
                (ValueError,), config["interval"], action=lambda exc: self.log_error(exc, msg="Retrying.")
            )
        return (
            stream.repeat(config["on_read"], interval=config["interval"])  # Repeat query to on_read at interval
            | pipe.starmap(
                lambda func, timeout: self._with_after_read(
                    stream.just(func())  # Get the results of the query (a mapping/list)
                    | pipe.concatmap(stream.iterate)  # iterate the results
                    | pipe.enumerate()  # add the sid for each result in order
                    | self._timeout(func, timeout),  # time out if no result is produced within the deadline
                    config,
                )
            )
            | pipe.concat(task_limit=1)
            | retry.pipe((ValueError,), config["interval"], action=lambda exc: self.log_error(exc, msg="Retrying."))
        )

    def on_error(self, exc: BaseException) -> Stream[Never]:
        """
        Log an error raised while streaming and stop the device.

        Parameters
        ----------
        exc: BaseException
            The exception that was raised

        Returns
        -------
        Stream
            An empty stream that terminates without generating a value.
        """
        self.log_error(exc, "Terminating device.")
        return stream.empty()

    def log_error(self, exc: BaseException, msg: str | None = None):
        """
        Log an error that occurred while reading from the device.

        Parameters
        ----------
        exc : BaseException
            The exception that caused the error.
        msg : str, optional
            Additional information to include in the log message.
            If ``None`` or an empty string, no additional message is logged.
        """
        if msg:
            logging.getLogger(__name__).error("Error while reading %s. Error: %s. %s", self, exc, msg)
        else:
            logging.getLogger(__name__).error("Error while reading %s. Error: %s", self, exc)

    @staticmethod
    def _channels(config: dict[str, Any]) -> dict[int, tuple[str, str]]:
        """
        The topic and the unit of each reading by its sid, from the channels of the config.

        Parameters
        ----------
        config: dict
            The device config

        Returns
        -------
        dict of int and tuple of str and str
            The topic and the unit by the sid
        """
        return {channel["sid"]: (channel["topic"], channel["unit"]) for channel in config["channels"]}

    def _has_channel(self, channels: dict[int, tuple[str, str]], dropped: set[int], data: tuple[int, Any]) -> bool:
        """
        Check whether a reading has a channel. A reading without one is dropped. This is logged once per sid and config.

        Parameters
        ----------
        channels: dict of int and tuple of str and str
            The topic and the unit by the sid
        dropped: set of int
            The sids dropped so far with this config. The sid of a reading, that is dropped, is added.
        data: tuple of int and Any
            The sid and the value of the reading

        Returns
        -------
        bool
            True if the reading has a channel and is published
        """
        sid = data[0]
        if sid in channels:
            return True
        if sid not in dropped:
            dropped.add(sid)
            logging.getLogger(__name__).warning(
                "%s returned a reading with sid %i, which has no channel in its config. The reading is not published."
                " Add a channel with this sid to the sensor config to publish it.",
                self,
                sid,
            )
        return False

    def _configure_and_stream(self, config: dict[str, Any]) -> Stream[DataEvent]:
        if config is None:
            return stream.empty()
        channels = self._channels(config)
        # Run all config steps in order (concat) and one at a time (task_limit=1). Drop the output. There is nothing to
        # compare them to (filter => false), then read the device.
        config_stream = stream.chain(
            stream.iterate(config["on_connect"])
            | pipe.starmap(lambda func, timeout: stream.just(func()) | self._timeout(func, timeout))
            | pipe.concat(task_limit=1)
            | pipe.filter(lambda result: False),
            self._read_device(config)
            | catch.pipe(ValueError, on_exc=self.on_error)
            | pipe.filter(partial(self._has_channel, channels, set()))
            | pipe.starmap(
                lambda sid, item: DataEvent(
                    sender=config["uuid"], topic=channels[sid][0], value=item, sid=sid, unit=channels[sid][1]
                )
            )
            | finally_action.pipe(stream.call(self._clean_up, config["on_disconnect"])),
        ) | catch.pipe(TypeError, on_exc=self.on_error)

        return config_stream

    def _create_function(
        self, func_call: FunctionCallConfig, is_valid: Callable[[Callable[..., Any]], bool]
    ) -> tuple[partial, float]:
        """
        Create a function call of the device from the config. The functions of this mixin stream the data. They are not
        functions of the device.

        Parameters
        ----------
        func_call: dict
            The function call as stored in the config
        is_valid: Callable
            Checks whether the function can be used for its purpose

        Returns
        -------
        tuple of partial and float
            The function call and the timeout

        Raises
        ------
        ConfigurationError
            If the function call does not fit the device
        """
        if hasattr(GenericDriverMixin, func_call["function"]):
            raise ConfigurationError(f"'{func_call['function']}' is not a function of the device")
        return create_device_function(self, func_call, is_valid)

    def _parse_config(self, config: dict[str, Any]) -> dict[str, Any] | None:
        """
        Replace the function calls of a config by the functions of the device.

        Parameters
        ----------
        config: dict or None
            The config of the device

        Returns
        -------
        dict or None
            The config with the functions. None, if there is no config or a function call does not fit the device.
        """
        if config is None:
            return None
        try:
            config["on_connect"] = tuple(self._create_function(call, is_command) for call in config["on_connect"])
            # The functions are awaited concurrently during the shutdown, so they must be coroutine functions
            config["on_disconnect"] = tuple(
                self._create_function(call, inspect.iscoroutinefunction) for call in config["on_disconnect"]
            )
            config["on_read"] = self._create_function(config["on_read"], is_query)
            config["on_after_read"] = tuple(self._create_function(call, is_command) for call in config["on_after_read"])
        except ConfigurationError as exc:
            logging.getLogger(__name__).error("Invalid configuration for %s: %s. config=%s", self, exc, config)
            return None

        return config

    def _log_config_progress(self, config: dict[str, Any] | None):
        if config is None:
            logging.getLogger(__name__).info("Invalid configuration for: %s.", self)
        else:
            if config["enabled"]:
                logging.getLogger(__name__).info("Enabling device: %s.", self)
            else:
                logging.getLogger(__name__).info("Disabling device: %s.", self)

    def stream_data(self, initial_config: dict[str, Any], presence: DevicePresence | None = None) -> Stream[DataEvent]:
        """
        Stream the data of the sensor. It is configured again with every new config.

        Parameters
        ----------
        initial_config: dict
            The config of the sensor to start with
        presence: DevicePresence or None
            Announces the sensor as found by its host, while its data is streamed and it has a config

        Returns
        -------
        Stream of DataEvent
            The data of the sensor
        """
        # The sensor is registered as connected while its data is streamed
        entry = SensorEntry(
            driver=initial_config.get("driver", type(self).__name__),
            host=initial_config.get("host"),
            uuid=self.__uuid,
            label=initial_config.get("label"),
        )
        data_stream = (
            stream.chain(
                stream.just(initial_config), stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{self.__uuid}/update"))
            )
            | pipe.action(
                lambda config: (
                    logging.getLogger(__name__).info("Got new configuration for: %s.", self)
                    if config is not None
                    else logging.getLogger(__name__).info("Removed configuration for: %s.", self)
                )
            )
            | pipe.action(lambda config: self._announce(presence, config))
            # The sensor stops, once its config was removed. A new config is given to a new sensor by the transport.
            | pipe.until(lambda config: config is None)
            | pipe.map(self._parse_config)
            | pipe.action(entry.configure)
            | pipe.action(self._log_config_progress)
            | pipe.switchmap(
                lambda config: (
                    stream.empty() if config is None or not config["enabled"] else (self._configure_and_stream(config))
                )
            )
            | tracked.pipe(entry)
            # The sensor stopped, e.g. because the connection to its host was closed. It is offline, its config is kept.
            | finally_action.pipe(lambda: self._lost(presence))
        )

        return data_stream

    @staticmethod
    def _lost(presence: DevicePresence | None) -> None:
        """
        Announce the sensor as gone, because its stream stopped, e.g. because the connection to its host was closed.

        Parameters
        ----------
        presence: DevicePresence or None
            The presence of the sensor. None, if it is not announced.
        """
        if presence is not None:
            presence.lost()

    def _announce(self, presence: DevicePresence | None, config: Any) -> None:
        """
        Announce the sensor as found by its host with the id of its config, or as gone, if it has no config.

        Parameters
        ----------
        presence: DevicePresence or None
            The presence of the sensor. None, if it is not announced.
        config: dict or None
            The config of the sensor. None, if it has none (anymore).
        """
        if presence is not None:
            presence.update(None if config is None else self.__uuid, config)
