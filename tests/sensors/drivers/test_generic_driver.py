"""Unit tests for the generic driver mixin."""

# Test fixtures intentionally exercise protected implementation details and share
# fixture names with test parameters. Helper classes also intentionally have few
# public methods, so these Pylint checks are not useful for this test module.
# pylint: disable=protected-access,redefined-outer-name,too-few-public-methods

import asyncio
import inspect
from functools import partial
from unittest.mock import AsyncMock, Mock, call
from uuid import UUID

import pytest
from aiostream import operator, pipe

from errors import ConfigurationError
from sensors.drivers import generic_driver
from sensors.drivers.generic_driver import GenericDriverMixin
from sensors.drivers.generic_scpi_driver import GenericScpiDriver
from sensors.drivers.hp3478a_driver import Hp3478ADriver


class DriverUnderTest(GenericDriverMixin):
    """Test DriverUnderTest behavior."""

    def __init__(self, uuid="test-uuid"):
        """Provide a test helper."""
        super().__init__(uuid)

    def __str__(self):
        """Provide a test helper."""
        return "Test driver"


class Pipeable:
    """Minimal stand-in for an aiostream Stream used by construction tests."""

    def __or__(self, other):
        """Provide a test helper."""
        return self


class FakeStream:
    """Test FakeStream behavior."""

    def __init__(self):
        """Provide a test helper."""
        self.calls = []

    def empty(self):
        """Provide a test helper."""
        self.calls.append(("empty", (), {}))
        return Pipeable()

    def iterate(self, *args, **kwargs):
        """Provide a test helper."""
        self.calls.append(("iterate", args, kwargs))
        return Pipeable()

    def repeat(self, *args, **kwargs):
        """Provide a test helper."""
        self.calls.append(("repeat", args, kwargs))
        return Pipeable()

    def just(self, *args, **kwargs):
        """Provide a test helper."""
        self.calls.append(("just", args, kwargs))
        return Pipeable()

    def chain(self, *args, **kwargs):
        """Provide a test helper."""
        self.calls.append(("chain", args, kwargs))
        return Pipeable()


class FakePipe:
    """Test FakePipe behavior."""

    def __init__(self):
        """Provide a test helper."""
        self.calls = []

    def __getattr__(self, name):
        """Provide a test helper."""

        def operator(*args, **kwargs):
            """Provide a test helper."""
            self.calls.append((name, args, kwargs))
            return Pipeable()

        return operator


@pytest.fixture
def driver():
    """Provide a fixture for the tests."""
    return DriverUnderTest()


class TestGenericDriverMixin:
    """Test TestGenericDriverMixin behavior."""

    def test_init_stores_uuid_and_calls_super(self, driver):
        """Test init stores uuid and calls super."""
        assert driver._GenericDriverMixin__uuid == "test-uuid"

    def test_parse_config_none_returns_none(self, driver):
        """Test parse config none returns none."""
        assert driver._parse_config(None) is None

    def test_parse_config_converts_function_calls(self, driver, monkeypatch):
        """Test parse config converts function calls."""
        calls = []

        def create_device_function(device, func_call, _is_valid):
            """Provide a test helper."""
            calls.append((device, func_call))
            return partial(lambda *args, **kwargs: None), func_call["timeout"]

        monkeypatch.setattr(generic_driver, "create_device_function", create_device_function)
        config = {
            "on_connect": [{"function": "connect", "timeout": 1}],
            "on_disconnect": [{"function": "disconnect", "timeout": 2}],
            "on_read": {"function": "read", "timeout": 3},
            "on_after_read": [{"function": "after", "timeout": 4}],
        }

        result = driver._parse_config(config)

        assert result is config
        assert len(calls) == 4
        assert isinstance(config["on_connect"], tuple)
        assert isinstance(config["on_disconnect"], tuple)
        assert isinstance(config["on_after_read"], tuple)
        assert isinstance(config["on_read"], tuple)

    def test_parse_config_returns_none_on_configuration_error(self, driver, monkeypatch, caplog):
        """Test parse config returns none on configuration error."""

        def create_device_function(*args):
            """Provide a test helper."""
            raise ConfigurationError("bad function")

        monkeypatch.setattr(generic_driver, "create_device_function", create_device_function)

        config = {
            "on_connect": [],
            "on_disconnect": [],
            "on_read": {"function": "missing", "timeout": 1},
            "on_after_read": [],
        }

        with caplog.at_level("ERROR"):
            assert driver._parse_config(config) is None

        assert "Invalid configuration" in caplog.text

    @pytest.mark.asyncio
    async def test_clean_up_calls_all_functions_with_individual_timeouts(self, driver):
        """Test clean up calls all functions with individual timeouts."""
        first = AsyncMock()
        second = AsyncMock()

        await driver._clean_up([(first, 1.0), (second, 2.0)])

        first.assert_awaited_once()
        second.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_clean_up_logs_exceptions_and_continues(self, driver, caplog):
        """Test clean up logs exceptions and continues."""
        failing = AsyncMock(side_effect=RuntimeError("shutdown failed"))
        succeeding = AsyncMock()

        with caplog.at_level("ERROR"):
            await driver._clean_up([(failing, 1.0), (succeeding, 1.0)])

        succeeding.assert_awaited_once()
        assert "Error during shutdown" in caplog.text

    @pytest.mark.asyncio
    async def test_clean_up_applies_timeout(self, driver):
        """Test clean up applies timeout."""

        async def never_finishes():
            """Provide a test helper."""
            await asyncio.sleep(10)

        wait_for = Mock()

        async def fake_wait_for(awaitable, timeout):
            """Provide a test helper."""
            wait_for(awaitable, timeout)
            awaitable.close()
            raise asyncio.TimeoutError

        monkeypatch = pytest.MonkeyPatch()
        monkeypatch.setattr(generic_driver.asyncio, "wait_for", fake_wait_for)
        try:
            await driver._clean_up([(never_finishes, 0.25)])
        finally:
            monkeypatch.undo()

        wait_for.assert_called_once()
        assert wait_for.call_args.args[1] == 0.25

    def test_on_error_returns_empty_stream(self, driver, monkeypatch):
        """Test on error returns empty stream."""
        empty = Mock(return_value="empty-stream")
        monkeypatch.setattr(generic_driver.stream, "empty", empty)

        result = driver.on_error(ValueError("read failed"))

        assert result == "empty-stream"
        empty.assert_called_once_with()

    def test_configure_and_stream_none_returns_empty_stream(self, driver, monkeypatch):
        """Test configure and stream none returns empty stream."""
        empty = Mock(return_value="empty-stream")
        monkeypatch.setattr(generic_driver.stream, "empty", empty)

        assert driver._configure_and_stream(None) == "empty-stream"
        empty.assert_called_once_with()

    def test_log_config_progress_none(self, driver, caplog):
        """Test log config progress none."""
        with caplog.at_level("INFO"):
            driver._log_config_progress(None)
        assert "Invalid configuration" in caplog.text

    @pytest.mark.parametrize("enabled", [True, False])
    def test_log_config_progress_enabled_state(self, driver, caplog, enabled):
        """Test log config progress enabled state."""
        config = {"enabled": enabled}
        with caplog.at_level("INFO"):
            driver._log_config_progress(config)

        expected = "Enabling device" if enabled else "Disabling device"
        assert expected in caplog.text

    def test_read_device_async_generator_callback(self, driver, monkeypatch):
        """Test read device async generator callback."""
        stream_mock = FakeStream()
        pipe_mock = FakePipe()
        monkeypatch.setattr(generic_driver, "stream", stream_mock)
        monkeypatch.setattr(generic_driver, "pipe", pipe_mock)

        async def read_generator():
            """Provide a test helper."""
            yield 42

        on_read = partial(read_generator)
        config = {"on_read": (on_read, 0.75), "interval": 10}
        timeouts = []

        def fake_timeout(func, timeout):
            timeouts.append((func, timeout))
            return Pipeable()

        monkeypatch.setattr(driver, "_timeout", fake_timeout)

        result = driver._read_device(config)

        assert isinstance(result, Pipeable)
        assert stream_mock.calls[0][0] == "iterate"
        assert inspect.isasyncgen(stream_mock.calls[0][1][0])
        assert ("map",) == tuple(x[:1] for x in pipe_mock.calls)[0]
        assert timeouts == [(on_read, 0.75)]

    def test_read_device_regular_callback(self, driver, monkeypatch):
        """Test read device regular callback."""
        stream_mock = FakeStream()
        pipe_mock = FakePipe()
        monkeypatch.setattr(generic_driver, "stream", stream_mock)
        monkeypatch.setattr(generic_driver, "pipe", pipe_mock)

        on_read = partial(lambda: [1, 2, 3])
        config = {"on_read": (on_read, 0.5), "interval": 2.0}
        timeouts = []

        def fake_timeout(func, timeout):
            timeouts.append((func, timeout))
            return Pipeable()

        monkeypatch.setattr(driver, "_timeout", fake_timeout)

        result = driver._read_device(config)

        assert isinstance(result, Pipeable)
        assert stream_mock.calls[0] == ("repeat", ((on_read, 0.5),), {"interval": 2.0})
        operator_names = [name for name, _, _ in pipe_mock.calls]
        assert operator_names == ["starmap", "concat"]

        # The per-read timeout is created inside the starmap callback, not while
        # constructing the outer stream. Execute that callback to verify it.
        starmap_callback = pipe_mock.calls[0][1][0]
        pipe_mock.calls.clear()
        starmap_callback(on_read, 0.5)
        assert [name for name, _, _ in pipe_mock.calls] == [
            "concatmap",
            "enumerate",
        ]
        assert timeouts == [(on_read, 0.5)]

    def test_stream_data_builds_stream_for_initial_config(self, driver, monkeypatch):
        """Test stream data builds stream for initial config."""
        stream_mock = FakeStream()
        pipe_mock = FakePipe()
        monkeypatch.setattr(generic_driver, "stream", stream_mock)
        monkeypatch.setattr(generic_driver, "pipe", pipe_mock)

        subscribe = Mock(return_value=iter(()))
        monkeypatch.setattr(generic_driver.event_bus, "subscribe", subscribe)

        result = driver.stream_data({"enabled": False})

        assert isinstance(result, Pipeable)
        assert subscribe.call_args == call("nodes/by_uuid/test-uuid/update")
        assert any(name == "chain" for name, _, _ in stream_mock.calls)
        assert any(name == "switchmap" for name, _, _ in pipe_mock.calls)

    def test_stream_data_uses_uuid_in_subscription_topic(self, monkeypatch):
        """Test stream data uses uuid in subscription topic."""
        driver = DriverUnderTest(uuid="abc-123")
        stream_mock = FakeStream()
        pipe_mock = FakePipe()
        monkeypatch.setattr(generic_driver, "stream", stream_mock)
        monkeypatch.setattr(generic_driver, "pipe", pipe_mock)
        subscribe = Mock(return_value=iter(()))
        monkeypatch.setattr(generic_driver.event_bus, "subscribe", subscribe)

        driver.stream_data({"enabled": False})

        subscribe.assert_called_once_with("nodes/by_uuid/abc-123/update")

    def test_the_sensor_is_announced_with_the_id_of_its_config(self):
        """
        While it has a config, the sensor is announced with the id of its config and the config itself, so that its
        label and enabled flag are announced as well. Without a presence, it is not announced.
        """
        driver = DriverUnderTest(uuid="abc-123")
        presence = Mock()
        driver._announce(presence, {"enabled": True})  # pylint: disable=protected-access
        driver._announce(presence, None)  # pylint: disable=protected-access
        driver._announce(None, {"enabled": True})  # pylint: disable=protected-access
        assert presence.update.call_args_list == [call("abc-123", {"enabled": True}), call(None, None)]
        # A stopped sensor is gone, but not removed
        driver._lost(presence)  # pylint: disable=protected-access
        driver._lost(None)  # pylint: disable=protected-access
        presence.lost.assert_called_once_with()


class TestConfigureAndStreamBehavior:
    """Test TestConfigureAndStreamBehavior behavior."""

    def test_parse_config_preserves_original_function_call_arguments(self, driver, monkeypatch):
        """Test parse config preserves original function call arguments."""
        created = []

        def factory(_device, func_call, _is_valid):
            """Provide a test helper."""
            created.append(func_call)
            return partial(lambda: None), 1.0

        monkeypatch.setattr(generic_driver, "create_device_function", factory)
        config = {
            "on_connect": [{"function": "a", "args": [1], "kwargs": {"x": 2}, "timeout": 3}],
            "on_disconnect": [],
            "on_read": {"function": "b", "timeout": 4},
            "on_after_read": [],
        }

        driver._parse_config(config)

        assert created[0]["args"] == [1]
        assert created[0]["kwargs"] == {"x": 2}


def generic_config(**calls):
    """The function calls of a config, that is valid for the SCPI driver, updated with `calls`."""
    return {
        "on_connect": [],
        "on_read": {"function": "query_number", "args": ["MEAS?"], "kwargs": {}, "timeout": 1},
        "on_after_read": [],
        "on_disconnect": [],
    } | calls


def function_call(function, *args, **kwargs):
    """A function call as stored in the database."""
    return {"function": function, "args": list(args), "kwargs": kwargs, "timeout": 1}


NTC_PARAMETERS = function_call("set_ntc_parameters", 1.0, 2.0, 3.0, 4.0, 5.0)


class TestFunctionsOfTheDrivers:
    """The function calls of a config are checked against the functions of the real drivers."""

    @pytest.mark.parametrize(
        "driver_class, config",
        [
            (
                GenericScpiDriver,
                generic_config(
                    on_connect=[function_call("write", "*RST"), function_call("query", "*OPC?", length=2)],
                    on_after_read=[function_call("wait_for_opc", timeout=1)],
                    on_disconnect=[function_call("write", cmd="*RST")],
                ),
            ),
            # The database may contain null instead of empty arguments
            (
                GenericScpiDriver,
                generic_config(on_read={"function": "read_number", "args": None, "kwargs": None, "timeout": 1}),
            ),
            # read_all() is an async generator, set_ntc_parameters() a plain method
            (
                Hp3478ADriver,
                generic_config(
                    on_connect=[NTC_PARAMETERS],
                    on_read=function_call("read_all"),
                    on_disconnect=[function_call("local")],
                ),
            ),
        ],
    )
    def test_valid_functions_are_accepted(self, driver_class, config):
        """The functions of the driver are accepted, if they are used for their purpose."""
        assert driver_class(UUID(int=1), Mock())._parse_config(config) is config

    @pytest.mark.parametrize(
        "driver_class, calls, function",
        [
            (GenericScpiDriver, {"on_connect": [function_call("does_not_exist")]}, "does_not_exist"),
            (GenericScpiDriver, {"on_connect": [function_call("_clean_up", [])]}, "_clean_up"),
            (GenericScpiDriver, {"on_connect": [function_call("device_name")]}, "device_name"),  # a property
            (GenericScpiDriver, {"on_connect": [function_call("driver")]}, "driver"),  # a class method
            (GenericScpiDriver, {"on_connect": [function_call("stream_data", {})]}, "stream_data"),  # of the mixin
            (GenericScpiDriver, {"on_connect": [function_call("write")]}, "write"),
            (GenericScpiDriver, {"on_after_read": [function_call("write", "*RST", command="*RST")]}, "write"),
            (GenericScpiDriver, {"on_disconnect": [function_call("write", "*RST", "\n", 1)]}, "write"),
            (GenericScpiDriver, {"on_read": function_call("write", "MEAS?")}, "write"),  # returns nothing
            (Hp3478ADriver, {"on_connect": [function_call("read_all")]}, "read_all"),  # a generator
            (Hp3478ADriver, {"on_read": NTC_PARAMETERS}, "set_ntc_parameters"),
            (Hp3478ADriver, {"on_disconnect": [NTC_PARAMETERS]}, "set_ntc_parameters"),  # cannot be awaited
        ],
    )
    def test_invalid_functions_are_rejected(self, driver_class, calls, function, caplog):
        """A config with a function call, that does not fit the driver, is rejected. The log names the function."""
        config = generic_config(on_read=function_call("get_id")) | calls

        with caplog.at_level("ERROR"):
            assert driver_class(UUID(int=1), Mock())._parse_config(config) is None

        (record,) = caplog.records
        assert f"'{function}'" in record.getMessage().split("config=", maxsplit=1)[0]


class TestOnAfterRead:
    """The 'on_after_read' functions are called after each read."""

    @pytest.mark.asyncio
    async def test_on_after_read_is_called_after_each_query(self, driver):
        """With a regular on_read function, the after-read functions run after the data of each read."""
        calls = []

        async def read():
            """Provide a test helper."""
            calls.append("read")
            return [1, 2]

        async def after_read():
            """Provide a test helper."""
            calls.append("after_read")

        config = {
            "on_read": (partial(read), 1),
            "interval": 0,
            "on_after_read": ((partial(after_read), 1),),
        }

        items = await asyncio.wait_for(
            driver._read_device(config) | generic_driver.pipe.take(4) | generic_driver.pipe.list(), timeout=1
        )

        assert items == [(0, 1), (1, 2), (0, 1), (1, 2)]
        assert calls[:3] == ["read", "after_read", "read"]

    @pytest.mark.asyncio
    async def test_on_after_read_is_called_after_each_generated_value(self, driver):
        """With an async generator as on_read function, the after-read functions run after each value."""
        calls = []

        async def read():
            """Provide a test helper."""
            for value in (1, 2):
                calls.append(f"read {value}")
                yield value

        async def after_read():
            """Provide a test helper."""
            calls.append("after_read")

        config = {
            "on_read": (partial(read), 1),
            "interval": 0,
            "on_after_read": ((partial(after_read), 1),),
        }

        items = await asyncio.wait_for(driver._read_device(config) | generic_driver.pipe.list(), timeout=1)

        assert items == [(0, 1), (0, 2)]
        assert calls == ["read 1", "after_read", "read 2", "after_read"]


@pytest.mark.asyncio
async def test_call_after_each_runs_the_calls_after_every_item_and_drops_their_results():
    """The calls are iterated after each item of the source. Their results are not forwarded."""
    calls_made = []

    async def calls():
        """Provide a test helper."""
        calls_made.append("call")
        yield "result of the call"

    items = await (
        generic_driver.stream.iterate([1, 2])
        | generic_driver.call_after_each.pipe(operator(calls)())
        | generic_driver.pipe.list()
    )

    assert items == [1, 2]
    assert calls_made == ["call", "call"]


def test_log_error_without_message(driver, caplog):
    """Without an additional message, only the error is logged."""
    with caplog.at_level("ERROR"):
        driver.log_error(ValueError("invalid data"))
    assert caplog.records[-1].getMessage() == "Error while reading Test driver. Error: invalid data"


@pytest.mark.asyncio
async def test_a_read_without_a_reply_names_the_device_the_function_and_the_timeout():
    """The TimeoutError of an expired on_read timeout says, which device and which function did not reply."""

    async def read_all():
        await asyncio.sleep(10)
        yield 1  # pragma: no cover

    driver = DriverUnderTest()
    with pytest.raises(TimeoutError, match=r"^Test driver: read_all\(\) got no reply within the timeout of 0.01 s$"):
        await (driver._read_device({"on_read": (partial(read_all), 0.01), "interval": 1}) | pipe.list())


class TestReadingsArePublishedByTheirSid:
    """Each reading of a read is published to the topic and with the unit of the channel with its sid."""

    @staticmethod
    def _config(read, channels):
        """A parsed config, that reads the device with `read`."""
        return {
            "uuid": UUID("00000000-0000-0000-0000-0000000000aa"),
            "on_connect": (),
            "on_read": (partial(read), 1),
            "on_after_read": (),
            "on_disconnect": (),
            "interval": 0,
            "channels": channels,
        }

    def test_the_channels_are_mapped_by_their_sid(self):
        """The topic and the unit of each channel by its sid."""
        assert not GenericDriverMixin._channels({"channels": []})
        assert GenericDriverMixin._channels(
            {
                "channels": [
                    {"sid": 0, "topic": "a", "unit": "K", "description": ""},
                    {"sid": 2, "topic": "b", "unit": "W", "description": ""},
                ]
            }
        ) == {0: ("a", "K"), 2: ("b", "W")}

    @pytest.mark.asyncio
    async def test_a_config_with_one_channel_publishes_a_single_reading(self, driver):
        """The configs of the sensors, that return a single reading, have the channel 0 and work as before."""

        async def read():
            """Provide a test helper."""
            return ["632.991"]

        config = self._config(read, [{"sid": 0, "topic": "sensors/fictitious/wavelength", "unit": "nm"}])
        events = await asyncio.wait_for(driver._configure_and_stream(config) | pipe.take(2) | pipe.list(), timeout=1)

        assert [(event.sid, event.topic, event.value, event.unit) for event in events] == [
            (0, "sensors/fictitious/wavelength", "632.991", "nm"),
        ] * 2
        assert all(event.sender == UUID("00000000-0000-0000-0000-0000000000aa") for event in events)

    @pytest.mark.asyncio
    async def test_each_reading_is_published_to_its_own_topic_and_unconfigured_readings_are_dropped(
        self, driver, caplog
    ):
        """The readings without a channel are not published. That is logged once per sid, not with every read."""

        async def read():
            """Provide a test helper."""
            return ["632.991", "0.001", "1.5", "2.5"]

        config = self._config(
            read,
            [
                {"sid": 0, "topic": "sensors/fictitious/wavelength", "unit": "nm"},
                {"sid": 1, "topic": "sensors/fictitious/power", "unit": "W"},
                {"sid": 3, "topic": "sensors/fictitious/other", "unit": ""},
            ],
        )
        with caplog.at_level("WARNING"):
            events = await asyncio.wait_for(
                driver._configure_and_stream(config) | pipe.take(6) | pipe.list(), timeout=1
            )

        assert [(event.sid, event.topic, event.value, event.unit) for event in events] == [
            (0, "sensors/fictitious/wavelength", "632.991", "nm"),
            (1, "sensors/fictitious/power", "0.001", "W"),
            (3, "sensors/fictitious/other", "2.5", ""),
        ] * 2
        warnings = [record.getMessage() for record in caplog.records if record.levelname == "WARNING"]
        assert warnings == [
            "Test driver returned a reading with sid 2, which has no channel in its config. The reading is not"
            " published. Add a channel with this sid to the sensor config to publish it."
        ]
