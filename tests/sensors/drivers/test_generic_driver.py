"""Unit tests for the generic driver mixin."""

# Test fixtures intentionally exercise protected implementation details and share
# fixture names with test parameters. Helper classes also intentionally have few
# public methods, so these Pylint checks are not useful for this test module.
# pylint: disable=protected-access,redefined-outer-name,too-few-public-methods

import asyncio
from functools import partial
from unittest.mock import AsyncMock, Mock, call
from uuid import UUID

import pytest
from aiostream import operator, pipe, streamcontext

from async_event_bus import event_bus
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


@pytest.fixture
def driver():
    """Provide a fixture for the tests."""
    return DriverUnderTest()


class TestGenericDriverMixin:
    """Test TestGenericDriverMixin behavior."""

    def test_parse_config_none_returns_none(self, driver):
        """Test parse config none returns none."""
        assert driver._parse_config(None) is None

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


class Voltmeter(DriverUnderTest):
    """A device, whose `measure()` returns a single reading."""

    async def measure(self) -> list[str]:
        """Read the device"""
        return ["1.5"]


def voltmeter_config(uuid: UUID, enabled: bool) -> dict:
    """The config of a voltmeter, as it is served by the database."""
    return generic_config(on_read=function_call("measure")) | {
        "uuid": uuid,
        "enabled": enabled,
        "interval": 0,
        "channels": [{"sid": 0, "topic": "sensors/fictitious/voltage", "unit": "V"}],
    }


@pytest.mark.asyncio
async def test_the_updates_of_the_config_start_and_stop_the_device():
    """
    A device with a disabled config streams nothing. It listens for the updates of its config: an enabled config
    starts it, a removed config stops it.
    """
    uuid = UUID("00000000-0000-0000-0000-0000000000bb")
    reads = Mock()

    class CountingVoltmeter(Voltmeter):
        """Counts the reads"""

        async def measure(self) -> list[str]:
            reads()
            return await super().measure()

    async with streamcontext(CountingVoltmeter(uuid).stream_data(voltmeter_config(uuid, enabled=False))) as data:
        reading = asyncio.ensure_future(anext(data))
        await asyncio.sleep(0.01)
        assert not reading.done() and not reads.called

        event_bus.publish(f"nodes/by_uuid/{uuid}/update", voltmeter_config(uuid, enabled=True))
        event = await asyncio.wait_for(reading, timeout=1)
        assert (event.sender, event.topic, event.value) == (uuid, "sensors/fictitious/voltage", "1.5")

        event_bus.publish(f"nodes/by_uuid/{uuid}/update", None)  # The config was removed
        reading = asyncio.ensure_future(anext(data))
        await asyncio.wait({reading}, timeout=0.01)  # The readings before the removal are dropped with the device
        stopped_at = reads.call_count
        await asyncio.sleep(0.01)
        assert reads.call_count == stopped_at
        reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)


@pytest.mark.asyncio
async def test_a_call_that_the_device_rejects_ends_its_stream(driver, caplog):
    """A TypeError of a function call, e.g. because of a wrong argument, is logged and ends the stream of the device."""

    async def read():
        """Provide a test helper."""
        return ["1.5"]  # pragma: no cover  # The device is not read

    def configure():
        """Provide a test helper."""
        raise TypeError("unexpected argument")

    config = {
        "uuid": UUID("00000000-0000-0000-0000-0000000000aa"),
        "on_connect": ((partial(configure), 1),),
        "on_read": (partial(read), 1),
        "on_after_read": (),
        "on_disconnect": (),
        "interval": 0,
        "channels": [{"sid": 0, "topic": "sensors/fictitious/voltage", "unit": "V"}],
    }

    with caplog.at_level("ERROR"):
        assert await asyncio.wait_for(driver._configure_and_stream(config) | pipe.list(), timeout=1) == []

    assert "unexpected argument. Terminating device." in caplog.text


@pytest.mark.asyncio
async def test_without_a_config_there_is_nothing_to_stream(driver):
    """A device without a config streams nothing."""
    assert await (driver._configure_and_stream(None) | pipe.list()) == []
