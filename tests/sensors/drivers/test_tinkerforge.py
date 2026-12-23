"""Unit tests for the Tinkerforge sensor driver."""

# The tests intentionally exercise private helpers.
# pylint: disable=protected-access

import asyncio
import gc
import struct
from decimal import Decimal
from functools import partial
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiostream import pipe, stream, streamcontext
from tinkerforge_async.bricklet_humidity_v2 import BrickletHumidityV2
from tinkerforge_async.bricklet_humidity_v2 import CallbackID as HumidityCallbackID
from tinkerforge_async.bricklet_io4_v2 import BrickletIO4V2
from tinkerforge_async.bricklet_isolator import BrickletIsolator
from tinkerforge_async.bricklet_ptc import BrickletPtc
from tinkerforge_async.bricklet_ptc_v2 import BrickletPtcV2
from tinkerforge_async.bricklet_temperature_v2 import BrickletTemperatureV2, CallbackID
from tinkerforge_async.bricklet_thermocouple_v2 import BrickletThermocoupleV2
from tinkerforge_async.devices import AdvancedCallbackConfiguration, SimpleCallbackConfiguration, ThresholdOption
from tinkerforge_async.ip_connection import IPConnectionAsync, NotConnectedError
from tinkerforge_async.ip_connection_helper import pack_payload

from async_event_bus import TopicNotRegisteredError, event_bus
from data_types import DeviceFoundEvent, DeviceLostEvent
from device_presence import unconfigured_device_uuid
from sensor_registry import sensor_registry
from sensors.drivers.shared import DeviceStatus
from sensors.drivers.tinkerforge import TinkerforgeSensor, enumeration_topic
from tests.fake_tinkerforge import FakeTinkerforgeConnection, tinkerforge_config
from tests.presence_events import collect_presence_events


def fake_ip_connection():
    """An IP connection that records the requests sent and returns an empty reply."""
    ipcon = Mock()
    ipcon.send_request = AsyncMock(return_value=(None, b""))
    return ipcon


def test_interval_is_passed_as_period_in_s():
    """The database stores the interval in s, like tinkerforge_async expects the callback period."""
    sid, unit, topic, callback_config = TinkerforgeSensor._parse_callback_configuration(
        {"sid": 1, "interval": 1.5, "trigger_only_on_change": False, "unit": "K", "topic": "sensors/test"}
    )

    assert (sid, unit, topic) == (1, "K", "sensors/test")
    assert callback_config.period == 1.5
    assert callback_config.value_has_to_change is False


@pytest.mark.asyncio
@pytest.mark.parametrize("device_class", [BrickletTemperatureV2, BrickletPtc])
async def test_the_device_receives_the_interval_in_ms(device_class):
    """An interval of 1 s in the database is sent to the device as 1000 ms."""
    device = device_class(12345, fake_ip_connection())
    sid, _, _, callback_config = TinkerforgeSensor._parse_callback_configuration(
        {"sid": 0, "interval": 1, "trigger_only_on_change": True, "unit": "K", "topic": "sensors/test"}
    )

    await device.set_callback_configuration(sid=sid, **callback_config._asdict())

    # The first request sets the period. Its payload starts with the period in ms as an uint32.
    request = device.ipcon.send_request.await_args_list[0].kwargs
    assert struct.unpack_from("<I", request["data"])[0] == 1000


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "device_class,sid",
    [
        (BrickletPtcV2, 5),  # does not exist
        (BrickletPtcV2, 2),  # sensor connected, has no callback configuration
        (BrickletThermocoupleV2, 1),  # error state, has no callback configuration
    ],
)
async def test_invalid_sid_disables_only_this_sensor(device_class, sid, caplog):
    """An invalid sid in the database config disables the sensor instead of stopping the transport."""
    device = device_class(12345, fake_ip_connection())
    sensor = TinkerforgeSensor(device)
    callback_config = AdvancedCallbackConfiguration(
        period=Decimal(1), value_has_to_change=True, option=ThresholdOption.OFF, minimum=None, maximum=None
    )

    with caplog.at_level("ERROR"):
        result = await sensor._set_callback_configuration(sid, "K", "sensors/test", callback_config)

    assert await (result | pipe.list()) == []
    device.ipcon.send_request.assert_not_awaited()  # Nothing was sent to the device
    assert f"Invalid configuration: Invalid sid {sid} for {device}." in caplog.text


@pytest.mark.asyncio
async def test_a_configuration_without_threshold_option_is_applied():
    """A configuration read back from a device has no option (None) if the channel has no thresholds."""
    ipcon = fake_ip_connection()
    device = BrickletTemperatureV2(12345, ipcon)
    config = AdvancedCallbackConfiguration(
        period=Decimal("0.5"), value_has_to_change=True, option=None, minimum=None, maximum=None
    )

    await TinkerforgeSensor(device)._apply_callback_configuration(0, config)

    # Payload: period (uint32, ms), value_has_to_change (bool), option (char), minimum, maximum
    request = ipcon.send_request.await_args_list[0].kwargs
    period, value_has_to_change, option = struct.unpack_from("<I?c", request["data"])
    assert (period, value_has_to_change, option) == (500, True, ThresholdOption.OFF.value.encode())


@pytest.mark.asyncio
async def test_a_simple_configuration_is_applied():
    """The Isolator Bricklet returns a SimpleCallbackConfiguration, which has no thresholds."""
    ipcon = fake_ip_connection()
    device = BrickletIsolator(12345, ipcon)

    await TinkerforgeSensor(device)._apply_callback_configuration(
        0, SimpleCallbackConfiguration(period=Decimal(2), value_has_to_change=False)
    )

    request = ipcon.send_request.await_args_list[0].kwargs
    assert struct.unpack_from("<I?", request["data"]) == (2000, False)


async def wait_for(condition, timeout=3.0):
    """Wait until `condition()` is true."""
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_a_bricklet_is_configured_and_streams_its_data(tinkerforge_database):
    """
    The bricklet is configured by the on_connect functions and the callback configuration of the database. Its
    callbacks are streamed. A removed config stops the sensor, a new config starts it again, and the sensor stops
    when the bricklet is disconnected.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(
        12345,
        sensor_uuid,
        on_connect=[{"function": "set_heater_configuration", "args": [], "kwargs": {"heater_config": 1}, "timeout": 1}],
    )

    host_uuid = uuid4()
    async with streamcontext(TinkerforgeSensor(device, host=host_uuid).stream_data()) as data:
        connection.callback(device, CallbackID.TEMPERATURE, "h", 2315)  # 23.15 °C
        event = await asyncio.wait_for(anext(data), timeout=3)
        assert (event.sender, event.sid, event.topic, event.unit) == (sensor_uuid, 0, "sensors/temperature", "K")
        # The bricklet is registered as a connected sensor
        (entry,) = [entry for entry in sensor_registry.sensors if entry.uid == 12345]
        assert (entry.driver, entry.host, entry.uuid, entry.configured, entry.enabled) == (
            "tinkerforge",
            host_uuid,
            sensor_uuid,
            True,
            True,
        )
        assert event.value == Decimal("296.30")
        assert connection.names_of_requests()[:2] == [
            "SET_HEATER_CONFIGURATION",  # on_connect
            "SET_TEMPERATURE_CALLBACK_CONFIGURATION",
        ]
        # While the sensor runs, it answers status requests
        assert await event_bus.call("nodes/tinkerforge/12345/status") == DeviceStatus()

        # The config is removed from the database, then a new config is added
        event_bus.publish(f"nodes/by_uuid/{sensor_uuid}/remove", None)
        new_uuid = uuid4()
        event_bus.publish("nodes/tinkerforge/12345/update", tinkerforge_config(12345, new_uuid, interval=2))
        # The stream only runs while it is read
        reading = asyncio.ensure_future(anext(data))
        await wait_for(lambda: connection.names_of_requests().count("SET_TEMPERATURE_CALLBACK_CONFIGURATION") == 2)
        connection.callback(device, CallbackID.TEMPERATURE, "h", 2400)
        event = await asyncio.wait_for(reading, timeout=3)
        assert (event.sender, event.value) == (new_uuid, Decimal("297.15"))
        assert entry.uuid == new_uuid

        # The bricklet is disconnected
        reading = asyncio.ensure_future(anext(data))
        await asyncio.sleep(0.01)
        event_bus.publish(enumeration_topic(12345, "remove"), host_uuid)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(reading, timeout=3)

    with pytest.raises(TopicNotRegisteredError):
        await event_bus.call("nodes/tinkerforge/12345/status")
    assert entry not in sensor_registry.sensors


@pytest.mark.asyncio
async def test_a_bricklet_without_a_config_is_announced(tinkerforge_database, caplog):
    """
    A bricklet without a config in the database is announced as not configured and does not stream data. Once a config
    is added, it moves to the id of the config and streams its data.
    """
    del tinkerforge_database  # The database is empty
    host_uuid, sensor_uuid = uuid4(), uuid4()
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    collector, events = await collect_presence_events()
    with caplog.at_level("INFO"):
        async with streamcontext(TinkerforgeSensor(device, host=host_uuid).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: len(events) == 1)
            assert "No configuration for" in caplog.text
            (found,) = events
            assert (found.device_uuid, found.uid, found.configured, found.label, found.enabled) == (
                unconfigured_device_uuid("tinkerforge", 12345),
                12345,
                False,
                None,
                False,
            )
            assert connection.names_of_requests() == []  # It is not configured

            event_bus.publish("nodes/tinkerforge/12345/update", tinkerforge_config(12345, sensor_uuid))
            await wait_for(lambda: "SET_TEMPERATURE_CALLBACK_CONFIGURATION" in connection.names_of_requests())
            connection.callback(device, CallbackID.TEMPERATURE, "h", 2400)
            event = await asyncio.wait_for(reading, timeout=3)
            assert event.sender == sensor_uuid
    await asyncio.sleep(0)
    collector.cancel()
    # It moved to the id of its config
    assert events[1] == DeviceLostEvent(host_uuid=host_uuid, device_uuid=found.device_uuid, removed=True)
    assert (events[2].device_uuid, events[2].uid, events[2].configured) == (sensor_uuid, 12345, True)


@pytest.mark.asyncio
async def test_a_reset_bricklet_is_configured_again(tinkerforge_database, monkeypatch, caplog):
    """
    A bricklet, that was reset, lost its whole configuration, and it does not announce itself reliably with a
    CONNECTED enumeration. A callback configuration is read back regularly. If it was lost, the bricklet is configured
    again, including its on_connect functions, and its data is streamed again.
    """
    monkeypatch.setattr("sensors.drivers.tinkerforge.MONITOR_INTERVAL", 0.01)
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(
        12345,
        uuid4(),
        on_connect=[{"function": "set_heater_configuration", "args": [], "kwargs": {"heater_config": 1}, "timeout": 1}],
    )

    with caplog.at_level("INFO"):
        async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
            connection.callback(device, CallbackID.TEMPERATURE, "h", 2315)
            assert (await asyncio.wait_for(anext(data), timeout=3)).value == Decimal("296.30")
            configured = connection.callback_configurations["TEMPERATURE_CALLBACK_CONFIGURATION"]
            assert connection.names_of_requests().count("SET_HEATER_CONFIGURATION") == 1
            # The bricklet was reset. It reports its default configuration: period 0, no thresholds.
            connection.callback_configurations["TEMPERATURE_CALLBACK_CONFIGURATION"] = pack_payload(
                (0, False, b"x", 0, 0), "I ! c h h"
            )
            reading = asyncio.ensure_future(anext(data))
            await wait_for(
                lambda: connection.callback_configurations["TEMPERATURE_CALLBACK_CONFIGURATION"] == configured
            )
            # The on_connect functions were called again, before the callbacks were configured
            requests = connection.names_of_requests()
            assert requests.count("SET_HEATER_CONFIGURATION") == 2
            assert requests[::-1].index("SET_HEATER_CONFIGURATION") > requests[::-1].index(
                "SET_TEMPERATURE_CALLBACK_CONFIGURATION"
            )
            connection.callback(device, CallbackID.TEMPERATURE, "h", 2400)
            assert (await asyncio.wait_for(reading, timeout=3)).value == Decimal("297.15")
            # The bricklet keeps its configuration, so it is not configured over and over
            await asyncio.sleep(0.1)
            assert connection.names_of_requests().count("SET_HEATER_CONFIGURATION") == 2

    (record,) = [record for record in caplog.records if "lost its configuration" in record.getMessage()]
    assert record.levelname == "INFO"
    assert "its period is 0 s instead of 1 s" in record.getMessage()


@pytest.mark.asyncio
async def test_a_bricklet_is_monitored_once_for_all_of_its_sensors(tinkerforge_database, monkeypatch):
    """
    A reset clears the whole bricklet, so the callback configuration of one sensor is read back, not those of all
    sensors. When it is gone, all sensors are configured again.
    """
    monkeypatch.setattr("sensors.drivers.tinkerforge.MONITOR_INTERVAL", 0.01)
    connection = FakeTinkerforgeConnection()
    device = BrickletHumidityV2(12345, cast(IPConnectionAsync, connection))
    config = tinkerforge_config(12345, uuid4())
    config["channels"].append(dict(config["channels"][0], sid=1, topic="sensors/humidity_temperature"))
    tinkerforge_database[12345] = config

    async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
        reading = asyncio.ensure_future(anext(data))
        await wait_for(lambda: connection.names_of_requests().count("GET_HUMIDITY_CALLBACK_CONFIGURATION") > 3)
        # Each configuration is read once after it was set. Only the first one is read again and again.
        assert connection.names_of_requests().count("GET_TEMPERATURE_CALLBACK_CONFIGURATION") == 1
        # The bricklet was reset. Both sensors report their default configuration: period 0, no thresholds.
        for name, form in (("HUMIDITY", "I ! c H H"), ("TEMPERATURE", "I ! c h h")):
            connection.callback_configurations[f"{name}_CALLBACK_CONFIGURATION"] = pack_payload(
                (0, False, b"x", 0, 0), form
            )
        await wait_for(lambda: connection.names_of_requests().count("SET_TEMPERATURE_CALLBACK_CONFIGURATION") == 2)
        assert connection.names_of_requests().count("SET_HUMIDITY_CALLBACK_CONFIGURATION") == 2
        # The monitor is started together with the readers of the sensors. Wait for it, because a callback is only
        # delivered to the readers, that are listening.
        monitored = connection.names_of_requests().count("GET_HUMIDITY_CALLBACK_CONFIGURATION")
        await wait_for(
            lambda: connection.names_of_requests().count("GET_HUMIDITY_CALLBACK_CONFIGURATION") > monitored + 2
        )
        connection.callback(device, HumidityCallbackID.TEMPERATURE, "h", 2315)
        event = await asyncio.wait_for(reading, timeout=3)
        assert (event.sid, event.topic) == (1, "sensors/humidity_temperature")


@pytest.mark.asyncio
@pytest.mark.parametrize("on_connect", [True, False])
async def test_a_bricklet_without_sensors_is_not_monitored(tinkerforge_database, monkeypatch, caplog, on_connect):
    """
    A bricklet without a sensor, that sends data, has no callback configuration to read back, so a reset cannot be
    detected. This is reported, if the bricklet has on_connect functions, which a reset would undo.
    """
    monkeypatch.setattr("sensors.drivers.tinkerforge.MONITOR_INTERVAL", 0.01)
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    config = tinkerforge_config(
        12345,
        uuid4(),
        on_connect=(
            [{"function": "set_heater_configuration", "args": [], "kwargs": {"heater_config": 1}, "timeout": 1}]
            if on_connect
            else []
        ),
    )
    config["channels"] = []
    tinkerforge_database[12345] = config

    with caplog.at_level("INFO"):
        async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: any("Got new configuration" in record.getMessage() for record in caplog.records))
            await asyncio.sleep(0.1)
            assert not reading.done()
            reading.cancel()

    assert connection.names_of_requests() == (["SET_HEATER_CONFIGURATION"] if on_connect else [])
    records = [record for record in caplog.records if "A reset of the device cannot be detected" in record.getMessage()]
    assert len(records) == (1 if on_connect else 0)
    assert all(record.levelname == "INFO" for record in records)


def edge_count_config(uid: int) -> dict:
    """The config of an IO-4 Bricklet 2.0 with the edge counter of channel 0 (sid 5), read every 10 ms."""
    config = tinkerforge_config(uid, uuid4(), interval=0.01)
    config["channels"] = [dict(config["channels"][0], sid=5)]
    return config


@pytest.mark.asyncio
async def test_the_edge_counter_is_stopped_with_its_sensor(tinkerforge_database):
    """
    The edge counters of the IO-4 Bricklet 2.0 have no callback. The driver of the device polls them, while their
    events are read (tinkerforge_async >= 3.2.2). The polling stops, when the sensor stops, so it does not go on
    resetting the counter of a device, that is no longer served. Up to tinkerforge_async 3.2.1, the counter was polled
    by a task, that was never stopped.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletIO4V2(4444, cast(IPConnectionAsync, connection))
    tinkerforge_database[4444] = edge_count_config(4444)

    def polls():
        return connection.names_of_requests().count("GET_EDGE_COUNT")

    async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
        reading = asyncio.ensure_future(anext(data))
        await wait_for(lambda: polls() >= 3)
        reading.cancel()

    stopped_at = polls()
    await asyncio.sleep(0.05)
    assert polls() == stopped_at


@pytest.mark.asyncio
async def test_an_edge_counter_that_lost_its_connection_ends_the_sensor(tinkerforge_database, caplog, monkeypatch):
    """
    When the connection to the host is closed, e.g. because the host is served by another node now, polling the edge
    counter fails with a NotConnectedError. The error ends the sensor like any other connection error. Up to
    tinkerforge_async 3.2.1, it was lost in a task and reported as "Task exception was never retrieved".
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletIO4V2(4444, cast(IPConnectionAsync, connection))
    tinkerforge_database[4444] = edge_count_config(4444)
    original = connection.send_request
    polls = 0

    async def send_request(device, function_id, *args, **kwargs):
        nonlocal polls
        if function_id.name == "GET_EDGE_COUNT":
            polls += 1
            raise NotConnectedError("Tinkerforge IP Connection to 192.0.2.1:4223 not connected.")
        return await original(device, function_id, *args, **kwargs)

    monkeypatch.setattr(connection, "send_request", send_request)

    with caplog.at_level("DEBUG"):
        async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
            with pytest.raises(NotConnectedError):
                async with asyncio.timeout(3):
                    async for _ in data:
                        pass  # pragma: no cover  # The edge counter fails, before it has a reading
        assert polls == 1
        del device, data
        gc.collect()  # An unretrieved error of a task is reported, when the task is garbage collected
        await asyncio.sleep(0)

    assert "Task exception was never retrieved" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "function, args",
    [
        ("does_not_exist", []),
        ("get_api_version", []),  # Not a function of the bricklet, only of its driver
        ("read_events", []),  # An async generator
        ("set_callback_configuration", []),  # The arguments are missing
        ("set_heater_configuration", [1, True, "too many"]),
    ],
)
async def test_a_config_with_an_invalid_on_connect_function_is_ignored(tinkerforge_database, caplog, function, args):
    """
    A config whose on_connect functions do not exist or do not accept the arguments is logged and the bricklet is not
    configured. None of its on_connect functions is called.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(
        12345,
        uuid4(),
        on_connect=[
            {"function": "set_status_led_config", "args": [], "kwargs": {"config": 0}, "timeout": 1},
            {"function": function, "args": args, "kwargs": {}, "timeout": 1},
        ],
    )

    with caplog.at_level("ERROR"):
        async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: "Invalid configuration" in caplog.text)
            reading.cancel()

    assert not connection.requests


def edge_count_call(**kwargs):
    """An on_connect call of set_edge_count_configuration() as stored in the database."""
    return {"function": "set_edge_count_configuration", "args": [], "kwargs": kwargs, "timeout": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call, error",
    [
        # The debounce time in ms instead of s. 100 s do not fit into the uint8 of the protocol.
        (edge_count_call(channel=0, edge_type=1, debounce=100), "struct.error"),
        (edge_count_call(channel=7), "with ValueError"),  # There is no channel 7
        (edge_count_call(channel=0, edge_type=1, debounce="not a number"), "decimal.InvalidOperation"),
    ],
)
async def test_an_invalid_on_connect_call_disables_only_this_sensor(tinkerforge_database, caplog, call, error):
    """
    An on_connect call that the device function rejects disables the sensor without a traceback. The following
    on_connect calls are skipped and the sensor is not configured. A corrected config from the database enables it
    again.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletIO4V2(4444, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    valid_call = {"function": "set_status_led_config", "args": [], "kwargs": {"config": 0}, "timeout": 1}
    tinkerforge_database[4444] = tinkerforge_config(4444, sensor_uuid, on_connect=[call, valid_call])

    with caplog.at_level("INFO"):
        async with streamcontext(TinkerforgeSensor(device).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: "Sensor disabled" in caplog.text)
            # The sensor is disabled, but still waits for a new config
            assert not reading.done()
            assert not connection.requests

            event_bus.publish(f"nodes/by_uuid/{sensor_uuid}/remove", None)
            event_bus.publish(
                "nodes/tinkerforge/4444/update",
                tinkerforge_config(
                    4444, sensor_uuid, on_connect=[edge_count_call(channel=0, edge_type=1, debounce=0.1), valid_call]
                ),
            )
            await wait_for(lambda: "SET_INPUT_VALUE_CALLBACK_CONFIGURATION" in connection.names_of_requests())
            reading.cancel()

    assert connection.names_of_requests()[:2] == ["SET_EDGE_COUNT_CONFIGURATION", "SET_STATUS_LED_CONFIG"]
    (record,) = [record for record in caplog.records if "Sensor disabled" in record.getMessage()]
    assert record.levelname == "ERROR"
    assert record.exc_info is None  # No traceback
    assert "set_edge_count_configuration(" in record.getMessage()
    assert error in record.getMessage()


@pytest.mark.asyncio
async def test_a_timeout_of_an_on_connect_call_is_not_a_configuration_error():
    """A device that does not answer is a connection problem. The error is raised, so the connection is restarted."""

    async def no_answer():
        await asyncio.Event().wait()

    sensor = TinkerforgeSensor(BrickletIO4V2(4444, fake_ip_connection()))
    with pytest.raises(TimeoutError):
        await sensor._configure({"on_connect": ((partial(no_answer), 0.01),)})


@pytest.mark.asyncio
async def test_a_sensor_rejected_by_the_device_is_disabled(caplog, monkeypatch):
    """If the device does not accept the callback period (it reads back 0), the sensor is disabled."""
    device = BrickletTemperatureV2(12345, fake_ip_connection())
    monkeypatch.setattr(
        device,
        "get_callback_configuration",
        AsyncMock(return_value=AdvancedCallbackConfiguration(Decimal(0), False, ThresholdOption.OFF, None, None)),
    )
    callback_config = AdvancedCallbackConfiguration(Decimal(1), False, ThresholdOption.OFF, None, None)

    with caplog.at_level("WARNING"):
        result = await TinkerforgeSensor(device)._set_callback_configuration(0, "K", "t", callback_config)

    assert await (result | pipe.list()) == []
    assert "failed. Source disabled" in caplog.text


@pytest.mark.asyncio
async def test_without_a_config_there_is_nothing_to_stream():
    """Without a config, a sensor is not configured and streams nothing."""
    sensor = TinkerforgeSensor(BrickletTemperatureV2(12345, fake_ip_connection()))
    assert sensor._create_config(None) is None
    assert await (sensor._configure_and_stream(None) | pipe.list()) == []


def test_driver_name():
    """The driver is identified by its name."""
    assert TinkerforgeSensor.driver() == "tinkerforge2"


@pytest.mark.asyncio
async def test_a_bricklet_is_announced_by_the_id_of_its_config():
    """
    A bricklet is announced as found by the id of its config, not by its uid, which can be changed. A bricklet
    without a config is announced as not configured by the uuid derived from its uid. It moves between the two ids,
    when it gets a config or its config is removed. It is offline, when its sensor stops.
    """
    host, first, second = uuid4(), uuid4(), uuid4()
    unconfigured = unconfigured_device_uuid("tinkerforge", 12345)
    sensor = TinkerforgeSensor(BrickletTemperatureV2(12345, fake_ip_connection()), host=host)
    collector, events = await collect_presence_events()
    async with sensor:
        sensor._announce(None)  # pylint: disable=protected-access  # No config: announced as not configured
        sensor._announce({"uuid": first})  # pylint: disable=protected-access
        sensor._announce({"uuid": str(first)})  # pylint: disable=protected-access  # An update of the same config
        sensor._announce({"uuid": second})  # pylint: disable=protected-access  # Another config
        # pylint: disable-next=protected-access  # The label and the enabled flag of the config changed
        sensor._announce({"uuid": second, "label": "Lab", "enabled": False})
        sensor._announce(None)  # pylint: disable=protected-access  # The config was removed
        sensor._announce({"uuid": first})  # pylint: disable=protected-access
    await asyncio.sleep(0)
    collector.cancel()

    def found(device_uuid, event, label=None, enabled=True, configured=True):
        return DeviceFoundEvent(
            host_uuid=host,
            driver="Temperature Bricklet 2.0",  # The type of the bricklet, not the driver of its host
            device_uuid=device_uuid,
            label=label,
            enabled=enabled,
            uid=12345,
            device_type=2113,  # The device identifier of the bricklet in tinkerforge-async
            configured=configured,
            timestamp=event.timestamp,
        )

    assert events == [
        found(unconfigured, events[0], enabled=False, configured=False),
        DeviceLostEvent(host_uuid=host, device_uuid=unconfigured, removed=True),  # It got a config
        found(first, events[2]),
        DeviceLostEvent(host_uuid=host, device_uuid=first, removed=True),  # Replaced by another config
        found(second, events[4]),
        found(second, events[5], label="Lab", enabled=False),  # Announced again, the device is not lost
        DeviceLostEvent(host_uuid=host, device_uuid=second, removed=True),  # The config was removed
        found(unconfigured, events[7], enabled=False, configured=False),
        DeviceLostEvent(host_uuid=host, device_uuid=unconfigured, removed=True),
        found(first, events[9]),
        DeviceLostEvent(host_uuid=host, device_uuid=first),  # The sensor stopped: offline, the config is kept
    ]


def test_a_bricklet_without_a_host_is_not_announced(monkeypatch):
    """Without a host, a bricklet cannot be announced."""
    sensor = TinkerforgeSensor(BrickletTemperatureV2(12345, fake_ip_connection()))
    published = Mock()
    monkeypatch.setattr(event_bus, "publish", published)
    sensor._announce({"uuid": uuid4()})  # pylint: disable=protected-access
    published.assert_not_called()


@pytest.mark.asyncio
async def test_a_bricklet_in_bootloader_mode_only_stops_its_sensor(tinkerforge_database, caplog):
    """
    A bricklet in bootloader mode, e.g. while it is flashed, rejects the functions of its firmware. Only this sensor
    stops, without a traceback, and the error does not tear down the connection to the host. The bricklet is still
    announced as found. A new config configures it again.
    """
    connection = FakeTinkerforgeConnection()
    connection.unsupported = {"SET_MOVING_AVERAGE_CONFIGURATION"}
    device = BrickletPtcV2(5555, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    on_connect = [
        {
            "function": "set_moving_average_configuration",
            "args": [],
            "kwargs": {"moving_average_length_resistance": 1, "moving_average_length_temperature": 1},
            "timeout": 1,
        }
    ]
    tinkerforge_database[5555] = tinkerforge_config(5555, sensor_uuid, on_connect=on_connect)
    collector, events = await collect_presence_events()
    with caplog.at_level("WARNING"):
        async with streamcontext(TinkerforgeSensor(device, host=uuid4()).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: "bootloader mode" in caplog.text)
            await asyncio.sleep(0.01)
            assert not reading.done()  # The sensor waits for the device or a new config
            assert [type(event) for event in events] == [DeviceFoundEvent]

            connection.unsupported.clear()  # The bricklet runs its firmware again
            event_bus.publish(
                "nodes/tinkerforge/5555/update", tinkerforge_config(5555, sensor_uuid, on_connect=on_connect)
            )
            await wait_for(lambda: "SET_TEMPERATURE_CALLBACK_CONFIGURATION" in connection.names_of_requests())
            reading.cancel()
    collector.cancel()

    (record,) = [record for record in caplog.records if "bootloader mode" in record.getMessage()]
    assert record.levelname == "WARNING"
    assert record.exc_info is None
    assert "Function not supported: 14." in record.getMessage()


@pytest.mark.asyncio
async def test_a_bricklet_in_bootloader_mode_is_configured_again_when_it_is_enumerated(tinkerforge_database, caplog):
    """
    A sensor, that was stopped because its bricklet rejected a function, must not depend on the CONNECTED enumeration
    of the bricklet alone, which is sent only once and can get lost. When the bricklet answers an enumeration of its
    host, which the transport requests regularly, the transport publishes it, and the sensor configures the bricklet
    again. This is tried once per enumeration. Only the first rejection is logged as a warning, until the bricklet
    accepts its configuration again.
    """
    connection = FakeTinkerforgeConnection()
    connection.unsupported = {"SET_MOVING_AVERAGE_CONFIGURATION"}
    device = BrickletPtcV2(5555, cast(IPConnectionAsync, connection))
    on_connect = [
        {
            "function": "set_moving_average_configuration",
            "args": [],
            "kwargs": {"moving_average_length_resistance": 1, "moving_average_length_temperature": 1},
            "timeout": 1,
        }
    ]
    tinkerforge_database[5555] = tinkerforge_config(5555, uuid4(), on_connect=on_connect)

    def attempts():
        return connection.names_of_requests().count("SET_MOVING_AVERAGE_CONFIGURATION")

    def warnings():
        return [record for record in caplog.records if "bootloader mode" in record.getMessage()]

    host = uuid4()
    with caplog.at_level("INFO"):
        async with streamcontext(TinkerforgeSensor(device, host=host).stream_data()) as data:
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: len(warnings()) == 1)
            await asyncio.sleep(0.05)
            assert attempts() == 1  # The sensor waits, it does not try again on its own

            event_bus.publish(enumeration_topic(5555, "available"), uuid4())  # Another host: ignored
            await asyncio.sleep(0.05)
            assert attempts() == 1
            event_bus.publish(enumeration_topic(5555, "available"), host)  # Enumerated, but still in bootloader
            await wait_for(lambda: attempts() == 2)
            await asyncio.sleep(0.05)
            assert "SET_TEMPERATURE_CALLBACK_CONFIGURATION" not in connection.names_of_requests()

            connection.unsupported.clear()  # The bricklet runs its firmware again
            event_bus.publish(enumeration_topic(5555, "available"), host)
            await wait_for(lambda: "SET_TEMPERATURE_CALLBACK_CONFIGURATION" in connection.names_of_requests())
            connection.callback(device, BrickletPtcV2.CallbackID.TEMPERATURE, "i", 2000)
            await asyncio.wait_for(reading, timeout=3)
            assert "accepts requests again" in caplog.text

            # The next time it is in bootloader mode, this is reported again
            connection.unsupported = {"GET_TEMPERATURE_CALLBACK_CONFIGURATION"}
            reading = asyncio.ensure_future(anext(data))
            await wait_for(lambda: len(warnings()) == 2)
            reading.cancel()
    assert len(warnings()) == 2  # The rejection, while it already was in bootloader mode, was not reported


@pytest.mark.asyncio
async def test_other_attribute_errors_are_raised():
    """Only the rejection of a function by the device is caught. Other AttributeErrors are bugs and are raised."""
    sensor = TinkerforgeSensor(BrickletTemperatureV2(12345, fake_ip_connection()))

    async def source():
        yield 1
        raise AttributeError("'NoneType' object has no attribute 'uid'")

    with pytest.raises(AttributeError, match="no attribute"):
        assert await (stream.iterate(sensor._unless_unsupported(source())) | pipe.list())
