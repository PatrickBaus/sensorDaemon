"""Tests for the LabNode transport and sensor driver."""

# The tests intentionally exercise private helpers.
# pylint: disable=protected-access

import asyncio
import dataclasses
from decimal import Decimal
from typing import Any, cast
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from aiostream import pipe, streamcontext
from labnode_async.devices import DeviceIdentifier, PidFunctionID
from labnode_async.labnode import Labnode

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent, HostReleasedEvent, HostStateEvent
from errors import SensorNotReady
from sensor_registry import HostEntry, sensor_registry
from sensors.drivers.labnode import LabnodeSensor
from sensors.transports.labnode import LabnodeTransport
from tests.presence_events import collect_presence_events


class FakeLabnode:
    """A LabNode that returns increasing values and records the functions called."""

    def __init__(self) -> None:
        self.uuid = uuid4()
        self.calls: list[tuple[str, tuple]] = []
        self.__value = Decimal(0)

    def __str__(self) -> str:
        return "Fake LabNode"

    @classmethod
    def device_identifier(cls) -> DeviceIdentifier:
        """The type of the LabNode"""
        return DeviceIdentifier.PID

    @classmethod
    def device_name(cls) -> str:
        """The human-readable type of the LabNode"""
        return "PID Controller"

    @classmethod
    def function_ids(cls) -> type[PidFunctionID]:
        """The functions of the LabNode"""
        return PidFunctionID

    async def get_uuid(self):
        """The uuid of the LabNode"""
        return self.uuid

    async def get_serial(self):
        """The serial number of the LabNode"""
        return 1234

    async def get_by_function_id(self, *, function_id):
        """Read a value"""
        self.calls.append(("get_by_function_id", (function_id,)))
        self.__value += 1
        return self.__value

    async def set_kp(self, *, kp):
        """A function that can be called by the on_connect config"""
        self.calls.append(("set_kp", (kp,)))


class FakeLabnodeTransport(LabnodeTransport):
    """A LabNode transport that connects to a FakeLabnode instead of a real LabNode."""

    def __init__(self, device: FakeLabnode) -> None:
        self.host_uuid = uuid4()
        super().__init__(hostname="192.0.2.1", port=4223, reconnect_interval=0, uuid=self.host_uuid, label="LabNode")
        self.device = device
        self.connected = False

    async def __aenter__(self):
        self.connected = True
        return self.device

    async def __aexit__(self, *_exc_info):
        self.connected = False


def labnode_config(uuid, enabled=True, on_connect=None, sid=int(PidFunctionID.GET_INPUT)):
    """The config of a LabNode with one channel, as it is served by the database."""
    return {
        "uuid": uuid,
        "uid": 1,
        "enabled": enabled,
        "label": "Test LabNode",
        "description": "",
        "type": "labnode",
        "channels": [
            {"sid": sid, "topic": "sensors/labnode", "unit": "K", "description": "", "interval": 0.01, "timeout": 1}
        ],
        "on_connect": on_connect or [],
    }


@pytest.fixture(name="labnode_database")
def labnode_database_fixture():
    """Serve the configs of LabNodes over the event bus, like the database does."""
    configs: dict[UUID, dict[str, Any]] = {}

    async def get_config(uuid):
        return configs.get(uuid)

    event_bus.register("db_labnode_sensors/get_config", get_config)
    yield configs
    event_bus.unregister("db_labnode_sensors/get_config")


@pytest.mark.asyncio
async def test_the_transport_streams_the_data_of_the_labnode(labnode_database):  # pylint: disable=too-many-locals
    """The transport connects, the LabNode is configured by its on_connect functions and its values are streamed."""
    device = FakeLabnode()
    labnode_database[device.uuid] = labnode_config(
        device.uuid, on_connect=[{"function": "set_kp", "args": [], "kwargs": {"kp": 2}, "timeout": 1}]
    )
    transport = FakeLabnodeTransport(device)
    presence = event_bus.subscribe(PRESENCE_EVENT_TOPIC)
    received: list = []

    async def collect():
        async for event in presence:
            received.append(event)

    collector = asyncio.create_task(collect())
    await asyncio.sleep(0)
    connected: list[bool] = []

    with sensor_registry.track_host(HostEntry.from_transport(transport)) as host:
        events = await asyncio.wait_for(
            transport.stream_data()[:2] | pipe.action(lambda _: connected.append(host.connected)) | pipe.list(),
            timeout=3,
        )
        # The transport reported, that it was connected while streaming, and disconnected when it was closed
        assert connected == [True, True] and not host.connected
    await asyncio.sleep(0)
    collector.cancel()
    await asyncio.gather(collector, return_exceptions=True)

    # The host was served and connected. The LabNode was found by the transport, as not configured, then announced again
    # with the label and enabled flag of its config. It is removed, when the connection is closed.
    # pylint: disable-next=unbalanced-tuple-unpacking  # The events are received by the collector
    served, connected_state, found_event, configured_event, disconnected, lost, released = received
    assert isinstance(served, HostStateEvent) and not served.connected
    assert connected_state.connected and not disconnected.connected
    assert found_event == DeviceFoundEvent(
        host_uuid=transport.host_uuid,
        driver="PID Controller",  # The type of the LabNode, not the driver of its host
        device_uuid=device.uuid,
        uid=1234,  # The serial number of the LabNode
        device_type=0,  # The device identifier of the LabNode, a plain int: DeviceIdentifier.PID
        configured=False,  # The LabNode uses its own uuid as the id of its config, so it is announced without one
        timestamp=found_event.timestamp,
    )
    assert type(found_event.device_type) is int  # pylint: disable=unidiomatic-typecheck  # Not the IntEnum
    assert configured_event == dataclasses.replace(
        found_event, label="Test LabNode", enabled=True, configured=True, timestamp=configured_event.timestamp
    )
    assert lost == DeviceLostEvent(host_uuid=transport.host_uuid, removed=True)
    assert released == HostReleasedEvent(host_uuid=transport.host_uuid)

    assert [(event.sender, event.sid, event.topic, event.value, event.unit) for event in events] == [
        (device.uuid, -1, "sensors/labnode", Decimal(1), "K"),
        (device.uuid, -1, "sensors/labnode", Decimal(2), "K"),
    ]
    assert device.calls[0] == ("set_kp", (2,))
    assert not transport.connected  # disconnected when the stream is closed
    assert (LabnodeTransport.driver(), transport.uri, transport.label) == ("labnode", "192.0.2.1:4223", "LabNode")


@pytest.mark.asyncio
async def test_a_labnode_that_cannot_be_reached_is_not_disconnected(labnode_database, monkeypatch, caplog):
    """An attempt to connect, that fails, is logged as a warning. The host was never connected, so nothing is lost."""
    device = FakeLabnode()
    labnode_database[device.uuid] = labnode_config(device.uuid)
    transport = FakeLabnodeTransport(device)
    monkeypatch.setattr(
        FakeLabnodeTransport, "__aenter__", AsyncMock(side_effect=[ConnectionRefusedError("refused"), device])
    )
    collector, events = await collect_presence_events()

    with caplog.at_level("WARNING"):
        async with streamcontext(transport.stream_data()) as data:
            assert (await asyncio.wait_for(anext(data), timeout=3)).sender == device.uuid
            collector.cancel()
    assert [record.levelname for record in caplog.records] == ["WARNING"]
    assert not [event for event in events if isinstance(event, DeviceLostEvent)]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ConnectionResetError("reset"), TimeoutError()], ids=["reset", "timeout"])
async def test_a_labnode_is_offline_after_a_connection_error(labnode_database, caplog, error):
    """If the connection is lost, a warning is logged and the LabNode is only offline, not removed."""
    device = FakeLabnode()
    labnode_database[device.uuid] = labnode_config(device.uuid)
    device.get_by_function_id = AsyncMock(side_effect=error)  # type: ignore[method-assign]
    transport = FakeLabnodeTransport(device)
    collector, events = await collect_presence_events()

    with caplog.at_level("WARNING"), pytest.raises(type(error)):
        await asyncio.wait_for(transport._stream_data(transport) | pipe.list(), timeout=3)
    await asyncio.sleep(0)
    collector.cancel()
    assert [record.levelname for record in caplog.records] == ["WARNING"]
    assert events[-1] == DeviceLostEvent(host_uuid=transport.host_uuid)
    assert not transport.connected


@pytest.mark.asyncio
async def test_a_labnode_without_config_waits_for_one(labnode_database):
    """
    A LabNode without config waits until a config is added. A disabled or removed config stops the sensor, a new
    config starts it again.
    """
    del labnode_database  # The database has no config for the LabNode
    device = FakeLabnode()
    host_uuid = uuid4()
    sensor = LabnodeSensor(cast(Labnode, device), host=host_uuid)
    await sensor.enumerate()

    async with streamcontext(sensor.stream_data()) as data:
        reading = asyncio.ensure_future(anext(data))
        await asyncio.sleep(0.05)
        assert not reading.done()  # no config, no data
        # The LabNode is registered as a sensor without a config
        (entry,) = [entry for entry in sensor_registry.sensors if entry.uuid == device.uuid]
        assert (entry.driver, entry.host, entry.configured) == ("labnode", host_uuid, False)

        event_bus.publish(f"nodes/by_uuid/{device.uuid}/update", labnode_config(device.uuid))
        assert (await asyncio.wait_for(reading, timeout=3)).value == Decimal(1)
        assert entry.configured and entry.enabled

        event_bus.publish(f"nodes/by_uuid/{device.uuid}/update", labnode_config(device.uuid, enabled=False))
        event_bus.publish(f"nodes/by_uuid/{device.uuid}/update", None)  # removed
        reading = asyncio.ensure_future(anext(data))
        await asyncio.sleep(0.05)
        reads = len(device.calls)
        await asyncio.sleep(0.05)
        assert len(device.calls) == reads  # the sensor is stopped

        event_bus.publish(f"nodes/by_uuid/{device.uuid}/update", labnode_config(device.uuid))
        assert (await asyncio.wait_for(reading, timeout=3)).sender == device.uuid

    assert entry not in sensor_registry.sensors


@pytest.mark.parametrize("function, args", [("does_not_exist", []), ("device_name", []), ("set_kp", [])])
def test_a_config_with_an_invalid_on_connect_function_is_rejected(caplog, function, args):
    """A config whose on_connect functions do not fit the LabNode is logged and ignored."""
    sensor = LabnodeSensor(cast(Labnode, FakeLabnode()))
    config = labnode_config(uuid4(), on_connect=[{"function": function, "args": args, "kwargs": {}, "timeout": 1}])
    with caplog.at_level("ERROR"):
        assert sensor._create_config(config) is None
    assert "Invalid configuration" in caplog.text
    assert sensor._create_config(None) is None


@pytest.mark.asyncio
async def test_a_channel_with_an_unknown_function_is_never_called(labnode_database, caplog):
    """A config with the id of a function, that the LabNode does not have, is logged and the LabNode is not read."""
    device = FakeLabnode()
    labnode_database[device.uuid] = labnode_config(device.uuid, sid=-99)
    sensor = LabnodeSensor(cast(Labnode, device))
    await sensor.enumerate()

    async with streamcontext(sensor.stream_data()) as data:
        reading = asyncio.ensure_future(anext(data))
        await asyncio.sleep(0.05)
        assert not reading.done() and not device.calls
        assert "[-99]" in caplog.text  # The log names the sid

        # The sensor starts, once the config is fixed
        event_bus.publish(f"nodes/by_uuid/{device.uuid}/update", labnode_config(device.uuid))
        assert (await asyncio.wait_for(reading, timeout=3)).sid == PidFunctionID.GET_INPUT


@pytest.mark.asyncio
async def test_a_sensor_must_be_enumerated_before_reading():
    """The uuid of the LabNode is needed for the data, so it must be enumerated first."""
    sensor = LabnodeSensor(cast(Labnode, FakeLabnode()))
    with pytest.raises(SensorNotReady):
        sensor._read_sensor(0, interval=1, unit="K", topic="t", timeout=1)
    with pytest.raises(SensorNotReady):
        _ = sensor.uuid
    with pytest.raises(SensorNotReady):
        _ = sensor.serial
    assert await (sensor._configure_and_stream(None) | pipe.list()) == []


@pytest.mark.asyncio
async def test_the_timeout_of_a_channel_is_the_time_to_answer_a_read():
    """
    The timeout limits the time the LabNode takes to answer, not the time between two readings. A channel, that is read
    less often than its timeout, is not stopped, but a LabNode, that does not answer in time, is.
    """
    device = FakeLabnode()
    sensor = LabnodeSensor(cast(Labnode, device))
    await sensor.enumerate()

    events = await asyncio.wait_for(
        sensor._read_sensor(0, interval=0.2, unit="K", topic="t", timeout=0.05)[:2] | pipe.list(), timeout=3
    )
    assert [event.value for event in events] == [Decimal(1), Decimal(2)]

    async def no_answer(function_id):  # pylint: disable=unused-argument
        await asyncio.Event().wait()

    device.get_by_function_id = no_answer  # type: ignore[method-assign]
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            sensor._read_sensor(0, interval=0.2, unit="K", topic="t", timeout=0.05) | pipe.list(), timeout=3
        )
