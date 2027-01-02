"""Tests for the transport of Tinkerforge bricks and bricklets."""

import asyncio
from decimal import Decimal
from functools import partial
from typing import Any, cast
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiostream import pipe
from tinkerforge_async.bricklet_ptc_v2 import BrickletPtcV2
from tinkerforge_async.bricklet_temperature_v2 import BrickletTemperatureV2, CallbackID
from tinkerforge_async.ip_connection import EnumerationType, IPConnectionAsync, NotConnectedError

from async_event_bus import event_bus
from data_types import DeviceFoundEvent, DeviceLostEvent, HostReleasedEvent, HostStateEvent
from mqtt_broker import MQTTParams
from node_status import NodeInfo, NodeStatus
from presence_manager import PresenceManager
from sensor_registry import HostEntry, sensor_registry
from sensors.drivers.shared import DeviceStatus
from sensors.drivers.tinkerforge import TinkerforgeSensor, enumeration_topic
from sensors.transports.tinkerforge import TinkerforgeTransport
from sensors.transports.transport_factory import transport_factory
from tests.fake_tinkerforge import FakeTinkerforgeConnection, tinkerforge_config
from tests.presence_events import collect_presence_events


def test_properties():
    """The transport describes its host."""
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=None, label="Stack", uuid=uuid4())
    assert (transport.uri, transport.label, transport.reconnect_interval) == ("192.0.2.1:4223", "Stack", 1)
    assert transport.enumeration_interval == 5  # The default, if the host config does not set it
    assert TinkerforgeTransport.driver() == "tinkerforge2"


def test_only_the_first_enumeration_of_a_device_creates_a_sensor():
    """
    The first enumeration of a uid creates a sensor stream. Later enumerations of the same uid do not create a second
    one, but a CONNECTED enumeration restarts the existing sensor. A disconnected device is not created, and its next
    enumeration creates a new sensor stream.
    """
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, FakeTinkerforgeConnection()))
    queues: dict = {}
    route = partial(TinkerforgeTransport.route_enumeration, queues)
    assert route((EnumerationType.DISCONNECTED, device)) is None
    assert not queues

    assert route((EnumerationType.AVAILABLE, device)) is not None
    assert queues[12345].qsize() == 1

    assert route((EnumerationType.AVAILABLE, device)) is None
    assert queues[12345].qsize() == 1  # a known device is not restarted, when it is only reported as available
    assert route((EnumerationType.CONNECTED, device)) is None
    assert queues[12345].qsize() == 2  # but it is restarted, when it was reset
    queue = queues[12345]
    assert route((EnumerationType.DISCONNECTED, device)) is None
    assert not queues
    assert [queue.get_nowait() for _ in range(queue.qsize())] == [device, device, None]  # None ends the stream
    assert route((EnumerationType.AVAILABLE, device)) is not None  # it is back after it was disconnected
    assert queues[12345].qsize() == 1


def stack(host: str = "192.0.2.1") -> TinkerforgeTransport:
    """A transport of a brick daemon"""
    return TinkerforgeTransport(host, 4223, reconnect_interval=0, label=f"Stack {host}", uuid=uuid4())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "enumeration_type, kind",
    [(EnumerationType.DISCONNECTED, "remove"), (EnumerationType.AVAILABLE, "available")],
    ids=["disconnected", "available"],
)
async def test_the_sensor_of_the_host_is_notified(enumeration_type, kind):
    """
    When a device is disconnected, its sensor is told to stop. When it answers an enumeration, its sensor is told, that
    it is available. The event is the uuid of the host, that sent the enumeration, so only its sensor acts on it, not
    the sensor of a device with the same uid on another host. A CONNECTED enumeration replaces the sensor, so it is not
    notified.
    """
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, FakeTinkerforgeConnection()))
    transport = stack()
    notified = event_bus.subscribe(enumeration_topic(12345, kind))
    waiting = asyncio.ensure_future(anext(notified))
    await asyncio.sleep(0)

    await transport.notify_device((EnumerationType.CONNECTED, device))  # no notification
    await asyncio.sleep(0)
    assert not waiting.done()
    await transport.notify_device((enumeration_type, device))

    # The event is the uuid of the host, so the sensors of other hosts with the same uid ignore it
    assert await asyncio.wait_for(waiting, timeout=1) == transport.uuid
    await notified.aclose()


@pytest.mark.asyncio
async def test_the_transport_streams_the_data_of_the_devices_it_finds(tinkerforge_database, monkeypatch):
    """The transport connects, enumerates the devices, creates a sensor for each new device, and streams its data."""
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, sensor_uuid)

    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    connect, disconnect, enumerate_devices = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", disconnect)
    monkeypatch.setattr(transport, "enumerate", enumerate_devices)

    async def read_enumeration():
        yield EnumerationType.CONNECTED, device
        await asyncio.Event().wait()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    connection.callback(device, CallbackID.TEMPERATURE, "h", 2315)
    events = await asyncio.wait_for(transport.stream_data()[:1] | pipe.list(), timeout=3)

    assert [(event.sender, event.value) for event in events] == [(sensor_uuid, Decimal("296.30"))]
    connect.assert_awaited_once()
    enumerate_devices.assert_awaited_once()
    disconnect.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_reset_device_is_configured_again(tinkerforge_database, monkeypatch):
    """
    A bricklet that is reset sends a CONNECTED enumeration while its sensor is still running. Regression test for
    https://github.com/PatrickBaus/sensorDaemon/issues/363: this created a second sensor with the same uid, which failed
    with an EventRegisteredError and restarted the whole transport. Instead, the sensor must be replaced.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, sensor_uuid)

    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    monkeypatch.setattr(transport, "connect", AsyncMock())
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)
    configured = []
    original_configure = TinkerforgeSensor._configure  # pylint: disable=protected-access

    async def configure(self, config):
        configured.append(self)
        return await original_configure(self, config)

    monkeypatch.setattr(TinkerforgeSensor, "_configure", configure)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    enumerations.put_nowait((EnumerationType.AVAILABLE, device))
    enumerations.put_nowait((EnumerationType.CONNECTED, device))  # the bricklet was reset during the enumeration
    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while len(configured) < 1:
                await asyncio.sleep(0.01)
            enumerations.put_nowait((EnumerationType.CONNECTED, device))  # the bricklet is reset again
            while len(configured) < 2:
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)
        assert not task.done()  # the transport was not torn down by an error
        assert len(set(configured)) == len(configured)  # each reset created a new sensor
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_flashing_a_bricklet_does_not_restart_the_transport(tinkerforge_database, monkeypatch, caplog):
    """
    A bricklet that is flashed resets into bootloader mode and rejects the functions of its firmware. This only stops
    its sensor, not the connection to the host and the sensors of the other bricklets. When it starts the new firmware,
    it sends a CONNECTED enumeration and is configured again.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletPtcV2(5555, cast(IPConnectionAsync, connection))
    tinkerforge_database[5555] = tinkerforge_config(
        5555,
        uuid4(),
        on_connect=[
            {
                "function": "set_moving_average_configuration",
                "args": [],
                "kwargs": {"moving_average_length_resistance": 1, "moving_average_length_temperature": 1},
                "timeout": 1,
            }
        ],
    )
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    connect = AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    def configured():
        return connection.names_of_requests().count("SET_TEMPERATURE_CALLBACK_CONFIGURATION")

    enumerations.put_nowait((EnumerationType.AVAILABLE, device))
    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while configured() < 1:
                await asyncio.sleep(0.01)
            connection.unsupported = {"SET_MOVING_AVERAGE_CONFIGURATION"}
            enumerations.put_nowait((EnumerationType.CONNECTED, device))  # reset into the bootloader
            while "bootloader mode" not in caplog.text:
                await asyncio.sleep(0.01)
            connection.unsupported.clear()
            enumerations.put_nowait((EnumerationType.CONNECTED, device))  # reset into the new firmware
            while configured() < 2:
                await asyncio.sleep(0.01)
        assert not task.done()
        connect.assert_awaited_once()  # the connection to the host was not restarted
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


class LazyEnumerations:
    """
    The enumerations of a fake transport, that behaves like tinkerforge_async up to 3.1.0: A reader only listens once
    it is iterated for the first time, and an enumeration that is received while nobody listens, is dropped.
    """

    def __init__(self) -> None:
        self.listeners: set[asyncio.Queue] = set()
        self.dropped: list = []

    def publish(self, enumeration) -> None:
        """Deliver an enumeration to the readers that listen right now."""
        if not self.listeners:
            self.dropped.append(enumeration)
        for queue in self.listeners:
            queue.put_nowait(enumeration)

    async def read(self):
        """The reader, like IPConnectionAsync.read_enumeration()."""
        queue: asyncio.Queue = asyncio.Queue()
        self.listeners.add(queue)
        try:
            while True:
                yield await queue.get()
        finally:
            self.listeners.remove(queue)


@pytest.mark.asyncio
async def test_the_transport_listens_before_it_requests_the_enumeration(tinkerforge_database, monkeypatch):
    """
    A device is enumerated only once per connection. If its enumeration arrives before the transport listens, it is
    dropped, and the device is never configured. So the transport must listen, before it requests the enumeration: Here
    the devices answer as fast as possible, i.e. the answer is processed by the next iteration of the event loop after
    the request was sent, and a bricklet that has just finished booting announces itself at the same time.
    """
    connection = FakeTinkerforgeConnection()
    known, booted = BrickletTemperatureV2(1111, cast(IPConnectionAsync, connection)), BrickletTemperatureV2(
        2222, cast(IPConnectionAsync, connection)
    )
    tinkerforge_database[1111] = tinkerforge_config(1111, uuid4())
    tinkerforge_database[2222] = tinkerforge_config(2222, uuid4())
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    monkeypatch.setattr(transport, "connect", AsyncMock())
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    enumerations = LazyEnumerations()

    async def enumerate_devices():
        loop = asyncio.get_running_loop()
        loop.call_soon(enumerations.publish, (EnumerationType.AVAILABLE, known))
        loop.call_soon(enumerations.publish, (EnumerationType.CONNECTED, booted))  # It missed the request

    enumerate_ = AsyncMock(side_effect=enumerate_devices)
    monkeypatch.setattr(transport, "enumerate", enumerate_)
    monkeypatch.setattr(transport, "read_enumeration", enumerations.read)
    configured = []
    original_configure = TinkerforgeSensor._configure  # pylint: disable=protected-access

    async def configure(self, config):
        configured.append(self.device.uid)
        return await original_configure(self, config)

    monkeypatch.setattr(TinkerforgeSensor, "_configure", configure)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while sorted(configured) != [1111, 2222] and not enumerations.dropped:
                await asyncio.sleep(0.01)
        assert not enumerations.dropped
        await asyncio.sleep(0.05)
        enumerate_.assert_awaited_once()  # The devices are not enumerated again and again
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_the_transport_listens_before_it_connects(tinkerforge_database, monkeypatch):
    """
    Every enumeration received with a connection must be processed, so the transport listens before it connects. The
    reader listens from its creation on (tinkerforge_async > 3.1.0). Here a bricklet announces itself as soon as the
    connection is established, and does not answer the enumeration that is requested afterwards.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(12345, uuid4())
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    listeners: list[asyncio.Queue] = []

    async def connect():
        assert listeners, "The enumeration is lost, because nobody listens"
        listeners[-1].put_nowait((EnumerationType.CONNECTED, device))

    def read_enumeration():
        queue: asyncio.Queue = asyncio.Queue()
        listeners.append(queue)  # The reader listens from now on

        async def read():
            while True:
                yield await queue.get()

        return read()

    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async with asyncio.timeout(3):
        async with transport.stream_data().stream() as streamer:
            reading = asyncio.ensure_future(anext(streamer))
            while "SET_TEMPERATURE_CALLBACK_CONFIGURATION" not in connection.names_of_requests():
                await asyncio.sleep(0.01)
            reading.cancel()


@pytest.mark.asyncio
async def test_the_devices_are_enumerated_again_when_the_connection_is_lost(tinkerforge_database, monkeypatch):
    """
    The reader of the enumerations fails, when the transport loses the connection. The transport connects again, even
    if no sensor is running, that would notice the lost connection by its requests. It listens and enumerates again,
    so a device, that announced itself while there was no connection, is found.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(12345, uuid4())
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    connect = AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    enumerations = LazyEnumerations()
    lost = asyncio.Event()

    async def enumerate_devices():
        if connect.await_count == 2:  # The device was plugged in, while there was no connection
            asyncio.get_running_loop().call_soon(enumerations.publish, (EnumerationType.AVAILABLE, device))

    async def read_enumeration():
        if connect.await_count == 1:
            await lost.wait()  # No device answers on the first connection
            raise ConnectionError("Tinkerforge IP Connection lost.")
        async for enumeration in enumerations.read():
            yield enumeration

    monkeypatch.setattr(transport, "enumerate", AsyncMock(side_effect=enumerate_devices))
    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while connect.await_count < 1:
                await asyncio.sleep(0.01)
            lost.set()
            while "SET_TEMPERATURE_CALLBACK_CONFIGURATION" not in connection.names_of_requests():
                await asyncio.sleep(0.01)
        assert connect.await_count == 2
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_a_bricklet_in_bootloader_mode_is_configured_again_when_it_answers_an_enumeration(
    tinkerforge_database, monkeypatch, caplog
):
    """
    A bricklet in bootloader mode is found by the enumeration, but it rejects the functions of its firmware, so its
    sensor stops. If the CONNECTED enumeration, that it sends once when its firmware starts, never arrives, the sensor
    is configured again, when the bricklet answers the next enumeration of its host, which the transport requests
    regularly.
    The connection to the host is not restarted.
    """
    connection = FakeTinkerforgeConnection()
    connection.unsupported = {"SET_TEMPERATURE_CALLBACK_CONFIGURATION"}
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(12345, uuid4())
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    connect = AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    enumerations.put_nowait((EnumerationType.AVAILABLE, device))
    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while "bootloader mode" not in caplog.text:
                await asyncio.sleep(0.01)
            connection.unsupported.clear()  # The firmware has started, but its CONNECTED enumeration is lost
            enumerations.put_nowait((EnumerationType.AVAILABLE, device))
            while "GET_TEMPERATURE_CALLBACK_CONFIGURATION" not in connection.names_of_requests():
                await asyncio.sleep(0.01)
        assert not task.done()
        connect.assert_awaited_once()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_the_devices_are_enumerated_regularly(tinkerforge_database, monkeypatch):
    """
    A bricklet, that was reset or flashed, does not always announce itself with a CONNECTED enumeration. The transport
    therefore asks for the devices again and again. A bricklet, that was not there before, is found by its answer.
    """
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    tinkerforge_database[12345] = tinkerforge_config(12345, uuid4())
    transport = TinkerforgeTransport(
        "192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4(), enumeration_interval=0.01
    )
    connect = AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()
    present: list[BrickletTemperatureV2] = []  # The devices, that answer an enumeration
    requests = 0

    async def enumerate_devices():
        nonlocal requests
        requests += 1
        for found in present:
            enumerations.put_nowait((EnumerationType.AVAILABLE, found))

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "enumerate", enumerate_devices)
    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    def configured():
        return connection.names_of_requests().count("SET_TEMPERATURE_CALLBACK_CONFIGURATION")

    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while requests < 3:  # Nothing was found, the transport keeps asking
                await asyncio.sleep(0.01)
            assert configured() == 0
            present.append(device)  # The bricklet has started without a CONNECTED enumeration
            while configured() < 1:
                await asyncio.sleep(0.01)
            answered = requests
            while requests < answered + 3:
                await asyncio.sleep(0.01)
        assert configured() == 1  # The answers of a device, that is served, do not configure it again
        assert not task.done()
        connect.assert_awaited_once()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_a_lost_connection_ends_the_regular_enumeration(tinkerforge_database, monkeypatch):
    """If the regular enumeration fails, because the connection is lost, the transport is restarted."""
    del tinkerforge_database  # No device has a config
    transport = TinkerforgeTransport(
        "192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4(), enumeration_interval=0.01
    )
    connect = AsyncMock()
    monkeypatch.setattr(transport, "connect", connect)
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock(side_effect=[None, NotConnectedError("lost"), None]))

    async def read_enumeration():
        await asyncio.Future()
        yield  # pragma: no cover  # Makes this an async generator

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass  # pragma: no cover  # There is no device

    task = asyncio.create_task(run())
    try:
        async with asyncio.timeout(3):
            while connect.await_count < 2:
                await asyncio.sleep(0.01)
        assert not task.done()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def test_the_factory_creates_the_transport_from_the_host_config():
    """
    The host config of the database contains the uuid, the label and the enumeration interval of the host. They are
    used by the transport.
    """
    host_uuid = uuid4()
    config: dict[str, Any] = {
        "driver": "tinkerforge2",
        "hostname": "192.0.2.1",
        "port": 4223,
        "pad": None,
        "sad": None,
        "node_id": None,
        "reconnect_interval": None,
        "enumeration_interval": 2.5,
        "enabled": True,
        "label": "Stack",
        "description": "",
        "uuid": host_uuid,
    }
    transport = transport_factory.get(**config)
    assert isinstance(transport, TinkerforgeTransport)
    assert (transport.uuid, transport.label) == (host_uuid, "Stack")
    assert transport.enumeration_interval == 2.5
    # A host config without an enumeration interval uses the default
    config_without_interval: dict[str, Any] = config | {"enumeration_interval": None}
    assert transport_factory.get(**config_without_interval).enumeration_interval == 5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exit_code, removed, level",
    [(None, True, "INFO"), (ConnectionResetError("reset"), False, "WARNING"), (TimeoutError(), False, "WARNING")],
    ids=["closed", "reset", "timeout"],
)
async def test_all_devices_of_a_host_are_gone_when_it_disconnects(exit_code, removed, level, caplog):
    """
    When the connection to the host is closed, all its devices are gone. If it was closed without an error, they are
    removed. After an error, they are only offline, and a warning is logged.
    """
    host_uuid = uuid4()
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=host_uuid)
    collector, events = await collect_presence_events()

    with caplog.at_level("INFO"):
        transport.on_disconnect(exit_code)
    assert [record.levelname for record in caplog.records] == [level]
    await asyncio.sleep(0)
    collector.cancel()

    assert events == [DeviceLostEvent(host_uuid=host_uuid, removed=removed)]


@pytest.mark.asyncio
async def test_the_devices_of_a_host_are_gone_when_the_connection_ends(tinkerforge_database, monkeypatch):
    """The devices with a config are published by their sensors. When the connection is closed, they are all gone."""
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, connection))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, sensor_uuid)
    host_uuid = uuid4()
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=host_uuid)
    monkeypatch.setattr(transport, "connect", AsyncMock())
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())

    async def read_enumeration():
        yield EnumerationType.CONNECTED, device
        await asyncio.Event().wait()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)
    collector, events = await collect_presence_events()

    connection.callback(device, CallbackID.TEMPERATURE, "h", 2315)
    connected = []
    with sensor_registry.track_host(HostEntry.from_transport(transport)) as host:
        await asyncio.wait_for(
            transport.stream_data()[:1] | pipe.action(lambda _: connected.append(host.connected)) | pipe.list(),
            timeout=3,
        )
        # The transport reported, that it was connected while streaming, and disconnected when it was closed
        assert connected == [True] and not host.connected
    await asyncio.sleep(0)
    collector.cancel()
    host_events = [event for event in events if isinstance(event, (HostStateEvent, HostReleasedEvent))]
    assert [getattr(event, "connected", None) for event in host_events] == [False, True, False, None]
    events = [event for event in events if event not in host_events]

    # The device is announced by the id of its config, not by its uid, because the uid can be changed
    assert events[0] == DeviceFoundEvent(
        host_uuid=host_uuid,
        driver="Temperature Bricklet 2.0",
        device_uuid=sensor_uuid,
        label="Test bricklet",
        enabled=True,
        uid=12345,
        device_type=2113,
        timestamp=events[0].timestamp,
    )
    # The sensor stopped first and went offline, then the connection was closed without an error, so all devices of
    # the host are removed
    assert events[1:] == [
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid),
        DeviceLostEvent(host_uuid=host_uuid, removed=True),
    ]


@pytest.mark.asyncio
async def test_a_disconnected_bricklet_is_removed(tinkerforge_database, monkeypatch):
    """
    A bricklet, that is replaced by a new sensor after a reset, is only offline for a moment. A bricklet, that the host
    reports as disconnected, went away gracefully and is removed: its info and online topics are deleted. When the
    transport is cancelled, e.g. because the host config changed, the connection is closed without an error and all
    devices of the host are removed.
    """
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, FakeTinkerforgeConnection()))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, sensor_uuid)
    host_uuid = uuid4()
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=host_uuid)
    monkeypatch.setattr(transport, "connect", AsyncMock())
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)
    collector, events = await collect_presence_events()

    async def wait_for_events(count):
        async with asyncio.timeout(3):
            while sum(isinstance(event, (DeviceFoundEvent, DeviceLostEvent)) for event in events) < count:
                await asyncio.sleep(0.01)

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    enumerations.put_nowait((EnumerationType.AVAILABLE, device))
    task = asyncio.create_task(run())
    try:
        await wait_for_events(1)
        enumerations.put_nowait((EnumerationType.CONNECTED, device))  # The bricklet was reset
        await wait_for_events(3)
        enumerations.put_nowait((EnumerationType.DISCONNECTED, device))  # The bricklet was unplugged
        await wait_for_events(4)
        assert not task.done()  # Only the sensor stopped, not the transport
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    await asyncio.sleep(0)
    collector.cancel()

    events = [event for event in events if isinstance(event, (DeviceFoundEvent, DeviceLostEvent))]
    assert [type(event) for event in events[:3:2]] == [DeviceFoundEvent] * 2
    assert {(event.host_uuid, event.device_uuid) for event in events[:3:2]} == {(host_uuid, sensor_uuid)}
    assert events[1:2] + events[3:] == [
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid),  # Replaced by a new sensor: offline
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid, removed=True),  # Disconnected: removed
        DeviceLostEvent(host_uuid=host_uuid, removed=True),  # Cancelled: closed without an error
    ]

    # The presence manager deletes the topics of the disconnected bricklet
    manager = PresenceManager(
        NodeStatus(NodeInfo(node_id=uuid4(), label="Lab", hostname="lab", address=None, version="5.1.0")),
        MQTTParams.model_validate({"hosts": "broker.example:1883", "username": "user", "password": "secret"}),
    )
    for event in events[:4]:
        manager.handle_event(event)
    assert not manager.devices
    assert manager.pending == {manager.device_topic(host_uuid, sensor_uuid, kind): "" for kind in ("info", "online")}


@pytest.mark.asyncio
async def test_a_bricklet_that_is_plugged_in_again_is_found_by_an_enumeration(tinkerforge_database, monkeypatch):
    """
    A bricklet, that was reported as disconnected, does not always announce itself (CONNECTED), when it is back. It is
    then found by the regular enumeration: its answer (AVAILABLE) starts a new sensor, because the old one has stopped.
    """
    device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, FakeTinkerforgeConnection()))
    sensor_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, sensor_uuid)
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=uuid4())
    monkeypatch.setattr(transport, "connect", AsyncMock())
    monkeypatch.setattr(transport, "disconnect", AsyncMock())
    monkeypatch.setattr(transport, "enumerate", AsyncMock())
    enumerations: asyncio.Queue = asyncio.Queue()

    async def read_enumeration():
        while True:
            yield await enumerations.get()

    monkeypatch.setattr(transport, "read_enumeration", read_enumeration)
    collector, events = await collect_presence_events()

    def presence():
        return [type(event) for event in events if isinstance(event, (DeviceFoundEvent, DeviceLostEvent))]

    async def run():
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    enumerations.put_nowait((EnumerationType.AVAILABLE, device))
    task = asyncio.create_task(run())
    try:
        await wait_until(lambda: presence() == [DeviceFoundEvent])
        enumerations.put_nowait((EnumerationType.DISCONNECTED, device))  # The bricklet was unplugged
        await wait_until(lambda: presence() == [DeviceFoundEvent, DeviceLostEvent])
        enumerations.put_nowait((EnumerationType.AVAILABLE, device))  # It is back and answers an enumeration
        await wait_until(lambda: presence() == [DeviceFoundEvent, DeviceLostEvent, DeviceFoundEvent])
        assert (sensor_registry.sensors[0].uid, sensor_registry.sensors[0].uuid) == (12345, sensor_uuid)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        collector.cancel()


async def wait_until(condition, timeout: float = 3) -> None:
    """Wait until the condition is true"""
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


class FakeHost:
    """A brick daemon with a bricklet of uid 12345. The test sends its enumerations."""

    def __init__(self, monkeypatch, address):
        self.transport = stack(address)
        self.device = BrickletTemperatureV2(12345, cast(IPConnectionAsync, FakeTinkerforgeConnection()))
        self.enumerations: asyncio.Queue = asyncio.Queue()
        for name in ("connect", "disconnect", "enumerate"):
            monkeypatch.setattr(self.transport, name, AsyncMock())
        monkeypatch.setattr(self.transport, "read_enumeration", self._read_enumeration)

    @property
    def uuid(self):
        """The uuid of the host"""
        return self.transport.uuid

    async def _read_enumeration(self):
        while True:
            item = await self.enumerations.get()
            if isinstance(item, Exception):
                raise item
            yield item

    def fail(self, error: Exception) -> None:
        """Lose the connection to the host with an error"""
        self.enumerations.put_nowait(error)

    def send(self, enumeration_type: EnumerationType, device=None) -> None:
        """Send an enumeration of the bricklet or another device"""
        self.enumerations.put_nowait((enumeration_type, self.device if device is None else device))

    async def run(self) -> None:
        """Serve the host like the host manager does, which restarts the transport after an unexpected error"""
        # pylint: disable-next=import-outside-toplevel,protected-access
        from managers import HostManager

        # pylint: disable-next=protected-access
        async with HostManager._stream_transport(self.transport, restart_interval=0.05).stream() as streamer:
            async for _ in streamer:
                pass


def served() -> set:
    """The hosts and uids of the sensors, that are registered as connected"""
    return {(entry.host, entry.uid) for entry in sensor_registry.sensors}


@pytest.mark.asyncio
async def test_the_same_uid_on_several_hosts(tinkerforge_database, monkeypatch, caplog):
    """
    Several hosts of one node each have a bricklet with the same uid. The first sensor serves the uid. The others log a
    warning once and wait, without registering or announcing the device and without disturbing the other devices of
    their host. Their transports are not restarted. A DISCONNECTED enumeration of a waiting host only stops its own
    sensor. When the serving sensor stops, a waiting sensor takes over.
    """
    uids = {uuid4(): uid for uid in (12345, 777)}  # The uids of the sensor configs, by which the devices are announced
    for device_uuid, uid in uids.items():
        tinkerforge_database[uid] = tinkerforge_config(uid, device_uuid)
    hosts = [FakeHost(monkeypatch, address) for address in ("192.0.2.1", "192.0.2.2", "192.0.2.3")]
    collector, events = await collect_presence_events()

    def warnings():
        return [record.getMessage() for record in caplog.records if "is already served by host" in record.getMessage()]

    def found_on():
        return [(event.host_uuid, uids[event.device_uuid]) for event in events if isinstance(event, DeviceFoundEvent)]

    tasks = [asyncio.create_task(host.run()) for host in hosts]
    try:
        with caplog.at_level("WARNING"):
            hosts[0].send(EnumerationType.CONNECTED)
            await wait_until(lambda: found_on() == [(hosts[0].uuid, 12345)])
            hosts[1].send(
                EnumerationType.CONNECTED,
                BrickletTemperatureV2(777, cast(IPConnectionAsync, FakeTinkerforgeConnection())),
            )
            hosts[1].send(EnumerationType.CONNECTED)
            hosts[2].send(EnumerationType.CONNECTED)
            await wait_until(lambda: len(warnings()) == 2 and (hosts[1].uuid, 777) in served())
            await asyncio.sleep(0.05)
            # The waiting sensors are not registered, the other device of the second host is served
            assert served() == {(hosts[0].uuid, 12345), (hosts[1].uuid, 777)}
            assert await event_bus.call("nodes/tinkerforge/12345/status") == DeviceStatus()
            assert sorted(warnings()) == [
                f"The Tinkerforge device with uid 12345 on host {host.uuid} ({host.transport.label}) is already served"
                f" by host {hosts[0].uuid} ({hosts[0].transport.label}) of this node. Two devices with the same uid"
                " cannot be served at the same time. It is served, when the other device is gone."
                for host in sorted(hosts[1:], key=lambda host: str(host.uuid))
            ]

            # The bricklet of the first host is unplugged: a waiting sensor takes over, the other one keeps waiting
            hosts[0].send(EnumerationType.DISCONNECTED)
            await wait_until(lambda: len(served()) == 2 and (hosts[0].uuid, 12345) not in served())
            await asyncio.sleep(0.05)
            (holder,) = [host for host in hosts[1:] if (host.uuid, 12345) in served()]
            (waiting,) = [host for host in hosts[1:] if host is not holder]
            assert found_on()[-1] == (holder.uuid, 12345)  # Only the sensor, that took over, announced the device

            # The bricklet of the waiting host is unplugged: only its waiting sensor stops
            waiting.send(EnumerationType.DISCONNECTED)
            await asyncio.sleep(0.05)
            assert served() == {(holder.uuid, 12345), (hosts[1].uuid, 777)}
            assert await event_bus.call("nodes/tinkerforge/12345/status") == DeviceStatus()

            # The bricklet of the serving host is unplugged as well: the stopped sensor does not take over
            holder.send(EnumerationType.DISCONNECTED)
            await wait_until(lambda: served() == {(hosts[1].uuid, 777)})
            await asyncio.sleep(0.05)
            assert served() == {(hosts[1].uuid, 777)}
            assert (waiting.uuid, 12345) not in found_on()
            assert len(warnings()) == 2  # Each waiting sensor warned once
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        collector.cancel()
    assert not [record for record in caplog.records if "Restarting the transport" in record.getMessage()]


@pytest.mark.asyncio
async def test_a_device_with_the_same_uid_takes_over_after_a_connection_error(tinkerforge_database, monkeypatch):
    """
    When the connection to the host of the serving sensor fails, its device is only offline. A waiting sensor of another
    host takes over and announces the device. The presence manager then removes the device from the old host, because
    it moved to another host of this node.
    """
    device_uuid = uuid4()
    tinkerforge_database[12345] = tinkerforge_config(12345, device_uuid)
    first, second = FakeHost(monkeypatch, "192.0.2.1"), FakeHost(monkeypatch, "192.0.2.2")
    collector, events = await collect_presence_events()
    tasks = [asyncio.create_task(host.run()) for host in (first, second)]
    try:
        first.send(EnumerationType.CONNECTED)
        await wait_until(lambda: served() == {(first.uuid, 12345)})
        second.send(EnumerationType.CONNECTED)
        await asyncio.sleep(0.05)
        first.fail(ConnectionResetError("Connection reset by peer"))
        await wait_until(lambda: served() == {(second.uuid, 12345)})
        await asyncio.sleep(0.05)
        # The events until the takeover. Cancelling the transports below closes their connections without an error.
        device_events = [event for event in events if isinstance(event, (DeviceFoundEvent, DeviceLostEvent))]
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        collector.cancel()

    # The device went offline on the first host, it was not removed
    assert DeviceLostEvent(host_uuid=first.uuid, device_uuid=device_uuid) in device_events
    assert not [event for event in device_events if isinstance(event, DeviceLostEvent) and event.removed]
    node_info = NodeInfo(node_id=uuid4(), label="Lab", hostname="lab", address=None, version="5.1.0")
    manager = PresenceManager(
        NodeStatus(node_info),
        MQTTParams.model_validate({"hosts": "broker.example:1883", "username": "user", "password": "secret"}),
    )
    for event in device_events:
        manager.handle_event(event)
    assert manager.online == {(second.uuid, device_uuid): True}
    assert manager.pending[manager.device_topic(first.uuid, device_uuid, "info")] == ""
    assert manager.pending[manager.device_topic(first.uuid, device_uuid, "online")] == ""
