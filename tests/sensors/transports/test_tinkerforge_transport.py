"""Tests for the transport of Tinkerforge bricks and bricklets."""

import asyncio
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiostream import pipe
from tinkerforge_async.bricklet_ptc_v2 import BrickletPtcV2
from tinkerforge_async.bricklet_temperature_v2 import BrickletTemperatureV2, CallbackID
from tinkerforge_async.ip_connection import EnumerationType

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent
from sensors.drivers.tinkerforge import TinkerforgeSensor
from sensors.transports.tinkerforge import TinkerforgeTransport
from sensors.transports.transport_factory import transport_factory
from tests.fake_tinkerforge import FakeTinkerforgeConnection, tinkerforge_config


def test_properties():
    """The transport describes its host."""
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=None, label="Stack", uuid=uuid4())
    assert (transport.uri, transport.label, transport.reconnect_interval) == ("192.0.2.1:4223", "Stack", 1)
    assert TinkerforgeTransport.driver() == "tinkerforge2"


def test_only_the_first_enumeration_of_a_device_creates_a_sensor():
    """
    The first enumeration of a uid creates a sensor stream. Later enumerations of the same uid do not create a second
    one, but a CONNECTED enumeration restarts the existing sensor. Disconnected devices are not created.
    """
    device = BrickletTemperatureV2(12345, FakeTinkerforgeConnection())
    queues: dict = {}
    assert TinkerforgeTransport.route_enumeration(queues, (EnumerationType.DISCONNECTED, device)) is None
    assert not queues

    assert TinkerforgeTransport.route_enumeration(queues, (EnumerationType.AVAILABLE, device)) is not None
    assert queues[12345].qsize() == 1

    assert TinkerforgeTransport.route_enumeration(queues, (EnumerationType.AVAILABLE, device)) is None
    assert queues[12345].qsize() == 1  # a known device is not restarted, when it is only reported as available
    assert TinkerforgeTransport.route_enumeration(queues, (EnumerationType.CONNECTED, device)) is None
    assert queues[12345].qsize() == 2  # but it is restarted, when it was reset
    assert TinkerforgeTransport.route_enumeration(queues, (EnumerationType.DISCONNECTED, device)) is None
    assert queues[12345].qsize() == 2


@pytest.mark.asyncio
async def test_disconnected_devices_are_notified():
    """When a device is disconnected, its sensor is told to stop."""
    device = BrickletTemperatureV2(12345, FakeTinkerforgeConnection())
    removed = event_bus.subscribe("nodes/tinkerforge/12345/remove")
    waiting = asyncio.ensure_future(anext(removed))
    await asyncio.sleep(0)

    await TinkerforgeTransport.notify_device((EnumerationType.CONNECTED, device))  # no notification
    await TinkerforgeTransport.notify_device((EnumerationType.DISCONNECTED, device))

    assert await asyncio.wait_for(waiting, timeout=1) is None
    await removed.aclose()


@pytest.mark.asyncio
async def test_the_transport_streams_the_data_of_the_devices_it_finds(tinkerforge_database, monkeypatch):
    """The transport connects, enumerates the devices, creates a sensor for each new device, and streams its data."""
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, connection)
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
    device = BrickletTemperatureV2(12345, connection)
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
    device = BrickletPtcV2(5555, connection)
    tinkerforge_database[5555] = tinkerforge_config(
        5555,
        uuid4(),
        on_connect=[{"function": "set_moving_average_configuration", "args": [1, 1], "kwargs": {}, "timeout": 1}],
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
    known, booted = BrickletTemperatureV2(1111, connection), BrickletTemperatureV2(2222, connection)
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
    device = BrickletTemperatureV2(12345, connection)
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
    device = BrickletTemperatureV2(12345, connection)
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
async def test_an_enumerated_device_is_announced_to_its_sensor():
    """A sensor, that was stopped, is told when its device answers an enumeration, but not when it is replaced."""
    device = BrickletTemperatureV2(12345, FakeTinkerforgeConnection())
    available = event_bus.subscribe("nodes/tinkerforge/12345/available")
    waiting = asyncio.ensure_future(anext(available))
    await asyncio.sleep(0)

    await TinkerforgeTransport.notify_device((EnumerationType.CONNECTED, device))  # no notification
    await asyncio.sleep(0)
    assert not waiting.done()
    await TinkerforgeTransport.notify_device((EnumerationType.AVAILABLE, device))

    assert await asyncio.wait_for(waiting, timeout=1) is None
    await available.aclose()


@pytest.mark.asyncio
async def test_a_bricklet_in_bootloader_mode_is_configured_again_when_it_answers_an_enumeration(
    tinkerforge_database, monkeypatch, caplog
):
    """
    A bricklet in bootloader mode is found by the enumeration, but it rejects the functions of its firmware, so its
    sensor stops. If the CONNECTED enumeration, that it sends once when its firmware starts, never arrives, the sensor
    is configured again, when the bricklet answers the next enumeration of its host, e.g. requested by another client.
    The connection to the host is not restarted.
    """
    connection = FakeTinkerforgeConnection()
    connection.unsupported = {"SET_TEMPERATURE_CALLBACK_CONFIGURATION"}
    device = BrickletTemperatureV2(12345, connection)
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


def presence_events():
    """Subscribe to the presence events of the transports. Returns the subscription and a list of received events."""
    events: list = []
    subscription = event_bus.subscribe(PRESENCE_EVENT_TOPIC)

    async def collect():
        async for event in subscription:
            events.append(event)

    return asyncio.create_task(collect()), events


def test_the_factory_creates_the_transport_from_the_host_config():
    """The host config of the database contains the uuid and the label of the host. Both are used by the transport."""
    host_uuid = uuid4()
    config = {
        "driver": "tinkerforge2",
        "hostname": "192.0.2.1",
        "port": 4223,
        "pad": None,
        "sad": None,
        "node_id": None,
        "reconnect_interval": None,
        "enabled": True,
        "label": "Stack",
        "description": "",
        "uuid": host_uuid,
    }
    transport = transport_factory.get(**config)
    assert isinstance(transport, TinkerforgeTransport)
    assert (transport.uuid, transport.label) == (host_uuid, "Stack")


@pytest.mark.asyncio
async def test_all_devices_of_a_host_are_gone_when_it_disconnects():
    """When the connection to the host is closed, all its devices are gone."""
    host_uuid = uuid4()
    transport = TinkerforgeTransport("192.0.2.1", 4223, reconnect_interval=0, label="Stack", uuid=host_uuid)
    collector, events = presence_events()
    await asyncio.sleep(0)

    transport.on_disconnect(None)
    await asyncio.sleep(0)
    collector.cancel()

    assert events == [DeviceLostEvent(host_uuid=host_uuid)]


@pytest.mark.asyncio
async def test_the_devices_of_a_host_are_gone_when_the_connection_ends(tinkerforge_database, monkeypatch):
    """The devices with a config are published by their sensors. When the connection is closed, they are all gone."""
    connection = FakeTinkerforgeConnection()
    device = BrickletTemperatureV2(12345, connection)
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
    collector, events = presence_events()
    await asyncio.sleep(0)

    connection.callback(device, CallbackID.TEMPERATURE, "h", 2315)
    await asyncio.wait_for(transport.stream_data()[:1] | pipe.list(), timeout=3)
    await asyncio.sleep(0)
    collector.cancel()

    # The device is announced by the id of its config, not by its uid, because the uid can be changed
    assert events[0] == DeviceFoundEvent(
        host_uuid=host_uuid,
        host_label="Stack",
        driver="tinkerforge2",
        device_uuid=sensor_uuid,
        uid=12345,
        device_type="Temperature Bricklet 2.0",
        timestamp=events[0].timestamp,
    )
    assert set(events[1:]) == {
        DeviceLostEvent(host_uuid=host_uuid),
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid),
    }
