"""Tests for the transports of generic devices (Ethernet, Prologix GPIB, Linux-GPIB) and the factories."""

# The tests intentionally exercise private helpers.
# pylint: disable=protected-access

import asyncio
import copy
import dataclasses
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, call
from uuid import UUID, uuid4

import pytest
from aiostream import operator, pipe
from async_gpib import GpibError
from kraken_config_models import HOST_ADDRESS_FIELDS, SensorHostModel

from async_event_bus import event_bus
from data_types import (
    DataEvent,
    DeviceFoundEvent,
    DeviceLostEvent,
    HostReleasedEvent,
    HostStateEvent,
)
from errors import UnknownDriverError
from sensor_registry import HostEntry, sensor_registry
from sensors.drivers.hp3478a_driver import Hp3478ADriver
from sensors.factories.sensor_factory import sensor_factory
from sensors.transports import ethernet
from sensors.transports.ethernet import EthernetTransport, HislipTransport, Vxi11Transport
from sensors.transports.generic_transport import GenericTransport
from sensors.transports.gpib_connection import GpibConnection
from sensors.transports.linux_gpib import LinuxGpibTransport
from sensors.transports.prologix_ethernet import PrologixEthernetTransport
from sensors.transports.transport_factory import transport_factory
from tests.presence_events import collect_presence_events


class FakeScpiInstrument:
    """An SCPI instrument on a local TCP port that answers *IDN? and MEAS? and records the commands received."""

    def __init__(self) -> None:
        self.commands: list[str] = []
        self.server: asyncio.Server | None = None
        self.writers: list[asyncio.StreamWriter] = []
        self.replies = {"*IDN?": "ACME Instruments,Model 1,1234,1.0\n", "MEAS?": "1.5\n"}

    @property
    def port(self) -> int:
        """The TCP port the instrument listens on."""
        assert self.server is not None
        return self.server.sockets[0].getsockname()[1]

    async def __aenter__(self) -> "FakeScpiInstrument":
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *_exc_info) -> None:
        assert self.server is not None
        self.server.close()
        await self.server.wait_closed()

    def close_connections(self) -> None:
        """Drop the connections of all clients, as if the instrument was switched off."""
        for writer in self.writers:
            writer.transport.abort()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.writers.append(writer)
        while line := await reader.readline():
            command = line.decode().strip()
            self.commands.append(command)
            if command in self.replies:
                writer.write(self.replies[command].encode())
                await writer.drain()
        writer.close()


# async_gpib exports GpibError as a variable of type type[Exception], because the class depends on the GPIB library
# installed. Mypy cannot use a variable as a base class, so the base is typed as Any.
GpibErrorBase: Any = GpibError


class FakeGpibError(GpibErrorBase):
    """A GpibError that does not query the error code from the GPIB library, which is not installed for the tests."""

    def __init__(self, message: str) -> None:  # pylint: disable=super-init-not-called
        Exception.__init__(self, message)  # pylint: disable=non-parent-init-called


def scpi_sensor_config(host_uuid, sensor_uuid):
    """The config of a generic SCPI sensor as it is served by the database."""
    return {
        "uuid": sensor_uuid,
        "host": host_uuid,
        "driver": "generic_scpi2",
        "enabled": True,
        "label": "Test sensor",
        "description": "",
        "interval": 0.01,
        "on_connect": [],
        "on_read": {"function": "query_number", "args": ["MEAS?"], "kwargs": {}, "timeout": 1},
        "on_after_read": [],
        "on_disconnect": [],
        "type": "generic",
        "channels": [{"sid": 0, "topic": "sensors/test", "unit": "V", "description": ""}],
    }


@pytest.fixture(name="generic_sensor_database")
def generic_sensor_database_fixture():
    """Serve the configs of generic sensors over the event bus, like the database does."""
    configs: dict[UUID, dict[str, Any]] = {}

    async def get_config(host_uuid):
        # The database returns a new document for each query. The sensor changes the config it receives.
        return copy.deepcopy(configs.get(host_uuid))

    event_bus.register("db_generic_sensors/get_config", get_config)
    yield configs
    event_bus.unregister("db_generic_sensors/get_config")


@pytest.mark.asyncio
async def test_ethernet_transport_streams_the_data_of_its_device(generic_sensor_database):
    """The transport connects, creates the device from the database config, and streams its measurements."""
    host_uuid, sensor_uuid = uuid4(), uuid4()
    generic_sensor_database[host_uuid] = scpi_sensor_config(host_uuid, sensor_uuid)

    async with FakeScpiInstrument() as instrument:
        transport = EthernetTransport(
            uuid=host_uuid, hostname="127.0.0.1", port=instrument.port, reconnect_interval=0, label="Test host"
        )
        registered = []
        collector, presence = await collect_presence_events()
        connected = []
        with sensor_registry.track_host(HostEntry.from_transport(transport)) as host:
            events = await asyncio.wait_for(
                transport.stream_data()[:2]
                | pipe.action(lambda _: registered.extend(sensor_registry.sensors))
                | pipe.action(lambda _: connected.append(host.connected))
                | pipe.list(),
                timeout=5,
            )
            # The transport reported, that it was connected while streaming, and disconnected when it was closed
            assert connected == [True, True] and not host.connected
        await asyncio.sleep(0)
        collector.cancel()
        port = instrument.port

    # The sensor was announced as found by its host with the id of its config and the name of its driver, then again
    # with its reply to *IDN?. When the stream was closed, the sensor stopped first and went offline, then
    # the connection was closed without an error, so all devices are removed.
    presence = [event for event in presence if not isinstance(event, (HostStateEvent, HostReleasedEvent))]
    found = DeviceFoundEvent(
        host_uuid=host_uuid,
        driver="generic_scpi2",  # The sensor driver of the device, not the driver of its host
        device_uuid=sensor_uuid,
        label="Test sensor",
        enabled=True,
        timestamp=presence[0].timestamp,
    )
    assert presence == [
        found,
        dataclasses.replace(found, driver="ACME Instruments,Model 1,1234,1.0", timestamp=presence[1].timestamp),
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid),
        DeviceLostEvent(host_uuid=host_uuid, removed=True),
    ]

    assert all(isinstance(event, DataEvent) for event in events)
    assert [(event.sender, event.sid, event.topic, event.value, event.unit) for event in events] == [
        (sensor_uuid, 0, "sensors/test", Decimal("1.5"), "V")
    ] * 2
    assert instrument.commands[:3] == ["*IDN?", "MEAS?", "MEAS?"]
    # The sensor was registered as connected while its data was streamed
    sensor = registered[0]
    assert (sensor.driver, sensor.host, sensor.uuid, sensor.label) == (
        "generic_scpi2",
        host_uuid,
        sensor_uuid,
        "Test sensor",
    )
    assert sensor.configured and sensor.enabled
    assert sensor not in sensor_registry.sensors
    assert (transport.name, transport.label, transport.uri) == ("Ethernet host", "Test host", f"127.0.0.1:{port}")
    assert EthernetTransport.driver() == "generic_ethernet2"


def test_create_device_without_config():
    """Without a config, there is no device."""
    assert GenericTransport._create_device(Mock(), None) == (None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("config", [None, {"driver": "unknown"}], ids=["removed", "no driver"])
async def test_a_config_without_a_device_streams_nothing(config):
    """A removed config or one without a driver has no device, so there is no data to stream."""
    assert await (GenericTransport._stream_device(Mock(), config, None) | pipe.list()) == []


def test_create_device_with_an_unknown_driver(caplog):
    """A config with an unknown driver creates no device and logs a warning."""
    with caplog.at_level("WARNING"):
        assert GenericTransport._create_device(Mock(), {"driver": "unknown", "uuid": uuid4()}) == (None, None)
    assert "No driver available for device 'unknown'" in caplog.text


def test_create_device_with_a_faulty_driver(caplog, monkeypatch):
    """An error while creating a device is logged, so that the transport keeps listening for config updates."""
    monkeypatch.setattr(sensor_factory, "get", Mock(side_effect=RuntimeError("broken")))
    with caplog.at_level("ERROR"):
        assert GenericTransport._create_device(Mock(), {"driver": "generic_scpi2"}) == (None, None)
    assert "Error while creating device 'generic_scpi2'" in caplog.text


def failing_once(error: Exception):
    """A stream factory whose stream raises `error` on the first run and yields "data" on the second run."""
    runs = 0

    @operator
    async def generate():
        nonlocal runs
        runs += 1
        if runs == 1:
            raise error
        yield "data"

    def factory(*_args):
        # Like the streams of the transports, the stream can be iterated again, which restarts it
        return generate()

    return factory


@pytest.mark.asyncio
async def test_prologix_transport_restarts_the_device_after_invalid_data(monkeypatch):
    """A ValueError, e.g. caused by garbled data, restarts the device stream."""
    monkeypatch.setattr(GenericTransport, "_stream_data", failing_once(ValueError("garbled data")))
    transport = PrologixEthernetTransport(
        hostname="127.0.0.1", port=1234, pad=5, sad=0, reconnect_interval=0, uuid=uuid4(), label="Prologix"
    )

    assert await asyncio.wait_for(transport._stream_data(transport) | pipe.list(), timeout=1) == ["data"]
    assert (PrologixEthernetTransport.driver(), transport.uri) == ("prologix_gpib2", "127.0.0.1:1234")


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [FakeGpibError("bus error"), TimeoutError()])
async def test_linux_gpib_transport_reconnects_after_gpib_errors_and_timeouts(monkeypatch, error):
    """GPIB errors and timeouts (lost sync) restart the connection."""
    monkeypatch.setattr(LinuxGpibTransport, "_stream_data", failing_once(error))
    transport = LinuxGpibTransport(board="gpib0", pad=5, sad=0, reconnect_interval=0, uuid=uuid4(), label="GPIB")

    assert await asyncio.wait_for(transport.stream_data() | pipe.list(), timeout=1) == ["data"]
    assert (LinuxGpibTransport.driver(), transport.uri) == ("linux-gpib", "gpib0")


def test_sensor_factory():
    """The sensor factory knows the registered drivers and rejects unknown drivers."""
    assert sensor_factory.has("generic_scpi2")
    assert not sensor_factory.has("unknown")
    with pytest.raises(UnknownDriverError):
        sensor_factory.get("unknown", connection=Mock())


def test_transport_factory():
    """The transport factory creates the transports of the registered drivers and rejects unknown drivers."""
    transport = transport_factory.get(
        "generic_ethernet2", uuid=uuid4(), hostname="127.0.0.1", port=1234, reconnect_interval=1, label="Host"
    )
    assert isinstance(transport, EthernetTransport)
    with pytest.raises(UnknownDriverError):
        transport_factory.get("unknown")


@pytest.mark.parametrize("driver", HOST_ADDRESS_FIELDS)
def test_the_transports_are_created_with_the_address_of_their_driver(driver):
    """Each driver, that the host model knows, is registered and gets its address from a valid host config."""
    address = {"hostname": "127.0.0.1", "port": 1234, "board": 0, "pad": 5}
    host = SensorHostModel.model_validate(
        {name: address[name] for name in HOST_ADDRESS_FIELDS[driver]}
        | {"driver": driver, "reconnect_interval": 1, "label": "Host"}
    )

    transport = transport_factory.get(uuid=host.id, **host.model_dump(exclude={"id"}))

    assert transport.uri == {"linux-gpib": "0", "vxi11": "127.0.0.1"}.get(driver, "127.0.0.1:1234")


def test_the_sensor_factory_creates_hp3478a_multimeters():
    """An HP 3478A multimeter is created with its own driver, which uses the connection of the transport."""
    connection = Mock()
    device = sensor_factory.get("hp3478a2", connection=connection, uuid=uuid4())

    assert isinstance(device, Hp3478ADriver)
    assert device.connection is connection
    assert Hp3478ADriver.driver() == "hp3478a2"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exit_code, removed",
    [(None, True), (ConnectionResetError("reset"), False), (TimeoutError(), False)],
    ids=["closed", "reset", "timeout"],
)
async def test_the_devices_of_a_host_are_removed_only_if_it_disconnects_gracefully(exit_code, removed):
    """
    When the connection to a host is closed without an error, all its devices are removed. After an error, they are
    only offline. The sensors have already gone offline themselves.
    """
    transport = EthernetTransport(uuid=uuid4(), hostname="192.0.2.1", port=5025, reconnect_interval=0, label="Host")
    collector, events = await collect_presence_events()
    GenericTransport._on_disconnect(transport, exit_code)
    await asyncio.sleep(0)
    collector.cancel()
    assert [event for event in events if isinstance(event, DeviceLostEvent)] == [
        DeviceLostEvent(host_uuid=transport.uuid, removed=removed)
    ]


@pytest.mark.asyncio
async def test_the_devices_of_a_host_stay_offline_after_a_connection_error(generic_sensor_database):
    """When the connection to the instrument is lost, the sensor and all devices of the host are only offline."""
    host_uuid, sensor_uuid = uuid4(), uuid4()
    generic_sensor_database[host_uuid] = scpi_sensor_config(host_uuid, sensor_uuid)
    collector, events = await collect_presence_events()
    async with FakeScpiInstrument() as instrument:
        transport = EthernetTransport(
            uuid=host_uuid, hostname="127.0.0.1", port=instrument.port, reconnect_interval=0, label="Test host"
        )
        async with transport._stream_data(transport).stream() as streamer:
            await asyncio.wait_for(anext(streamer), timeout=5)
            instrument.close_connections()
            with pytest.raises(ConnectionError, match="closed the connection"):
                async with asyncio.timeout(5):
                    async for _ in streamer:
                        pass
    await asyncio.sleep(0)
    collector.cancel()
    assert [event for event in events if isinstance(event, DeviceLostEvent)] == [
        DeviceLostEvent(host_uuid=host_uuid, device_uuid=sensor_uuid),
        DeviceLostEvent(host_uuid=host_uuid),
    ]


@pytest.mark.asyncio
async def test_a_scpi_device_that_does_not_answer_idn_restarts_the_transport(generic_sensor_database):
    """
    A device, that does not answer *IDN?, does not block its sensor forever. After the timeout of `on_read`, the
    connection fails with a TimeoutError, like after a read without a reply. The transport then connects again.
    """
    host_uuid, sensor_uuid = uuid4(), uuid4()
    config = scpi_sensor_config(host_uuid, sensor_uuid)
    config["on_read"]["timeout"] = 0.05
    generic_sensor_database[host_uuid] = config
    async with FakeScpiInstrument() as instrument:
        del instrument.replies["*IDN?"]
        transport = EthernetTransport(
            uuid=host_uuid, hostname="127.0.0.1", port=instrument.port, reconnect_interval=0, label="Test host"
        )
        async with asyncio.timeout(5) as deadline:
            with pytest.raises(TimeoutError):
                await (transport._stream_data(transport) | pipe.list())
        assert not deadline.expired()

    assert instrument.commands == ["*IDN?"]  # Nothing was read from the device, that lost its synchronization


@pytest.mark.asyncio
async def test_a_reconnected_scpi_device_is_announced_with_the_identification_read_last(generic_sensor_database):
    """
    After a reconnect, the device is announced with the *IDN? reply read during the previous connection right away.
    The reply is read again, but it did not change, so the device is not announced again.
    """
    host_uuid, sensor_uuid = uuid4(), uuid4()
    generic_sensor_database[host_uuid] = scpi_sensor_config(host_uuid, sensor_uuid)
    async with FakeScpiInstrument() as instrument:
        transport = EthernetTransport(
            uuid=host_uuid, hostname="127.0.0.1", port=instrument.port, reconnect_interval=0, label="Test host"
        )
        await asyncio.wait_for(transport.stream_data()[:1] | pipe.list(), timeout=5)
        collector, presence = await collect_presence_events()
        await asyncio.wait_for(transport.stream_data()[:1] | pipe.list(), timeout=5)  # Connected again
        await asyncio.sleep(0)
        collector.cancel()

    assert instrument.commands.count("*IDN?") == 2  # The reply was read on each connection
    found = [event for event in presence if isinstance(event, DeviceFoundEvent)]
    assert [(event.device_uuid, event.driver) for event in found] == [
        (sensor_uuid, "ACME Instruments,Model 1,1234,1.0")
    ]


@pytest.mark.asyncio
async def test_a_device_without_idn_is_announced_with_its_driver():
    """
    A device, that does not support *IDN?, e.g. an HP 3478A, keeps the name of its sensor driver. The presence of a
    device is kept between connections, but a new one is created, if the config uses another driver.
    """
    transport = PrologixEthernetTransport(
        hostname="127.0.0.1", port=1234, pad=5, sad=0, reconnect_interval=0, uuid=uuid4(), label="Prologix"
    )
    device = sensor_factory.get("hp3478a2", connection=Mock(), uuid=uuid4())
    config = {"uuid": str(uuid4())}
    presence = transport._presence(config, device)
    assert presence.driver == "hp3478a2"
    assert not hasattr(device, "identification")
    assert transport._presence(config, device) is presence  # Reconnected
    scpi_device = sensor_factory.get("generic_scpi2", connection=Mock(), uuid=uuid4())
    assert transport._presence(config, scpi_device).driver == "generic_scpi2"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "transport_class, function, arguments",
    [
        (
            HislipTransport,
            "connect_hislip",
            call("192.0.2.1", port=4880, write_termination="", read_termination="\r\n"),
        ),
        (Vxi11Transport, "connect_vxi11", call("192.0.2.1", write_termination="", read_termination="\r\n")),
    ],
)
async def test_the_protocol_of_a_transport(monkeypatch, transport_class, function, arguments):
    """Each transport connects with its protocol. It only has a connection, while it is connected."""
    connect = MagicMock()
    monkeypatch.setattr(ethernet, function, connect)
    transport = transport_class(
        uuid=uuid4(),
        hostname="192.0.2.1",
        port=4880,
        reconnect_interval=1,
        label="Host",
        write_termination="",
        read_termination="\r\n",
    )
    async with transport:
        assert transport.scpi is connect.return_value.__aenter__.return_value
        connect.return_value.__aexit__.assert_not_awaited()
    assert connect.call_args == arguments
    connect.return_value.__aexit__.assert_awaited_once()
    with pytest.raises(ConnectionError):
        _ = transport.scpi
    await transport.__aexit__(None, None, None)  # Closed already


@pytest.mark.asyncio
async def test_an_instrument_with_another_termination():
    """The termination of the host config is used for the commands and the replies of a raw socket."""
    received = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        received.append(await reader.readuntil(b"\r"))
        writer.write(b"1.5\r\n")
        await reader.read()
        writer.close()

    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        transport = EthernetTransport(
            uuid=uuid4(),
            hostname="127.0.0.1",
            port=server.sockets[0].getsockname()[1],
            reconnect_interval=1,
            label="Host",
            write_termination="\r",
            read_termination="\r\n",
        )
        async with transport, asyncio.timeout(5):
            assert await transport.scpi.query_bytes("MEAS?") == b"1.5"
    assert received == [b"MEAS?\r"]


@pytest.mark.asyncio
@pytest.mark.parametrize("termination", [{}, {"write_termination": "\r", "read_termination": "\r\n"}])
@pytest.mark.parametrize(
    "transport_class, address",
    [(LinuxGpibTransport, {"board": 0}), (PrologixEthernetTransport, {"hostname": "127.0.0.1", "port": 1234})],
)
async def test_scpi_via_gpib(monkeypatch, transport_class, address, termination):
    """
    A SCPI command is written to the GPIB device with its termination, which is removed from the reply. By default, it
    is a line feed.
    """
    transport = transport_class(
        **address, pad=5, sad=0, reconnect_interval=1, uuid=uuid4(), label="GPIB", **termination
    )
    sent = termination.get("write_termination", "\n").encode()
    written = AsyncMock()
    monkeypatch.setattr(transport, "write", written)
    monkeypatch.setattr(
        transport, "read", AsyncMock(return_value=b"1.5" + termination.get("read_termination", "\n").encode())
    )
    await transport.scpi.write("CONF:VOLT")
    assert await transport.scpi.query_bytes(b"MEAS?") == b"1.5"
    assert await transport.scpi.read_bytes() == b"1.5"
    assert written.await_args_list == [call(b"CONF:VOLT" + sent), call(b"MEAS?" + sent)]


@pytest.mark.asyncio
async def test_queries_via_gpib_wait_for_each_other():
    """Two queries at the same time each get their own reply."""
    replies: asyncio.Queue[bytes] = asyncio.Queue()

    class Echo:
        """A GPIB device, that returns each command as its reply"""

        async def write(self, data: bytes) -> None:
            """Queue the reply"""
            await asyncio.sleep(0)
            replies.put_nowait(data)

        async def read(self) -> bytes:
            """Return the oldest reply"""
            await asyncio.sleep(0)
            assert replies.qsize() == 1
            return replies.get_nowait()

    connection = GpibConnection(Echo(), "\n", "\n")
    assert await asyncio.gather(connection.query_bytes("A?"), connection.query_bytes("B?")) == [b"A?", b"B?"]
