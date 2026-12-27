"""Unit tests for the generic IP connection."""

import asyncio
import errno
import socket
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from connections.ip_connection import (
    DEFAULT_KEEPALIVE_COUNT,
    DEFAULT_KEEPALIVE_IDLE,
    DEFAULT_KEEPALIVE_INTERVAL,
    ConnectionLostError,
    GenericIpConnection,
    HostRefusedError,
    HostUnreachableError,
    NotConnectedError,
    enable_tcp_keepalive,
)


@pytest.mark.asyncio
async def test_read_logs_the_data_at_debug_level(caplog):
    """A read at debug log level logs the host, port and data without a logging error."""

    async def handle(_reader, writer):
        writer.write(b"1.234\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        with caplog.at_level("DEBUG", logger="connections.ip_connection"):
            async with GenericIpConnection("127.0.0.1", port) as connection:
                assert await connection.read(timeout=1) == b"1.234\n"
    finally:
        server.close()
        await server.wait_closed()

    assert f"Data read from host (127.0.0.1:{port}): b'1.234\\n'" in caplog.text


class FakeHost:
    """A host on a local TCP port that runs `handler` for each connection."""

    def __init__(self, handler) -> None:
        self.handler = handler
        self.server: asyncio.Server | None = None
        self.port = 0

    async def __aenter__(self) -> "FakeHost":
        self.server = await asyncio.start_server(self.handler, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_exc_info) -> None:
        assert self.server is not None
        self.server.close()
        await self.server.wait_closed()


async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Send back every line received."""
    while line := await reader.readline():
        writer.write(line)
        await writer.drain()
    writer.close()


def reply_once(data: bytes):
    """A handler that sends `data` and closes the connection."""

    async def handler(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(data)
        await writer.drain()
        writer.close()

    return handler


@pytest.mark.asyncio
async def test_properties():
    """The connection describes its host."""
    connection = GenericIpConnection("example.com", 1234, timeout=2.5)
    assert (connection.hostname, connection.port, connection.uri) == ("example.com", 1234, "example.com:1234")
    assert connection.timeout == connection.get_connection_timeout() == 2.5
    assert str(connection) == "GenericIpConnection(example.com:1234)"
    assert not connection.is_connected


@pytest.mark.asyncio
async def test_write_and_query():
    """Data is written and the reply is read up to the line terminator."""
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            assert connection.is_connected
            await connection.write(b"first\n")
            assert await connection.read(timeout=1) == b"first\n"
            assert await connection.query(b"second\n", timeout=1) == b"second\n"
            assert await connection.query(b"a;b;\n", separator=b";", timeout=1) == b"a;"
        assert not connection.is_connected


@pytest.mark.asyncio
async def test_connect_overrides_and_reconnects():
    """connect() can override the host, port and timeout. Connecting a connected connection does nothing."""
    async with FakeHost(echo) as host:
        connection = GenericIpConnection("unused.example", 1)
        await connection.connect("127.0.0.1", host.port, timeout=1)
        await connection.connect("other.example", 2)  # already connected, nothing changes
        assert (connection.hostname, connection.port, connection.timeout) == ("127.0.0.1", host.port, 1)
        await connection.disconnect()
        await connection.disconnect()  # disconnecting twice is fine


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "length,expected", [(3, b"123"), (-1, b"1234567890")], ids=["exactly n bytes", "until the end"]
)
async def test_read_a_number_of_bytes(length, expected):
    """A positive length reads exactly that many bytes, a negative length reads until the host closes."""
    async with FakeHost(reply_once(b"1234567890")) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            assert await connection.read(length=length, timeout=1) == expected


@pytest.mark.asyncio
async def test_incomplete_data_is_returned_with_a_warning(caplog):
    """If the host closes the connection in the middle of a message, the partial message is returned."""
    async with FakeHost(reply_once(b"partial")) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            with caplog.at_level("WARNING"):
                assert await connection.read(timeout=1) == b"partial"
    assert "Incomplete read request" in caplog.text


@pytest.mark.asyncio
async def test_a_closed_connection_is_reported_as_lost(caplog):
    """If the host closes the connection without sending anything, the connection is dropped."""
    async with FakeHost(reply_once(b"")) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            with pytest.raises(ConnectionLostError):
                await connection.read(timeout=1)
            assert not connection.is_connected
    assert "did not reply" in caplog.text


@pytest.mark.asyncio
async def test_errors_while_dropping_a_lost_connection_are_logged(monkeypatch, caplog):
    """An error while disconnecting a lost connection is logged. The connection is reported as lost anyway."""
    async with FakeHost(reply_once(b"")) as host:
        connection = GenericIpConnection("127.0.0.1", host.port)
        await connection.connect()
        monkeypatch.setattr(connection, "disconnect", AsyncMock(side_effect=RuntimeError("broken")))
        with pytest.raises(ConnectionLostError):
            await connection.read(timeout=1)
    assert "Exception during read error" in caplog.text


@pytest.mark.asyncio
async def test_read_timeout():
    """A read that does not finish within the timeout raises a TimeoutError."""
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            with pytest.raises(TimeoutError):
                await connection.read(timeout=0.01)


@pytest.mark.asyncio
async def test_a_message_longer_than_the_buffer_raises_an_error():
    """More than 64 KiB without a line terminator exceed the buffer of the stream reader."""
    async with FakeHost(reply_once(b"x" * 2**17)) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            with pytest.raises(asyncio.LimitOverrunError):
                await connection.read(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "call",
    [
        lambda connection: connection.read(),
        lambda connection: connection.write(b"data"),
        lambda connection: connection.query(b"data"),
    ],
    ids=["read", "write", "query"],
)
async def test_requests_need_a_connection(call):
    """Reading or writing without a connection raises a NotConnectedError."""
    with pytest.raises(NotConnectedError):
        await call(GenericIpConnection("127.0.0.1", 1))


@pytest.mark.asyncio
async def test_connection_refused():
    """A host that refuses the connection raises a HostRefusedError."""
    async with FakeHost(echo) as host:
        port = host.port
    # The host is gone, so the port is closed
    with pytest.raises(HostRefusedError):
        await GenericIpConnection("127.0.0.1", port).connect()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,expected",
    [
        (OSError(errno.EHOSTUNREACH, "No route to host"), HostUnreachableError),
        (OSError(errno.ENETUNREACH, "Network is unreachable"), HostUnreachableError),
        # OSError(EACCES) creates a PermissionError
        (OSError(errno.EACCES, "Permission denied"), PermissionError),
    ],
)
async def test_connection_errors(monkeypatch, error, expected):
    """Unreachable hosts raise a HostUnreachableError. Other errors are passed on."""
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(side_effect=error))
    with pytest.raises(expected) as exc_info:
        await GenericIpConnection("192.0.2.1", 1234).connect()
    assert exc_info.type is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [ConnectionResetError(), OSError(errno.ENOTCONN, "not connected")], ids=["reset", "not connected"]
)
async def test_errors_while_disconnecting_are_ignored(error):
    """A connection that is already broken is dropped without an error."""
    async with FakeHost(echo) as host:
        connection = GenericIpConnection("127.0.0.1", host.port)
        await connection.connect()
        writer = getattr(connection, "_GenericIpConnection__writer")
        writer.write_eof = Mock(side_effect=error)
        await connection.disconnect()
        writer.close()
    assert not connection.is_connected


@pytest.mark.asyncio
async def test_other_errors_while_disconnecting_are_raised():
    """Unexpected errors while disconnecting are passed on, but the connection is dropped anyway."""
    async with FakeHost(echo) as host:
        connection = GenericIpConnection("127.0.0.1", host.port)
        await connection.connect()
        writer = getattr(connection, "_GenericIpConnection__writer")
        writer.write_eof = Mock(side_effect=OSError(errno.EACCES, "Permission denied"))
        with pytest.raises(OSError):
            await connection.disconnect()
        writer.close()
    assert not connection.is_connected


# ----------------------------------------------------------------------------------------------------------------------
# Detection of a host, that vanished without closing the connection
# ----------------------------------------------------------------------------------------------------------------------
@pytest.fixture(name="unsupported")
def unsupported_fixture(monkeypatch):
    """An operating system, that cannot set the timings of TCP keepalive."""
    for name in (
        "TCP_KEEPIDLE",
        "TCP_KEEPALIVE",
        "TCP_KEEPINTVL",
        "TCP_KEEPCNT",
        "TCP_USER_TIMEOUT",
        "SIO_KEEPALIVE_VALS",
    ):
        monkeypatch.delattr(socket, name, raising=False)


class FakeSocket:  # pylint: disable=too-few-public-methods
    """Records the options, that are set."""

    def __init__(self, failing: tuple[int, ...] = ()) -> None:
        self.options: dict[tuple[int, int], int] = {}
        self.failing = failing

    def setsockopt(self, level: int, option: int, value: int) -> None:
        """Set an option, or fail, if it is not supported"""
        if option in self.failing:
            raise OSError(errno.ENOPROTOOPT, "Protocol not available")
        self.options[level, option] = value


def keepalive_options(connection: GenericIpConnection) -> tuple[int, int, int, int, int]:
    """The keepalive options of the socket of a connection"""
    sock = getattr(connection, "_GenericIpConnection__writer").get_extra_info("socket")
    return (
        sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE),
        sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE),
        sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL),
        sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT),
        sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT),
    )


@pytest.mark.asyncio
@pytest.mark.skipif(not hasattr(socket, "TCP_KEEPIDLE"), reason="Linux only")
async def test_keepalive_is_enabled_on_the_socket(caplog):
    """The options are set on the socket of the connection. Without other settings, the defaults are used."""
    idle, interval, count = int(DEFAULT_KEEPALIVE_IDLE), int(DEFAULT_KEEPALIVE_INTERVAL), DEFAULT_KEEPALIVE_COUNT
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            assert keepalive_options(connection) == (1, idle, interval, count, (idle + interval * count) * 1000)
        settings: dict[str, Any] = {"keepalive_idle": 30, "keepalive_interval": 2.4, "keepalive_count": 7}
        async with GenericIpConnection("127.0.0.1", host.port, **settings) as connection:
            assert keepalive_options(connection) == (1, 30, 2, 7, 44000)
    assert "TCP keepalive cannot be fully configured" not in caplog.text


@pytest.mark.asyncio
async def test_a_missing_keepalive_is_logged(unsupported, caplog):
    """The connection works without keepalive, but a vanished host is only detected by a request with a timeout."""
    del unsupported
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            assert await connection.query(b"ping\n", timeout=1) == b"ping\n"
    assert f"TCP keepalive cannot be fully configured for host 127.0.0.1:{host.port}" in caplog.text


@pytest.mark.asyncio
async def test_a_connection_without_a_socket_is_logged(monkeypatch, caplog):
    """A transport, that does not expose its socket, cannot be configured."""
    get_extra_info = asyncio.StreamWriter.get_extra_info

    def without_socket(writer, name, default=None):
        return None if name == "socket" else get_extra_info(writer, name, default)

    monkeypatch.setattr(asyncio.StreamWriter, "get_extra_info", without_socket)
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port):
            pass
    assert "TCP keepalive cannot be fully configured" in caplog.text


@pytest.mark.asyncio
async def test_a_connection_timed_out_by_the_operating_system_is_lost(caplog):
    """
    TCP keepalive fails the socket with ETIMEDOUT. asyncio passes the error to the reader. It is not a timeout of the
    read, the connection is lost, as if the host had closed it.
    """
    async with FakeHost(echo) as host:
        async with GenericIpConnection("127.0.0.1", host.port) as connection:
            reader = getattr(connection, "_GenericIpConnection__reader")
            reader.set_exception(TimeoutError(errno.ETIMEDOUT, "Connection timed out"))
            with pytest.raises(ConnectionLostError):
                await connection.read(timeout=1)
            assert not connection.is_connected
    assert "did not reply" in caplog.text


def test_keepalive_on_linux(monkeypatch, unsupported):
    """The operating system takes whole seconds. They are at least one second."""
    del unsupported
    monkeypatch.setattr(socket, "TCP_KEEPIDLE", 4, raising=False)
    monkeypatch.setattr(socket, "TCP_KEEPINTVL", 5, raising=False)
    monkeypatch.setattr(socket, "TCP_KEEPCNT", 6, raising=False)
    monkeypatch.setattr(socket, "TCP_USER_TIMEOUT", 18, raising=False)
    sock = FakeSocket()
    assert enable_tcp_keepalive(sock, 0.2, 1.6, 0)
    assert sock.options == {
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE): 1,
        (socket.IPPROTO_TCP, 4): 1,
        (socket.IPPROTO_TCP, 5): 2,
        (socket.IPPROTO_TCP, 6): 1,
        # The data may stay unacknowledged as long as keepalive waits, in milliseconds of the rounded values
        (socket.IPPROTO_TCP, 18): 3000,
    }


def test_keepalive_on_macos(monkeypatch, unsupported):
    """
    macOS calls the idle time TCP_KEEPALIVE. It has no TCP_USER_TIMEOUT, so data, that is not acknowledged, would be
    retransmitted for minutes. Keepalive does not count as configured.
    """
    del unsupported
    monkeypatch.setattr(socket, "TCP_KEEPALIVE", 0x10, raising=False)
    monkeypatch.setattr(socket, "TCP_KEEPINTVL", 0x101, raising=False)
    monkeypatch.setattr(socket, "TCP_KEEPCNT", 0x102, raising=False)
    sock = FakeSocket()
    assert not enable_tcp_keepalive(sock, 10, 5, 3)
    assert sock.options == {
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE): 1,
        (socket.IPPROTO_TCP, 0x10): 10,
        (socket.IPPROTO_TCP, 0x101): 5,
        (socket.IPPROTO_TCP, 0x102): 3,
    }


def test_keepalive_cannot_be_enabled():
    """Nothing else is tried, if the socket does not support keepalive at all."""
    sock = FakeSocket(failing=(socket.SO_KEEPALIVE,))
    assert not enable_tcp_keepalive(sock, 10, 5, 3)
    assert not sock.options


def test_a_keepalive_option_is_rejected(monkeypatch):
    """The keepalive is enabled, but the operating system does not detect a dead peer in time."""
    monkeypatch.setattr(socket, "TCP_KEEPCNT", 0x102, raising=False)
    monkeypatch.delattr(socket, "SIO_KEEPALIVE_VALS", raising=False)
    sock = FakeSocket(failing=(0x102,))
    assert not enable_tcp_keepalive(sock, 10, 5, 3)
    assert sock.options[socket.SOL_SOCKET, socket.SO_KEEPALIVE] == 1


@pytest.mark.parametrize("error", [None, OSError(errno.EINVAL, "Invalid argument")])
def test_keepalive_on_old_windows(monkeypatch, unsupported, error):
    """
    Windows before Windows 10 version 1709 sets the idle time and the interval in milliseconds with an ioctl. The number
    of probes cannot be set, so it does not count as configured. The socket of the connection is not closed.
    """
    del unsupported
    calls = []
    detached = []
    real_detach = socket.socket.detach

    def ioctl(_sock, control, values):
        calls.append((control, values))
        if error is not None:
            raise error

    def detach(sock):
        detached.append(True)
        return real_detach(sock)

    monkeypatch.setattr(socket, "SIO_KEEPALIVE_VALS", 0x98000004, raising=False)
    monkeypatch.setattr(socket.socket, "ioctl", ioctl, raising=False)
    monkeypatch.setattr(socket.socket, "detach", detach)
    with socket.socket() as sock:
        assert not enable_tcp_keepalive(sock, 10, 5.5, 3)
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
    assert calls == [(0x98000004, (1, 10000, 5500))]
    assert detached == [True]
