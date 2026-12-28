"""
A TCP connection, that wraps the stream reader and the stream writer of asyncio.
"""

import asyncio
import errno
import logging
import socket
from asyncio import StreamReader, StreamWriter
from types import TracebackType
from typing import Any, Self

DEFAULT_KEEPALIVE_IDLE = 10.0  # in seconds, the time without data, before the first keepalive probe is sent
DEFAULT_KEEPALIVE_INTERVAL = 5.0  # in seconds, the time between two unanswered keepalive probes
DEFAULT_KEEPALIVE_COUNT = 3  # The number of unanswered keepalive probes, after which the connection is dead


class ConnectionLostError(ConnectionError):
    """
    Raised if the connection is terminated during a read or write.
    """


class NotConnectedError(ConnectionError):
    """
    Raised when the connection is not connected and there is a read or write attempt.
    """


class HostUnreachableError(ConnectionError):
    """
    Raised when there is no route to the host
    """


class HostRefusedError(ConnectionError):
    """
    Raised when the host refuses the connection
    """


def enable_tcp_keepalive(sock: Any, idle: float, interval: float, count: int) -> bool:
    """
    Enable TCP keepalive on a socket, so that the operating system detects a host that vanished without closing the
    connection, e.g. after a power loss or if the cable was pulled. Without it, an idle connection looks healthy
    forever. The connection is declared dead after `idle` + `count` * `interval` seconds without an answer and the
    socket fails with ETIMEDOUT.

    Keepalive only probes an idle connection. If data was sent, but is not acknowledged, because the host vanished in
    the meantime, the operating system retransmits it instead, for about 15 minutes on Linux. TCP_USER_TIMEOUT limits
    the time data may remain unacknowledged to the same `idle` + `count` * `interval` seconds. On Linux, it also
    decides when keepalive gives up, once it is set, so both give up at the same time. It also applies to a host that
    accepts no more data, because it stopped reading.

    Parameters
    ----------
    sock: socket.socket or asyncio.trsock.TransportSocket
        The socket of the connection
    idle: float
        The time in seconds without data, before the first probe is sent
    interval: float
        The time in seconds between two unanswered probes
    count: int
        The number of unanswered probes, after which the connection is dead

    Returns
    -------
    bool
        True, if keepalive was enabled and the idle time, the interval, the count and the user timeout were all set.
        If False, the operating system does not detect a dead peer in time on its own, whether the connection is idle
        or not.
    """
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        return False
    # macOS calls the idle time TCP_KEEPALIVE. The values are whole seconds, the user timeout is in milliseconds.
    idle_seconds, interval_seconds, count = max(1, round(idle)), max(1, round(interval)), max(1, count)
    options = (
        (getattr(socket, "TCP_KEEPIDLE", getattr(socket, "TCP_KEEPALIVE", None)), idle_seconds),
        (getattr(socket, "TCP_KEEPINTVL", None), interval_seconds),
        (getattr(socket, "TCP_KEEPCNT", None), count),
        # Only available on Linux. Without it, unacknowledged data is only detected by the probe of the application.
        (getattr(socket, "TCP_USER_TIMEOUT", None), (idle_seconds + interval_seconds * count) * 1000),
    )
    configured = True
    for option, value in options:
        try:
            if option is None:
                raise OSError("Not supported by the operating system")
            sock.setsockopt(socket.IPPROTO_TCP, option, value)
        except OSError:
            configured = False
    if not configured and hasattr(socket, "SIO_KEEPALIVE_VALS"):
        # Windows before Windows 10 version 1709 only sets the idle time and the interval, in milliseconds, with an
        # ioctl. The number of probes is fixed by the operating system, so it does not count as configured. The
        # TransportSocket of asyncio does not offer ioctl(), so it is called on a socket object, that shares the handle.
        raw_socket = socket.socket(fileno=sock.fileno())
        try:
            raw_socket.ioctl(  # type: ignore[attr-defined]  # Only available on Windows
                socket.SIO_KEEPALIVE_VALS, (1, round(idle * 1000), round(interval * 1000))
            )
        except OSError:
            pass
        finally:
            raw_socket.detach()  # Do not close the socket of the connection
    return configured


class GenericIpConnection:  # pylint: disable=too-many-instance-attributes
    """
    A TCP connection, that wraps the stream reader and the stream writer of asyncio. As a context manager, it connects
    and disconnects.
    """

    @property
    def hostname(self) -> str:
        """
        Returns
        -------
        str
            The hostname of the sensor host.
        """
        return self.__hostname

    @property
    def port(self) -> int:
        """
        Returns
        -------
        int
            The port of the connection.
        """
        return self.__port

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.port}"

    @property
    def timeout(self) -> float | None:
        """
        Returns
        -------
        float or None
            The timeout of `connect()` in seconds. None, if it waits indefinitely.
        """
        return self.__timeout

    def get_connection_timeout(self) -> float | None:
        """
        An alias of the timeout property

        Returns
        -------
        float or None
            The timeout of `connect()` in seconds
        """
        return self.timeout

    @property
    def is_connected(self) -> bool:
        """
        Returns
        -------
        bool
            True if the connection is up.
        """
        return self.__writer is not None and not self.__writer.is_closing()

    def __init__(  # pylint: disable=too-many-arguments  # The keepalive settings are keyword-only
        self,
        hostname: str,
        port: int,
        timeout: float | None = None,
        *,
        keepalive_idle: float = DEFAULT_KEEPALIVE_IDLE,
        keepalive_interval: float = DEFAULT_KEEPALIVE_INTERVAL,
        keepalive_count: int = DEFAULT_KEEPALIVE_COUNT,
    ) -> None:
        """
        Parameters
        ----------
        hostname: str
            The hostname or the IP address of the host
        port: int
            The port of the host
        timeout: float or None
            The timeout of `connect()` in seconds. The timeout of a read is given to `read()`.
        keepalive_idle: float
            The time in seconds without data, before the operating system probes the host with TCP keepalive. A host
            that vanished without closing the connection, e.g. after a power loss, is detected after `keepalive_idle`
            + `keepalive_interval` * `keepalive_count` seconds. The connection is then lost, like a connection closed
            by the host. The same limit applies to data, that was sent, but not acknowledged by the host, so a query
            without timeout fails as well.
        keepalive_interval: float
            The time in seconds between two unanswered keepalive probes
        keepalive_count: int
            The number of unanswered keepalive probes, after which the host is considered dead
        """
        self.__hostname, self.__port = hostname, port
        self.__timeout = timeout
        self.__keepalive = keepalive_idle, keepalive_interval, keepalive_count
        self.__writer: StreamWriter | None
        self.__reader: StreamReader | None
        self.__writer, self.__reader = None, None
        self.__logger = logging.getLogger(__name__)
        self.__read_lock = asyncio.Lock()

    def __str__(self) -> str:
        return f"GenericIpConnection({self.hostname}:{self.port})"

    async def __aenter__(self) -> Self:
        await self.connect()

        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.disconnect()

    async def connect(self, hostname: str | None = None, port: int | None = None, timeout: float | None = None) -> None:
        """
        Connect to the host. It is better to use the context manager, which ensures that the ip connection is properly
        disconnected.

        Parameters
        ----------
        hostname: str, optional
            The hostname of the host. If not passed, the one given to the constructor is used.
        port: int, optional
            The port of the host. If not passed, the one given to the constructor is used.
        timeout: float, optional
            The timeout in seconds. If not passed, the one given to the constructor is used.
        """
        if self.is_connected:
            return

        self.__hostname = hostname if hostname is not None else self.__hostname
        self.__port = port if port is not None else self.__port
        self.__timeout = timeout if timeout is not None else self.__timeout

        try:
            # wait_for() blocks until the request is done if timeout is None
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.__hostname, self.__port), timeout=self.__timeout
            )
        except OSError as exc:
            if exc.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH):
                raise HostUnreachableError(f"Host unreachable ({self.hostname}:{self.port})") from None
            if exc.errno == errno.ECONNREFUSED:
                raise HostRefusedError(f"Host refused the connection ({self.hostname}:{self.port})") from None
            raise

        # Detect a host, that vanished without closing the connection. A generic device has no command, that could be
        # sent to it without side effects, so there is no fallback, if the operating system cannot do it. The drivers
        # still notice a dead host, when their next query times out.
        self.__reader, self.__writer = reader, writer
        sock = writer.get_extra_info("socket")
        if sock is None or not enable_tcp_keepalive(sock, *self.__keepalive):
            self.__logger.warning(
                "TCP keepalive cannot be fully configured for host %s. A host, that vanishes, is only detected by a "
                "request with a timeout.",
                self.uri,
            )

    async def disconnect(self):
        """
        Send the data, that is not written yet, then close the connection.
        """
        if not self.is_connected:
            return
        assert self.__writer is not None
        try:
            self.__writer.write_eof()
            await self.__writer.drain()
            self.__writer.close()
            await self.__writer.wait_closed()
        except ConnectionError:
            pass  # The connection is dropped anyway
        except OSError as exc:
            if exc.errno == errno.ENOTCONN:
                pass  # Socket is no longer connected, so we can't send the EOF.
            else:
                raise
        finally:
            self.__writer, self.__reader = None, None

    async def __read(
        self, length: int | None = None, separator: bytes | None = None, timeout: float | None = None
    ) -> bytes:
        if not self.is_connected:
            raise NotConnectedError("Not connected")
        assert self.__reader is not None

        if length is None:
            coro = self.__reader.readuntil(separator if separator is not None else b"\n")
        else:
            if length > 0:
                coro = self.__reader.readexactly(length)
            else:
                coro = self.__reader.read(length)

        try:
            # wait_for() blocks until the request is done if timeout is None
            data = await asyncio.wait_for(coro, timeout=timeout)
            self.__logger.debug("Data read from host (%s:%d): %s", self.__hostname, self.__port, data)

            return data
        except asyncio.IncompleteReadError as exc:
            if len(exc.partial) > 0:
                self.__logger.warning(
                    "Incomplete read request from host (%s:%d). Check your data.", self.__hostname, self.__port
                )
                return exc.partial
        except asyncio.LimitOverrunError:  # pylint: disable=try-except-raise
            # TODO: catch asyncio.LimitOverrunError?
            raise
        except OSError as exc:
            if isinstance(exc, TimeoutError) and exc.errno is None:
                # The timeout of this read. An ETIMEDOUT of the socket, raised if the TCP keepalive of the operating
                # system declared the host dead, is a lost connection.
                self.__logger.debug("Timeout (>%g s) while reading data from %s", timeout, self)
                raise
        # The host has closed the connection or it is gone
        self.__logger.error("Connection error. The host (%s:%d) did not reply.", self.__hostname, self.__port)
        try:
            await self.disconnect()
        except Exception:  # pylint: disable=broad-except
            # Whatever it is, the lost connection is reported below
            self.__logger.exception("Exception during read error.")
        raise ConnectionLostError(
            f"IP connection error. The host '{self.__hostname}:{self.__port}' did not reply"
        ) from None

    async def read(
        self, length: int | None = None, character: bytes | None = None, timeout: float | None = None
    ) -> bytes:
        """
        Read from the connection.

        Parameters
        ----------
        length: int, optional
            If given, read exactly `length` bytes, or until the host closes the connection, if `length` is negative.
        character: bytes, optional
            Without `length`, read until this separator, by default a line feed. The separator is returned as well.
        timeout: float, optional
            The timeout in seconds. If not passed, the read waits indefinitely.

        Returns
        -------
        bytes
            The data read. It is incomplete, if the host closed the connection after sending a part of it.

        Raises
        ------
        NotConnectedError
            If the connection is not connected.
        ConnectionLostError
            If the host closed the connection without sending data or the connection is lost.
        TimeoutError
            If there is no reply within the timeout.
        """
        async with self.__read_lock:
            return await self.__read(length=length, separator=character, timeout=timeout)

    async def write(self, cmd: bytes, timeout: float | None = None) -> None:
        """
        Write to the connection.

        Parameters
        ----------
        cmd: bytes
            The data to be written
        timeout: float or None
            The time in seconds to wait, until the data is sent. Use None to wait indefinitely.

        Raises
        ------
        NotConnectedError
            If the connection is not connected.
        """
        if not self.is_connected:
            raise NotConnectedError("Not connected")
        assert self.__writer is not None

        self.__writer.write(cmd)
        # wait_for() blocks until the request is done if timeout is None
        await asyncio.wait_for(self.__writer.drain(), timeout=timeout)

    async def query(
        self, cmd: bytes, length: int | None = None, separator: bytes | None = None, timeout: float | None = None
    ) -> bytes:
        """
        Write to the connection and read back the result. No other read gets in between.

        Parameters
        ----------
        cmd: bytes
            The command to write
        length: int, optional
            See `read()`
        separator: bytes, optional
            See the `character` of `read()`
        timeout: float, optional
            The timeout in seconds, both of the write and of the read. If not passed, they wait indefinitely.

        Returns
        -------
        bytes
            The data read, see `read()`
        """
        if not self.is_connected:
            raise NotConnectedError("Not connected")

        async with self.__read_lock:
            await self.write(cmd, timeout)
            result = await self.__read(length, separator, timeout)
            return result
