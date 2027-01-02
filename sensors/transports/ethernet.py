"""
The transports of instruments connected via Ethernet: with SCPI over a raw socket, HiSLIP or VXI-11. They add the stream
interface of the GenericTransport to the connections of the lxi-client library.
"""

from abc import abstractmethod
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Any, Self
from uuid import UUID

from lxi_client import Connection, connect_hislip, connect_socket, connect_vxi11

from sensors.transports.generic_ethernet_transport import GenericEthernetTransport


class LxiTransport(GenericEthernetTransport):
    """The base class of the transports, that use the lxi-client library."""

    @property
    def hostname(self) -> str:
        """
        Returns
        -------
        str
            The hostname or IP address of the instrument
        """
        return self.__hostname

    @property
    def scpi(self) -> Connection:
        """
        Returns
        -------
        Connection
            The connection used to send SCPI commands

        Raises
        ------
        ConnectionError
            If the transport is not connected
        """
        if self.__connection is None:
            raise ConnectionError("Not connected")
        return self.__connection

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        uuid: UUID,
        transport_name: str,
        hostname: str,
        reconnect_interval: float | None,
        label: str,
        write_termination: str,
        read_termination: str,
    ) -> None:
        super().__init__(
            uuid=uuid,
            database_topic="db_generic_sensors",
            transport_name=transport_name,
            reconnect_interval=reconnect_interval,
            label=label,
        )
        self.__hostname = hostname
        self._write_termination = write_termination
        self._read_termination = read_termination
        self.__context: AbstractAsyncContextManager[Connection] | None = None
        self.__connection: Connection | None = None

    def __str__(self) -> str:
        return f"{self.name} {self.uri}"

    @abstractmethod
    def _connect(self) -> AbstractAsyncContextManager[Connection]:
        """Return the context manager, that connects to the instrument and disconnects from it."""

    async def __aenter__(self) -> Self:
        context = self._connect()
        self.__connection = await context.__aenter__()
        self.__context = context
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        context, self.__context, self.__connection = self.__context, None, None
        if context is not None:
            await context.__aexit__(exc_type, exc, traceback)


class EthernetTransport(LxiTransport):
    """An instrument, that is connected with a raw socket: each line is a message."""

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "generic_ethernet2"

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.__port}"

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        uuid: UUID,
        hostname: str,
        port: int,
        reconnect_interval: float | None,
        label: str,
        *_args: Any,
        write_termination: str = "\n",
        read_termination: str = "\n",
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid, "Ethernet host", hostname, reconnect_interval, label, write_termination, read_termination
        )
        self.__port = port

    def _connect(self) -> AbstractAsyncContextManager[Connection]:
        return connect_socket(
            self.hostname,
            self.__port,
            write_termination=self._write_termination,
            read_termination=self._read_termination,
        )


class HislipTransport(LxiTransport):
    """An instrument, that is connected with HiSLIP. Its sub-address is hislip0."""

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "hislip"

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.__port}"

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        uuid: UUID,
        hostname: str,
        port: int,
        reconnect_interval: float | None,
        label: str,
        *_args: Any,
        write_termination: str = "\n",
        read_termination: str = "\n",
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid, "HiSLIP instrument", hostname, reconnect_interval, label, write_termination, read_termination
        )
        self.__port = port

    def _connect(self) -> AbstractAsyncContextManager[Connection]:
        return connect_hislip(
            self.hostname,
            port=self.__port,
            write_termination=self._write_termination,
            read_termination=self._read_termination,
        )


class Vxi11Transport(LxiTransport):
    """An instrument, that is connected with VXI-11. It tells its port itself. Its device name is inst0."""

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "vxi11"

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return self.hostname

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        uuid: UUID,
        hostname: str,
        reconnect_interval: float | None,
        label: str,
        *_args: Any,
        write_termination: str = "\n",
        read_termination: str = "\n",
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid, "VXI-11 instrument", hostname, reconnect_interval, label, write_termination, read_termination
        )

    def _connect(self) -> AbstractAsyncContextManager[Connection]:
        return connect_vxi11(
            self.hostname, write_termination=self._write_termination, read_termination=self._read_termination
        )
