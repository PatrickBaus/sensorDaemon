"""
The transport of a generic device, e.g. a SCPI device, connected via a GPIB controller supported by Linux-GPIB. It adds
the stream interface of the GenericTransport to the device of the async-gpib library.
"""

# pylint: disable=duplicate-code
import asyncio
import logging
from typing import Any
from uuid import UUID

from aiostream import pipe, stream
from async_gpib import AsyncGpib, GpibError
from lxi_client import Connection

from helper_functions import retry
from sensors.transports.generic_transport import GenericTransport
from sensors.transports.gpib_connection import GpibConnection


class LinuxGpibTransport(GenericTransport, AsyncGpib):
    """
    The transport wrapper for a Linux-GPIB controller
    """

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "linux-gpib"

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return str(self.id)

    @property
    def scpi(self) -> Connection:
        """
        Returns
        -------
        Connection
            The connection used to send SCPI commands
        """
        return self.__scpi

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        board: int | str,
        pad: int,
        sad: int,
        reconnect_interval: float | None,
        uuid: UUID,
        label: str,
        *_args: Any,
        write_termination: str = "\n",
        read_termination: str = "\n",
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid=uuid,
            database_topic="db_generic_sensors",
            transport_name="Linux-GPIB controller",
            reconnect_interval=reconnect_interval,
            label=label,
            name=board,
            pad=pad,
            sad=sad,
        )
        self.__scpi = GpibConnection(self, write_termination, read_termination)

    def stream_data(self):
        """
        Connect to the GPIB device and stream its data. The connection is restarted after a GPIB error or a timeout.

        Returns
        -------
        Stream of DataEvent
            The data of the device
        """
        data_stream = (
            stream.just(self)
            | pipe.action(
                lambda _: logging.getLogger(__name__).info(
                    "Connecting to %s at %s (%s).", self.name, self.uri, self.label
                )
            )
            | pipe.switchmap(self._stream_data)
            | retry.pipe((GpibError, asyncio.TimeoutError), self.reconnect_interval)
        )
        # A TimeoutError restarts the transport as well: most protocols, like SCPI, cannot tell, which request a reply
        # belongs to, so a late reply would be taken for the reply to the next request.

        return data_stream
