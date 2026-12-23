"""
This is a wrapper for a GPIB controller supported by Linux-GPIB, used by generic devices like the SCPI driver. It wraps
the async-gpib library and adds the stream interface via GenericTransport.
"""

# pylint: disable=duplicate-code
import asyncio
import logging
from typing import Any
from uuid import UUID

from aiostream import pipe, stream
from async_gpib import AsyncGpib, GpibError

from helper_functions import retry
from sensors.transports.generic_transport import GenericTransport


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

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
        self,
        hostname: int | str,
        pad: int,
        sad: int | None,
        reconnect_interval: float | None,
        uuid: UUID,
        label: str,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        super().__init__(
            uuid=uuid,
            database_topic="db_generic_sensors",
            transport_name="Linux-GPIB controller",
            reconnect_interval=reconnect_interval,
            label=label,
            name=hostname,
            pad=pad,
            sad=0 if sad is None else sad,  # 0 disables the secondary address
        )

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
        # We need to catch the TimeoutError here, because most protocols like SCPI have no means of synchronizing
        # messages. This means that we will lose sync after a timeout. In these cases, we reconnect the transport.
        # A GpibError also restarts the transport.

        return data_stream
