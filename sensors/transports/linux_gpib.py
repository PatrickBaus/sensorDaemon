"""
The transport of a generic device, e.g. a SCPI device, connected via a GPIB controller supported by Linux-GPIB. It adds
the stream interface of the GenericTransport to the device of the async-gpib library.
"""

from typing import Any
from uuid import UUID

from aiostream import Stream
from async_gpib import AsyncGpib, GpibError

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
        board: int | str,
        pad: int,
        sad: int,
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
            name=board,
            pad=pad,
            sad=sad,
        )

    def stream_data(self) -> Stream:
        """
        Connect to the GPIB device and stream its data. The connection is restarted after a GPIB error or a timeout.

        Returns
        -------
        Stream of DataEvent
            The data of the device
        """
        return self._stream_with_reconnect(GpibError)
