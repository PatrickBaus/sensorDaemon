"""
The transport of a generic device, e.g. a SCPI device, connected via a Prologix GPIB Ethernet controller. It adds the
stream interface of the GenericTransport to the controller of the Prologix library.
"""

from typing import Any
from uuid import UUID

from lxi_client import Connection
from prologix_gpib_async import AsyncPrologixGpibEthernetController

from helper_functions import retry
from sensors.transports.generic_ethernet_transport import GenericEthernetTransport
from sensors.transports.gpib_connection import GpibConnection


class PrologixEthernetTransport(GenericEthernetTransport, AsyncPrologixGpibEthernetController):
    """
    The transport wrapper for the Prologix GPIB Ethernet controller
    """

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the transport factory
        """
        return "prologix_gpib2"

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
        hostname: str,
        port: int,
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
            transport_name="Prologix GPIB controller",
            reconnect_interval=reconnect_interval,
            label=label,
            hostname=hostname,
            port=port,
            pad=pad,
            sad=sad,
        )
        self.__scpi = GpibConnection(self, write_termination, read_termination)

    def _stream_data(self, transport):
        return super()._stream_data(transport) | retry.pipe((ValueError,), self.reconnect_interval)
