"""
This is a generic transport driver for hosts, that are connected via Ethernet.
"""

from aiostream import Stream

from sensors.transports.generic_transport import GenericTransport


class GenericEthernetTransport(GenericTransport):
    """
    The transport base class for a generic ethernet connection.
    """

    # Set by the connection class of the transport
    hostname: str
    port: int

    @property
    def uri(self) -> str:
        """
        Returns
        -------
        str
            A string representation of the connection.
        """
        return f"{self.hostname}:{self.port}"

    def stream_data(self) -> Stream:
        """
        Connect to the host and stream the data of its devices. The connection is restarted after a connection error or
        a timeout.

        Returns
        -------
        Stream of DataEvent
            The data of the devices
        """
        # OSError, the parent of ConnectionError, is caught, because a hostname may resolve to several addresses, e.g.
        # localhost to 127.0.0.1 and ::1. If all of them fail, asyncio raises a plain OSError for all errors at once.
        return self._stream_with_reconnect(OSError)
