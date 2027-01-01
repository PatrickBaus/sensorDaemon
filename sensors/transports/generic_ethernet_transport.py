"""
This is a generic transport driver implementing error handling for an ethernet streamer.
"""

# pylint: disable=duplicate-code
import asyncio
import logging

from aiostream import pipe, stream

from helper_functions import retry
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

    def stream_data(self):
        """
        Connect to the host and stream the data of its devices. The connection is restarted after
        a connection error or a timeout.

        Returns
        -------
        Stream of DataEvent
            The data of the devices
        """
        data_stream = (
            stream.just(self)
            | pipe.action(
                lambda _: logging.getLogger(__name__).info(
                    "Connecting to %s at %s (%s).", self.name, self.uri, self.label
                )
            )
            | pipe.switchmap(self._stream_data)
            | retry.pipe((OSError, asyncio.TimeoutError), self.reconnect_interval)
        )
        # OSError, the parent of ConnectionError, is caught, because a hostname may resolve to several addresses, e.g.
        # localhost to 127.0.0.1 and ::1. If all of them fail, asyncio raises a plain OSError for all errors at once.
        # A TimeoutError restarts the transport as well: most protocols, like SCPI, cannot tell, which request a reply
        # belongs to, so a late reply would be taken for the reply to the next request.

        return data_stream
