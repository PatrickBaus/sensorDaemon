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
        # We need to catch OSError, which is the parent of ConnectionError, because a connection to localhost
        # might resolve to 2 IPs and then return multiple exceptions at once if all IPs fail, which is an
        # OSError.
        # We also need to catch the TimeoutError here, because most protocols like SCPI have no means of synchronizing
        # messages. This means that we will lose sync after a timeout. We therefore need to reconnect in these cases.

        return data_stream
