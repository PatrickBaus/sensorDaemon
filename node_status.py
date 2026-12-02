"""
The status of this Kraken node. It is published to the MQTT broker as a retained message, so that clients, like the web
interface, learn which nodes exist, what they are called and whether they are online.

The status is published to the topic ``kraken/<node_id>/status`` as a JSON object::

    {
        "node_id": "a4777632-3de5-4682-a0a7-3f86d879c74d",
        "name": "Lab 1",
        "hostname": "lab1-pi",
        "address": "192.168.1.23",
        "version": "5.1.0",
        "started": 1700000000.0,
        "online": true,
        "timestamp": 1700000010.0
    }

``started`` and ``timestamp`` are Unix timestamps. ``timestamp`` is the time of the update and ``null`` if the node went
offline without saying goodbye. The status is updated periodically while the node is online. When the node shuts down
it publishes ``"online": false``. If it loses its connection to the broker, the broker publishes the same message as the
last will of the node. Additional details, like the load of the node, are added to the status by status providers.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from contextlib import suppress
from typing import Any, Awaitable, Callable, Iterable
from uuid import UUID

import aiomqtt
import simplejson as json
from pydantic import BaseModel

STATUS_TOPIC = "kraken/{node_id}/status"
# The QoS level of the status messages. The broker must deliver the status at least once.
STATUS_QOS = 1
# The time in seconds to wait for the broker to acknowledge the offline status during a shutdown
OFFLINE_TIMEOUT = 2.0

# A status provider is called before each status update. It returns a dict of details that are added to the status.
StatusProvider = Callable[[], Awaitable[dict[str, Any]]]


class NodeInfo(BaseModel):
    """
    The static information about this node.

    Parameters
    ----------
    node_id: UUID
        The unique id of the node
    name: str
        A human-readable name of the node
    hostname: str
        The hostname of the machine the node is running on
    address: str or None
        The IP address of the node. If None, the local address used to connect to the MQTT broker is published.
    version: str
        The version of Kraken
    """

    node_id: UUID
    name: str
    hostname: str
    address: str | None
    version: str


async def local_address(hostname: str, port: int) -> str | None:
    """
    Return the local IP address used to reach a host. This is the address of the network interface that connects to the
    MQTT broker. No packet is sent, because connecting a UDP socket only selects the route.

    Parameters
    ----------
    hostname: str
        The hostname or IP address of the remote host
    port: int
        The port of the remote host

    Returns
    -------
    str or None
        The local IP address or None if the host cannot be resolved or reached.
    """
    try:
        addresses = await asyncio.get_running_loop().getaddrinfo(hostname, port, type=socket.SOCK_DGRAM)
        family, _, _, _, remote_address = addresses[0]
        with socket.socket(family, socket.SOCK_DGRAM) as sock:
            sock.connect(remote_address)
            return str(sock.getsockname()[0])
    except OSError:
        return None


class NodeStatus:
    """
    Creates the status messages of this node and publishes them to the MQTT broker.

    Parameters
    ----------
    info: NodeInfo
        The static information about this node
    interval: float, default=10
        The time in seconds between two status updates
    providers: Iterable of StatusProvider
        Coroutine functions that return additional details, which are added to each status update
    """

    def __init__(self, info: NodeInfo, interval: float = 10, providers: Iterable[StatusProvider] = ()) -> None:
        self.__info = info
        self.__interval = interval
        self.__providers = tuple(providers)
        self.__started = time.time()
        self.__logger = logging.getLogger(__name__)

    @property
    def info(self) -> NodeInfo:
        """
        Returns
        -------
        NodeInfo
            The static information about this node
        """
        return self.__info

    @property
    def topic(self) -> str:
        """
        Returns
        -------
        str
            The MQTT topic of the status
        """
        return STATUS_TOPIC.format(node_id=self.__info.node_id)

    def _status(self, address: str | None, online: bool, timestamp: float | None) -> dict[str, Any]:
        """
        The common part of all status messages.

        Parameters
        ----------
        address: str or None
            The local address used to reach the broker. It is replaced by the address configured for this node, if any.
        online: bool
            True if the node is online
        timestamp: float or None
            The time of the update as a Unix timestamp

        Returns
        -------
        dict
            The status
        """
        return {
            "node_id": str(self.__info.node_id),
            "name": self.__info.name,
            "hostname": self.__info.hostname,
            "address": self.__info.address or address,
            "version": self.__info.version,
            "started": self.__started,
            "online": online,
            "timestamp": timestamp,
        }

    def offline_payload(self, address: str | None, timestamp: float | None = None) -> str:
        """
        The status of the node after it went offline. Without a timestamp, it is used as the last will of the node.

        Parameters
        ----------
        address: str or None
            The local address used to reach the broker
        timestamp: float or None
            The time the node went offline. None, if unknown.

        Returns
        -------
        str
            The JSON encoded status
        """
        return json.dumps(self._status(address, online=False, timestamp=timestamp))

    def last_will(self, address: str | None) -> aiomqtt.Will:
        """
        The last will of the node. It is published by the broker, when the node loses its connection to the broker.

        Parameters
        ----------
        address: str or None
            The local address used to reach the broker

        Returns
        -------
        aiomqtt.Will
            The last will
        """
        return aiomqtt.Will(self.topic, payload=self.offline_payload(address), qos=STATUS_QOS, retain=True)

    async def online_payload(self, address: str | None) -> str:
        """
        The current status of the node including the details of all status providers. A provider that fails is skipped.

        Parameters
        ----------
        address: str or None
            The local address used to reach the broker

        Returns
        -------
        str
            The JSON encoded status
        """
        status = self._status(address, online=True, timestamp=time.time())
        for provider in self.__providers:
            try:
                status.update(await provider())
            except Exception:  # pylint: disable=broad-except
                # A broken provider must not stop the status updates
                self.__logger.exception("Error while gathering the node status from %s.", provider)
        return json.dumps(status, use_decimal=True, allow_nan=True)

    async def _publish_status(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the status periodically until cancelled.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker
        """
        while "loop not cancelled":
            await client.publish(self.topic, payload=await self.online_payload(address), qos=STATUS_QOS, retain=True)
            await asyncio.sleep(self.__interval)

    async def _publish_offline(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Tell the broker that this node goes offline. This is done on a clean shutdown, because the broker only publishes
        the last will if the connection is lost. Errors are ignored, because the node is shutting down.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker
        """
        with suppress(Exception):
            async with asyncio.timeout(OFFLINE_TIMEOUT):
                await client.publish(
                    self.topic, payload=self.offline_payload(address, time.time()), qos=STATUS_QOS, retain=True
                )

    async def run_session(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the status of the node using a connected client until cancelled. When cancelled, publish that the node
        is offline.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker
        """
        try:
            await self._publish_status(client, address)
        except asyncio.CancelledError:
            await self._publish_offline(client, address)
            raise
