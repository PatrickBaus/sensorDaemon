"""
The status of this Kraken node. It is published to the MQTT broker as retained messages, so that clients, like the web
interface, learn which nodes exist, what they are called and whether they are online.

The status is split into two topics. ``nodes/<node_id>/info`` describes the node as a JSON object::

    {"name": "Lab 1", "hostname": "lab1-pi", "address": "192.168.1.23", "version": "5.1.0", "started": 1700000000.0}

``started`` is the Unix timestamp of the start of the node. ``nodes/<node_id>/online`` is either ``true`` or ``false``.
The node publishes ``true`` when it connects to the broker and ``false`` when it shuts down. If the node loses its
connection to the broker, the broker publishes ``false`` as the last will of the node.

Details, that change while the node is running, like its load, are published periodically by detail providers to their
own retained topic ``nodes/<node_id>/<name>``.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from contextlib import suppress
from typing import Any, Awaitable, Callable, Coroutine, Iterable, Mapping
from uuid import UUID

import aiomqtt
import simplejson as json
from pydantic import BaseModel

INFO_TOPIC = "nodes/{node_id}/info"
ONLINE_TOPIC = "nodes/{node_id}/online"
DETAIL_TOPIC = "nodes/{node_id}/{name}"
ONLINE = "true"
OFFLINE = "false"
# The QoS level of the status messages. The broker must deliver the status at least once.
STATUS_QOS = 1
# The time in seconds to wait for the broker to acknowledge the offline status during a shutdown
OFFLINE_TIMEOUT = 2.0

# A publisher runs while the node is connected to the broker. It publishes to its own topics using the client given,
# until it is cancelled.
Publisher = Callable[[aiomqtt.Client], Coroutine[Any, Any, None]]
# A message handler is called with every message received, e.g. for the topics a publisher has subscribed to.
MessageHandler = Callable[[aiomqtt.Message], None]
# A detail provider is called periodically. It returns the details, that are published to its topic.
DetailProvider = Callable[[], Awaitable[Any]]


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
    Publishes the information about this node and whether it is online to the MQTT broker.

    Parameters
    ----------
    info: NodeInfo
        The static information about this node
    publishers: Iterable of Publisher
        Coroutine functions that publish to their own topics while the node is connected to the broker
    message_handlers: Iterable of MessageHandler
        Functions that are called with every message received from the broker
    details: Mapping of str and DetailProvider
        Coroutine functions, whose results are published to ``nodes/<node_id>/<name>`` every `interval` seconds
    interval: float, default=10
        The time in seconds between two updates of the details
    """

    def __init__(  # pylint: disable=too-many-arguments  # All but the info are optional
        self,
        info: NodeInfo,
        publishers: Iterable[Publisher] = (),
        message_handlers: Iterable[MessageHandler] = (),
        details: Mapping[str, DetailProvider] | None = None,
        interval: float = 10,
    ) -> None:
        self.__info = info
        self.__started = time.time()
        self.__publishers = tuple(publishers)
        self.__message_handlers = tuple(message_handlers)
        self.__details = dict(details or {})
        self.__interval = interval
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
    def info_topic(self) -> str:
        """
        Returns
        -------
        str
            The MQTT topic of the information about this node
        """
        return INFO_TOPIC.format(node_id=self.__info.node_id)

    @property
    def online_topic(self) -> str:
        """
        Returns
        -------
        str
            The MQTT topic, that tells whether this node is online
        """
        return ONLINE_TOPIC.format(node_id=self.__info.node_id)

    def info_payload(self, address: str | None) -> str:
        """
        The information about this node.

        Parameters
        ----------
        address: str or None
            The local address used to reach the broker. It is replaced by the address configured for this node, if any.

        Returns
        -------
        str
            The JSON encoded information
        """
        return json.dumps(
            {
                "name": self.__info.name,
                "hostname": self.__info.hostname,
                "address": self.__info.address or address,
                "version": self.__info.version,
                "started": self.__started,
            }
        )

    def last_will(self) -> aiomqtt.Will:
        """
        The last will of the node. It is published by the broker, when the node loses its connection to the broker.

        Returns
        -------
        aiomqtt.Will
            The last will
        """
        return aiomqtt.Will(self.online_topic, payload=OFFLINE, qos=STATUS_QOS, retain=True)

    async def _publish_offline(self, client: aiomqtt.Client) -> None:
        """
        Tell the broker that this node goes offline. This is done on a clean shutdown, because the broker only publishes
        the last will if the connection is lost. Errors are ignored, because the node is shutting down.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        """
        with suppress(Exception):
            async with asyncio.timeout(OFFLINE_TIMEOUT):
                await client.publish(self.online_topic, payload=OFFLINE, qos=STATUS_QOS, retain=True)

    def detail_topic(self, name: str) -> str:
        """
        Parameters
        ----------
        name: str
            The name of the details

        Returns
        -------
        str
            The MQTT topic of the details
        """
        return DETAIL_TOPIC.format(node_id=self.__info.node_id, name=name)

    async def _publish_details(self, client: aiomqtt.Client) -> None:
        """
        Publish the details of all detail providers periodically until cancelled. A provider that fails is logged and
        skipped.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        """
        while "loop not cancelled":
            for name, provider in self.__details.items():
                try:
                    payload = json.dumps(await provider(), use_decimal=True, allow_nan=True)
                except Exception:  # pylint: disable=broad-except
                    # A broken provider must not stop the other details
                    self.__logger.exception("Error while gathering the %s of this node.", name)
                    continue
                await client.publish(self.detail_topic(name), payload=payload, qos=STATUS_QOS, retain=True)
            await asyncio.sleep(self.__interval)

    async def _receive_messages(self, client: aiomqtt.Client) -> None:
        """
        Pass the messages received to the message handlers. Iterating the messages raises an MqttError, when the
        connection is lost, even if nothing is subscribed. The worker then reconnects and publishes that the node is
        online again, because the broker has published the last will in the meantime.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        """
        async for message in client.messages:
            for handler in self.__message_handlers:
                handler(message)

    async def run_session(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the information about the node and that it is online using a connected client, then run the publishers
        until the connection is lost or the session is cancelled. When cancelled, publish that the node is offline.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker

        Raises
        ------
        aiomqtt.MqttError
            If the connection to the broker is lost
        """
        try:
            # The information is published first, so that a client that sees the node online can show its name.
            await client.publish(self.info_topic, payload=self.info_payload(address), qos=STATUS_QOS, retain=True)
            await client.publish(self.online_topic, payload=ONLINE, qos=STATUS_QOS, retain=True)
            async with asyncio.TaskGroup() as group:
                group.create_task(self._receive_messages(client))
                if self.__details:
                    group.create_task(self._publish_details(client))
                for publisher in self.__publishers:
                    group.create_task(publisher(client))
        except asyncio.CancelledError:
            await self._publish_offline(client)
            raise
        except ExceptionGroup as errors:
            # Raise the first error only, so that connection errors are handled like those of the other MQTT workers.
            raise errors.exceptions[0] from None
