"""
The status of this Kraken node. It is published to the MQTT broker as retained messages, so that clients, like the web
interface, learn which nodes exist, what they are called and whether they are online.

The status is split into two topics. ``nodes/<node_id>/info`` describes the node as a JSON object::

    {"label": "Lab 1", "hostname": "lab1-pi", "address": "192.168.1.23", "version": "5.1.0", "started": 1700000000.0}

``started`` is the Unix timestamp of the start of the node. ``address`` is the configured address, the address of the
configured hostname or the local address used to reach the broker, in this order. It is null, if the address is
unknown, because the address of a container is of no use to clients.

``nodes/<node_id>/online`` is either ``true`` or ``false``. The node publishes ``true`` when it connects to the broker
and ``false`` when it shuts down. If the node loses its connection to the broker, the broker publishes ``false`` as the
last will of the node.

Details, that change while the node is running, like its load, are published periodically by detail providers to their
own topic ``nodes/<node_id>/<name>``. The name may contain slashes, e.g. ``statistics/load``. They are not retained,
because they are of no interest while the node is down.

A client asks all nodes to publish their info, their online state, their hosts and devices and their logs again by
publishing any message to ``nodes/announce``. Some brokers, e.g. RabbitMQ, do not deliver retained messages to
subscriptions with wildcards, so a client subscribed to ``nodes/#`` does not learn about the nodes, that are already
running, otherwise.
The first request is answered at once. Further requests within ``ANNOUNCE_INTERVAL`` seconds are answered once, at the
end of it.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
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
# Clients publish to this topic to ask the nodes to publish their status and devices again
ANNOUNCE_TOPIC = "nodes/announce"
# The minimum time in seconds between two answers to these requests
ANNOUNCE_INTERVAL = 5.0
ONLINE = "true"
OFFLINE = "false"
# The QoS level of the status messages. The broker must deliver the status at least once.
STATUS_QOS = 1
# The time in seconds to wait for the broker to acknowledge the offline status during a shutdown
OFFLINE_TIMEOUT = 2.0
# Files created by the container runtimes, Docker and Podman respectively
CONTAINER_MARKERS = ("/.dockerenv", "/run/.containerenv")

# A publisher runs while the node is connected to the broker. It publishes to its own topics using the client given,
# until it is cancelled.
Publisher = Callable[[aiomqtt.Client], Coroutine[Any, Any, None]]
# A message handler is called with every message received, e.g. for the topics a publisher has subscribed to.
MessageHandler = Callable[[aiomqtt.Message], None]
# An announce handler is called, when the status is published again, because a client asked for it via nodes/announce.
# It publishes its own topics again, e.g. the logs of the node.
AnnounceHandler = Callable[[], None]
# A detail provider is called periodically. It returns the details, that are published to its topic.
DetailProvider = Callable[[], Awaitable[Any]]


class RequestThrottle:
    """
    Answers requests at most once per interval. The first request is answered at once. The requests received while
    waiting for the interval to pass are answered together at its end.

    Parameters
    ----------
    interval: float
        The minimum time in seconds between two answers
    """

    def __init__(self, interval: float) -> None:
        self.__interval = interval
        self.__requested = asyncio.Event()

    def request(self) -> None:
        """Ask for an answer."""
        self.__requested.set()

    async def run(self, answer: Callable[[], Awaitable[None]]) -> None:
        """
        Answer the requests until cancelled.

        Parameters
        ----------
        answer: Callable
            The coroutine function, that answers the requests
        """
        while "loop not cancelled":
            await self.__requested.wait()
            self.__requested.clear()
            await answer()
            await asyncio.sleep(self.__interval)


class NodeInfo(BaseModel):
    """
    The static information about this node.

    Parameters
    ----------
    node_id: UUID
        The unique id of the node
    label: str
        A human-readable label of the node, set by NODE_LABEL
    hostname: str
        The hostname of the machine the node is running on
    address: str or None
        The IP address of the node. If None, it is looked up, see `NodeStatus.address()`.
    version: str
        The version of Kraken
    resolve_hostname: bool, default=False
        Use the address of the hostname, if no address is given. This is set, if the hostname was configured.
    in_container: bool, default=False
        True if the node runs inside a container. The addresses of the container are of no use to clients, so they are
        never published.
    """

    node_id: UUID
    label: str
    hostname: str
    address: str | None
    version: str
    resolve_hostname: bool = False
    in_container: bool = False


def running_in_container() -> bool:
    """
    Returns
    -------
    bool
        True if Kraken is running inside a Docker or Podman container
    """
    return any(os.path.exists(marker) for marker in CONTAINER_MARKERS)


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


async def resolve_address(hostname: str) -> str | None:
    """
    Look up the IP address of a host. IPv4 addresses are preferred. Loopback addresses are skipped, because many
    distributions map the own hostname to 127.0.1.1.

    Parameters
    ----------
    hostname: str
        The hostname to look up

    Returns
    -------
    str or None
        The IP address or None if the hostname cannot be resolved to an address other than a loopback address.
    """
    try:
        addresses = await asyncio.get_running_loop().getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    except OSError:
        return None
    candidates = [
        (family, str(socket_address[0]))
        for family, _, _, _, socket_address in addresses
        if not ipaddress.ip_address(socket_address[0]).is_loopback
    ]
    candidates.sort(key=lambda candidate: candidate[0] != socket.AF_INET)  # IPv4 first, the order is kept otherwise
    return candidates[0][1] if candidates else None


def is_local_address(address: str) -> bool:
    """
    Test whether an address belongs to this machine (or container). Only a local address can be bound to.

    Parameters
    ----------
    address: str
        The IP address

    Returns
    -------
    bool
        True if the address belongs to a local network interface
    """
    family = socket.AF_INET6 if ipaddress.ip_address(address).version == 6 else socket.AF_INET
    try:
        with socket.socket(family, socket.SOCK_DGRAM) as sock:
            sock.bind((address, 0))
    except OSError:
        return False
    return True


class NodeStatus:  # pylint: disable=too-many-instance-attributes  # The settings of the status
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
    announce_interval: float, default=ANNOUNCE_INTERVAL
        The minimum time in seconds between two answers to the requests of clients to publish the status again
    announce_handlers: Iterable of AnnounceHandler
        Functions that are called, when the status is published again on request, so that they publish their topics
        again, e.g. the logs of the node
    """

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # All but the info are optional
        self,
        info: NodeInfo,
        publishers: Iterable[Publisher] = (),
        message_handlers: Iterable[MessageHandler] = (),
        details: Mapping[str, DetailProvider] | None = None,
        interval: float = 10,
        announce_interval: float = ANNOUNCE_INTERVAL,
        announce_handlers: Iterable[AnnounceHandler] = (),
    ) -> None:
        self.__info = info
        self.__started = time.time()
        self.__publishers = tuple(publishers)
        self.__message_handlers = tuple(message_handlers)
        self.__details = dict(details or {})
        self.__interval = interval
        self.__announce_interval = announce_interval
        self.__announce_handlers = tuple(announce_handlers)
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
    def started(self) -> float:
        """
        Returns
        -------
        float
            The Unix timestamp of the start of this node, as published in its info
        """
        return self.__started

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

    async def address(self, broker_hostname: str, broker_port: int) -> str | None:
        """
        The IP address of this node: the configured address, else the address of the configured hostname, else the
        local address used to reach the broker. Inside a container, the addresses of the container are not used.

        Parameters
        ----------
        broker_hostname: str
            The hostname of the MQTT broker
        broker_port: int
            The port of the MQTT broker

        Returns
        -------
        str or None
            The IP address or None if it is unknown
        """
        if self.__info.address is not None:
            return self.__info.address
        if self.__info.resolve_hostname:
            address = await resolve_address(self.__info.hostname)
            # Docker adds the hostname of the service to /etc/hosts with the address of the container.
            if address is not None and not (self.__info.in_container and is_local_address(address)):
                return address
        if self.__info.in_container:
            return None
        return await local_address(broker_hostname, broker_port)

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
                "label": self.__info.label,
                "hostname": self.__info.hostname,
                "address": self.__info.address or address,
                "version": self.__info.version,
                "started": self.started,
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
                # Not retained: the details of a node that is down are of no interest
                await client.publish(self.detail_topic(name), payload=payload, qos=STATUS_QOS, retain=False)
            await asyncio.sleep(self.__interval)

    async def _publish_status(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the information about the node and that it is online.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker
        """
        # The information is published first, so that a client that sees the node online can show its name.
        await client.publish(self.info_topic, payload=self.info_payload(address), qos=STATUS_QOS, retain=True)
        await client.publish(self.online_topic, payload=ONLINE, qos=STATUS_QOS, retain=True)

    async def _announce(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the status again, because a client asked for it, and ask the announce handlers to publish their topics
        again.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        address: str or None
            The local address used to reach the broker
        """
        await self._publish_status(client, address)
        for handler in self.__announce_handlers:
            handler()

    async def _receive_messages(self, client: aiomqtt.Client, throttle: RequestThrottle) -> None:
        """
        Pass the requests of clients to publish the status again to the throttle, and the other messages received to the
        message handlers. Iterating the messages raises an MqttError, when the connection is lost. The worker then
        reconnects and publishes that the node is online again, because the broker has published the last will in the
        meantime.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        throttle: RequestThrottle
            The throttle, that publishes the status again
        """
        async for message in client.messages:
            if message.topic.matches(ANNOUNCE_TOPIC):
                throttle.request()
                continue
            for handler in self.__message_handlers:
                handler(message)

    async def run_session(self, client: aiomqtt.Client, address: str | None) -> None:
        """
        Publish the information about the node and that it is online using a connected client, then run the publishers
        until the connection is lost or the session is cancelled. The status is published again, when a client asks for
        it via ``nodes/announce``, at most once per ``announce_interval``. The announce handlers are called then. When
        cancelled, publish that the node is offline.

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
            await self._publish_status(client, address)
            await client.subscribe(ANNOUNCE_TOPIC, qos=STATUS_QOS)
            throttle = RequestThrottle(self.__announce_interval)
            async with asyncio.TaskGroup() as group:
                announcer = group.create_task(throttle.run(lambda: self._announce(client, address)))
                receiver = group.create_task(self._receive_messages(client, throttle))
                # No requests arrive after the iteration of the messages has ended
                receiver.add_done_callback(lambda _: announcer.cancel())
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
