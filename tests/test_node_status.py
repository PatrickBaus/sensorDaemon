"""Tests for the status of the Kraken node, that is published to the MQTT broker."""

import asyncio
import socket
from typing import cast
from unittest.mock import AsyncMock
from uuid import UUID

import aiomqtt
import pytest
import simplejson as json

import node_status
from node_status import (
    NodeInfo,
    NodeStatus,
    RequestThrottle,
    is_local_address,
    local_address,
    resolve_address,
    running_in_container,
)

NODE_ID = UUID("a4777632-3de5-4682-a0a7-3f86d879c74d")
INFO_TOPIC = f"nodes/{NODE_ID}/info"
ONLINE_TOPIC = f"nodes/{NODE_ID}/online"


@pytest.fixture(name="info")
def info_fixture():
    """The static information about a node, whose address is detected automatically."""
    return NodeInfo(node_id=NODE_ID, label="Lab 1", hostname="lab1-pi", address=None, version="5.1.0")


class FakeClient:
    """Records the messages published. The connection is lost, when `disconnect()` is called."""

    def __init__(self):
        self.messages_published = []
        self.subscriptions = []
        self.published = asyncio.Event()
        self.__disconnected = asyncio.Event()
        self.__incoming: asyncio.Queue[aiomqtt.Message] = asyncio.Queue()

    async def publish(self, topic, payload, qos, retain):
        """Record a message"""
        self.messages_published.append((topic, json.loads(payload), qos, retain))
        self.published.set()

    async def subscribe(self, topic, qos):
        """Record a subscription"""
        self.subscriptions.append((topic, qos))

    def receive(self, topic, payload=b""):
        """Deliver a message to the client"""
        self.__incoming.put_nowait(aiomqtt.Message(topic, payload, qos=1, retain=False, mid=1, properties=None))

    def disconnect(self):
        """Lose the connection to the broker"""
        self.__disconnected.set()

    @property
    def messages(self):
        """The messages received, until the connection is lost."""

        async def iterate():
            while "connected":
                received = asyncio.ensure_future(self.__incoming.get())
                disconnected = asyncio.ensure_future(self.__disconnected.wait())
                await asyncio.wait((received, disconnected), return_when=asyncio.FIRST_COMPLETED)
                disconnected.cancel()
                if not received.done():
                    received.cancel()
                    raise aiomqtt.MqttError("Disconnected during message iteration")
                yield received.result()

        return iterate()


def as_client(client: FakeClient) -> aiomqtt.Client:
    """The fake implements the part of the MQTT client used by the node status."""
    return cast(aiomqtt.Client, client)


@pytest.mark.asyncio
async def test_the_local_address_used_to_reach_a_host():
    """The address of the interface, that routes to the broker, is used."""
    assert await local_address("127.0.0.1", 1883) == "127.0.0.1"


@pytest.mark.asyncio
async def test_the_local_address_of_an_unknown_host(monkeypatch):
    """If the broker cannot be resolved, the address is unknown."""
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "getaddrinfo", AsyncMock(side_effect=socket.gaierror(-2, "Name or service not known")))
    assert await local_address("broker.invalid", 1883) is None


def address_info(*addresses):
    """The result of getaddrinfo() for some addresses"""
    return [
        (socket.AF_INET6 if ":" in address else socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0))
        for address in addresses
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "addresses, expected",
    [
        (("127.0.1.1", "2001:db8::5", "192.168.1.23"), "192.168.1.23"),  # IPv4 is preferred, loopback is skipped
        (("::1", "2001:db8::5"), "2001:db8::5"),
        (("127.0.1.1",), None),
    ],
)
async def test_resolving_the_address_of_a_hostname(monkeypatch, addresses, expected):
    """The address of a hostname is looked up. Debian maps the own hostname to 127.0.1.1, which is skipped."""
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "getaddrinfo", AsyncMock(return_value=address_info(*addresses)))
    assert await resolve_address("lab1-pi") == expected


@pytest.mark.asyncio
async def test_resolving_an_unknown_hostname(monkeypatch):
    """An unknown hostname has no address."""
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "getaddrinfo", AsyncMock(side_effect=socket.gaierror(-2, "Name or service not known")))
    assert await resolve_address("lab1-pi") is None


@pytest.mark.parametrize("address, expected", [("127.0.0.1", True), ("192.0.2.1", False), ("2001:db8::1", False)])
def test_local_addresses(address, expected):
    """Only the addresses of this machine can be bound to."""
    assert is_local_address(address) is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "configuration, resolved, expected",
    [
        ({"address": "10.0.0.5", "resolve_hostname": True}, ("192.168.1.23", False), "10.0.0.5"),
        ({"resolve_hostname": True}, ("192.168.1.23", False), "192.168.1.23"),
        ({"resolve_hostname": True, "in_container": True}, ("192.168.1.23", False), "192.168.1.23"),
        ({"resolve_hostname": True, "in_container": True}, ("172.17.0.2", True), None),  # the address of the container
        ({"resolve_hostname": True, "in_container": True}, (None, False), None),
        ({"resolve_hostname": True}, (None, False), "192.168.1.50"),  # detected
        ({}, ("192.168.1.23", False), "192.168.1.50"),  # the hostname was not configured
        ({"in_container": True}, ("192.168.1.23", False), None),
    ],
)
async def test_the_address_of_a_node(info, monkeypatch, configuration, resolved, expected):
    """
    The configured address is used first, then the address of the configured hostname, then the address used to reach
    the broker. The addresses of a container are never used.
    """
    address, local = resolved  # the address of the hostname and whether it belongs to this machine
    monkeypatch.setattr(node_status, "resolve_address", AsyncMock(return_value=address))
    monkeypatch.setattr(node_status, "is_local_address", lambda _: local)
    monkeypatch.setattr(node_status, "local_address", AsyncMock(return_value="192.168.1.50"))
    status = NodeStatus(info.model_copy(update=configuration))
    assert await status.address("broker.example", 1883) == expected


@pytest.mark.parametrize(
    "markers, expected",
    [(set(), False), ({"/.dockerenv"}, True), ({"/run/.containerenv"}, True)],
)
def test_running_in_a_container(monkeypatch, markers, expected):
    """Docker and Podman leave a file in the root of the container."""
    monkeypatch.setattr(node_status.os.path, "exists", lambda path: path in markers)
    assert running_in_container() is expected


def test_the_info_and_the_last_will_of_a_node(info, monkeypatch):
    """The info describes the node. The last will says that the node is offline."""
    monkeypatch.setattr(node_status.time, "time", lambda: 1700000000.0)
    status = NodeStatus(info)

    assert status.info is info
    assert (status.info_topic, status.online_topic) == (INFO_TOPIC, ONLINE_TOPIC)
    assert json.loads(status.info_payload("192.168.1.23")) == {
        "label": "Lab 1",
        "hostname": "lab1-pi",
        "address": "192.168.1.23",
        "version": "5.1.0",
        "started": 1700000000.0,
    }
    will = status.last_will()
    assert (will.topic, will.payload, will.qos, will.retain) == (ONLINE_TOPIC, "false", 1, True)


def test_a_configured_address_replaces_the_detected_one(info):
    """The address detected inside a container is not useful, so it can be configured."""
    status = NodeStatus(info.model_copy(update={"address": "10.0.0.5"}))
    assert json.loads(status.info_payload("172.17.0.2"))["address"] == "10.0.0.5"


@pytest.mark.asyncio
async def test_a_session_publishes_the_info_then_that_the_node_is_online(info):
    """
    The info is published before the node is online, so that clients can show its name. When the session is cancelled,
    the node says that it goes offline.
    """
    client = FakeClient()
    status = NodeStatus(info)

    session = asyncio.create_task(status.run_session(as_client(client), "192.168.1.23"))
    while len(client.messages_published) < 2:
        await asyncio.sleep(0.01)
    session.cancel()
    with pytest.raises(asyncio.CancelledError):
        await session

    assert [(topic, payload) for topic, payload, _, _ in client.messages_published] == [
        (INFO_TOPIC, json.loads(status.info_payload("192.168.1.23"))),
        (ONLINE_TOPIC, True),
        (ONLINE_TOPIC, False),
    ]
    assert all((qos, retain) == (1, True) for _, _, qos, retain in client.messages_published)


@pytest.mark.asyncio
async def test_a_session_ends_when_the_connection_is_lost(info):
    """A lost connection ends the session, so that the worker reconnects. The broker publishes the last will."""
    client = FakeClient()
    status = NodeStatus(info)

    session = asyncio.create_task(status.run_session(as_client(client), None))
    while len(client.messages_published) < 2:
        await asyncio.sleep(0.01)
    client.disconnect()
    with pytest.raises(aiomqtt.MqttError, match="Disconnected"):
        await asyncio.wait_for(session, timeout=1)

    assert len(client.messages_published) == 2  # the node did not say goodbye


@pytest.mark.asyncio
async def test_a_broker_that_does_not_answer_does_not_block_the_shutdown(info, monkeypatch):
    """If the broker does not acknowledge the offline status, the node does not wait forever."""
    monkeypatch.setattr(node_status, "OFFLINE_TIMEOUT", 0.01)
    client = FakeClient()
    status = NodeStatus(info)

    session = asyncio.create_task(status.run_session(as_client(client), None))
    while len(client.messages_published) < 2:
        await asyncio.sleep(0.01)
    client.publish = AsyncMock(side_effect=asyncio.Event().wait)  # type: ignore[method-assign]  # never returns
    session.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(session, timeout=1)

    client.publish.assert_awaited_once()


@pytest.mark.asyncio
async def test_messages_received_during_a_session_are_passed_to_the_handlers(info):
    """The messages received are passed to the message handlers. The session ends with the iteration."""
    received = aiomqtt.Message("nodes/other/topic", b"", qos=1, retain=False, mid=1, properties=None)

    class ClientWithMessages(FakeClient):
        """Receives a message, then the iteration ends."""

        @property
        def messages(self):
            async def iterate():
                yield received

            return iterate()

    client = ClientWithMessages()
    handled: list[aiomqtt.Message] = []
    await asyncio.wait_for(
        NodeStatus(info, message_handlers=[handled.append]).run_session(as_client(client), None), timeout=1
    )
    assert handled == [received]
    assert [topic for topic, _, _, _ in client.messages_published] == [INFO_TOPIC, ONLINE_TOPIC]


@pytest.mark.asyncio
async def test_the_status_is_published_again_when_a_client_asks_for_it(info):
    """
    Some brokers, e.g. RabbitMQ, do not deliver retained messages to subscriptions with wildcards. A client asks the
    nodes to publish their status again instead. The request is not passed to the message handlers.
    """
    client = FakeClient()
    handled: list[aiomqtt.Message] = []
    announced = []
    status = NodeStatus(info, message_handlers=[handled.append], announce_handlers=[lambda: announced.append(True)])

    session = asyncio.create_task(status.run_session(as_client(client), "192.168.1.23"))
    while len(client.messages_published) < 2:
        await asyncio.sleep(0.01)
    assert client.subscriptions == [("nodes/announce", 1)]
    client.receive("nodes/announce")
    while len(client.messages_published) < 4:
        await asyncio.sleep(0.01)
    client.disconnect()
    with pytest.raises(aiomqtt.MqttError, match="Disconnected"):
        await asyncio.wait_for(session, timeout=1)

    assert [(topic, payload) for topic, payload, _, _ in client.messages_published] == [
        (INFO_TOPIC, json.loads(status.info_payload("192.168.1.23"))),
        (ONLINE_TOPIC, True),
    ] * 2
    assert all((qos, retain) == (1, True) for _, _, qos, retain in client.messages_published)
    assert not handled
    # The announce handlers publish their topics again, e.g. the logs of the node, but not on connecting
    assert announced == [True]


@pytest.mark.asyncio
async def test_requests_are_answered_at_most_once_per_interval():
    """
    The first request is answered at once. The requests received during the interval are answered together at its end.
    """
    loop = asyncio.get_running_loop()
    answers = []

    async def answer():
        answers.append(loop.time())

    throttle = RequestThrottle(0.1)
    task = asyncio.create_task(throttle.run(answer))
    try:
        start = loop.time()
        throttle.request()
        while not answers:
            await asyncio.sleep(0.001)
        for _ in range(3):
            throttle.request()
        while len(answers) < 2:
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.15)  # No request is left
    finally:
        task.cancel()
    assert len(answers) == 2
    assert answers[0] - start < 0.05
    assert answers[1] - answers[0] >= 0.1


@pytest.mark.asyncio
async def test_a_flood_of_requests_is_throttled(info):
    """A burst of requests is answered at once and once more at the end of the announce interval."""
    client = FakeClient()
    status = NodeStatus(info, announce_interval=0.05)

    session = asyncio.create_task(status.run_session(as_client(client), None))
    while len(client.messages_published) < 2:
        await asyncio.sleep(0.01)
    for _ in range(10):
        client.receive("nodes/announce")
    while len(client.messages_published) < 6:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.1)
    client.disconnect()
    with pytest.raises(aiomqtt.MqttError, match="Disconnected"):
        await asyncio.wait_for(session, timeout=1)
    assert [topic for topic, _, _, _ in client.messages_published] == [INFO_TOPIC, ONLINE_TOPIC] * 3


@pytest.mark.asyncio
async def test_the_publishers_run_while_the_node_is_connected(info):
    """The publishers run while connected. If one fails, e.g. because the connection is lost, the session ends."""
    client = FakeClient()
    started = asyncio.Event()

    async def publisher(publisher_client):
        assert publisher_client is client
        started.set()
        raise aiomqtt.MqttError("Disconnected during message iteration")

    status = NodeStatus(info, publishers=[publisher])
    with pytest.raises(aiomqtt.MqttError, match="Disconnected"):
        await asyncio.wait_for(status.run_session(as_client(client), None), timeout=1)
    assert started.is_set()


@pytest.mark.asyncio
async def test_the_details_are_published_periodically(info, caplog):
    """Each detail provider is published to its own topic. A failing provider is logged and skipped."""
    client = FakeClient()
    calls = []

    async def load():
        calls.append("load")
        return {"average": [0.5, 0.25, 0.125]}

    async def broken():
        raise RuntimeError("broken")

    status = NodeStatus(info, details={"statistics/load": load, "broken": broken}, interval=0.01)
    assert status.detail_topic("statistics/load") == f"nodes/{NODE_ID}/statistics/load"

    with caplog.at_level("ERROR"):
        session = asyncio.create_task(status.run_session(as_client(client), None))
        while len(calls) < 2:
            await asyncio.sleep(0.01)
        session.cancel()
        with pytest.raises(asyncio.CancelledError):
            await session

    load_messages = [
        message for message in client.messages_published if message[0] == f"nodes/{NODE_ID}/statistics/load"
    ]
    assert len(load_messages) >= 2
    assert load_messages[0][1:] == ({"average": [0.5, 0.25, 0.125]}, 1, False)
    assert all(topic != f"nodes/{NODE_ID}/broken" for topic, _, _, _ in client.messages_published)
    assert "Error while gathering the broken of this node" in caplog.text
