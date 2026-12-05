"""Tests for the PresenceManager, that publishes the devices discovered by the hosts of this node via MQTT."""

# The tests intentionally exercise private helpers and asynchronous manager loops.
# pylint: disable=protected-access,redefined-outer-name

import asyncio
import json
import logging
from uuid import UUID, uuid4

import aiomqtt
import pytest

import managers
from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent, HostReleasedEvent, HostStateEvent
from node_status import NodeInfo, NodeStatus

NODE_ID = UUID("12345678-1234-5678-1234-567812345678")
HOST = UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
OTHER_HOST = UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")


class RecordingClient:  # pylint: disable=too-many-instance-attributes  # The state of a fake connection
    """A fake aiomqtt.Client, that records the messages published with it."""

    def __init__(self, broker: "FakeBroker", fail_after: int | None = None, **kwargs) -> None:
        self.broker = broker
        self.kwargs = kwargs
        self.published: list[tuple[str, str | None, int, bool]] = []
        self.fail_after = fail_after
        self.lost = asyncio.Event()  # Set to drop the connection while idle
        self.lost_error: Exception | None = aiomqtt.MqttError("Disconnected during message iteration")
        self.incoming: list[aiomqtt.Message] = []  # Messages delivered before the connection is lost
        self.subscriptions: list[tuple[str, int]] = []
        self.requests: asyncio.Queue[aiomqtt.Message] = asyncio.Queue()  # Messages delivered while connected

    async def __aenter__(self):
        if self.broker.connect_errors:
            raise self.broker.connect_errors.pop(0)
        return self

    async def __aexit__(self, *_exc_info):
        return None

    @property
    def messages(self):
        """The incoming messages. Iterating them raises lost_error (or ends, if it is None) after lost is set."""

        async def iterate():
            while not self.lost.is_set():
                request = asyncio.ensure_future(self.requests.get())
                lost = asyncio.ensure_future(self.lost.wait())
                await asyncio.wait((request, lost), return_when=asyncio.FIRST_COMPLETED)
                lost.cancel()
                if request.done():
                    yield request.result()
                else:
                    request.cancel()
            for message in self.incoming:
                yield message
            if self.lost_error is not None:
                raise self.lost_error

        return iterate()

    async def subscribe(self, topic, qos=0):
        """Record a subscription"""
        self.subscriptions.append((topic, qos))

    async def publish(self, topic, payload=None, qos=0, retain=False):
        """Record the message and store it as retained message of the broker"""
        if self.fail_after is not None and len(self.published) >= self.fail_after:
            raise aiomqtt.MqttError("[Errno 7] The connection was lost")
        await asyncio.sleep(0)  # Let other tasks run while publishing
        self.published.append((topic, payload, qos, retain))
        if payload is None:
            self.broker.retained.pop(topic, None)
        else:
            self.broker.retained[topic] = payload


class FakeBroker:  # pylint: disable=too-few-public-methods
    """Hands out recording clients and keeps the retained messages, like a broker does."""

    def __init__(self) -> None:
        self.clients: list[RecordingClient] = []
        self.retained: dict[str, str] = {}
        self.fail_after: list[int | None] = []
        self.connect_errors: list[Exception] = []

    def __call__(self, **kwargs) -> RecordingClient:
        client = RecordingClient(self, fail_after=self.fail_after.pop(0) if self.fail_after else None, **kwargs)
        self.clients.append(client)
        return client


@pytest.fixture
def broker_params():
    """Return valid MQTT broker parameters."""
    return managers.MQTTParams(hosts="broker.example:1883,other.example:1884", username="user", password="secret")


@pytest.fixture
def broker(monkeypatch):
    """A fake broker that replaces aiomqtt.Client"""
    fake_broker = FakeBroker()
    monkeypatch.setattr(managers.aiomqtt, "Client", fake_broker)
    return fake_broker


def node_status(node_id=NODE_ID):
    """The status of a node"""
    return NodeStatus(NodeInfo(node_id=node_id, name="Lab 1", hostname="lab1-pi", address=None, version="5.1.0"))


def dev(number):
    """The uuid of a device"""
    return UUID(int=number)


def found(uid=12345, host=HOST, **kwargs):
    """A DeviceFoundEvent of a device, whose uuid is derived from its uid"""
    values = {"host_label": "Stack", "driver": "tinkerforge2", "device_type": "Temperature Bricklet 2.0"} | kwargs
    return DeviceFoundEvent(host_uuid=host, device_uuid=dev(uid), uid=uid, **values)


def host_state(host=HOST, **kwargs):
    """A HostStateEvent of a host"""
    values = {
        "driver": "tinkerforge2",
        "label": "Stack",
        "address": "192.0.2.1:4223",
        "enabled": True,
        "connected": False,
        "since": 1700000000.0,
    } | kwargs
    return HostStateEvent(host_uuid=host, **values)


def message(topic):
    """A message received from the broker"""
    return aiomqtt.Message(topic, b"", qos=1, retain=False, mid=1, properties=None)


async def wait_until(condition, timeout=1.0):
    """Wait until the condition is true"""
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.001)


async def stop(task):
    """Cancel a task and wait for it"""
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def test_the_topics_and_payloads(broker_params):
    """The devices are published below the topic of the node, the payload carries the start of the node."""
    status = node_status()
    manager = managers.PresenceManager(status, broker_params)
    assert manager.device_topic(HOST, dev(12345)) == f"nodes/{NODE_ID}/hosts/{HOST}/devices/{dev(12345)}"
    event = found(label="Lab temperature", enabled=True)
    assert json.loads(manager.device_payload(event)) == {
        "started": status.started,
        "driver": "tinkerforge2",
        "uid": 12345,
        "device_type": "Temperature Bricklet 2.0",
        "host_label": "Stack",
        "label": "Lab temperature",
        "enabled": True,
        "seen_since": event.timestamp,
    }
    assert manager.host_topic(HOST) == f"nodes/{NODE_ID}/hosts/{HOST}/status"
    assert json.loads(manager.host_payload(host_state(connected=True))) == {
        "started": status.started,
        "connected": True,
        "driver": "tinkerforge2",
        "address": "192.0.2.1:4223",
        "enabled": True,
        "label": "Stack",
        "since": 1700000000.0,
    }


def test_the_client_id(broker_params):
    """The presence manager connects with the node id as client id."""
    manager = managers.PresenceManager(node_status(), broker_params)
    assert manager._PresenceManager__client_id == str(NODE_ID)


def test_the_registry(broker_params, caplog):
    """Found devices are registered once, lost devices are removed, per device or for the whole host."""
    manager = managers.PresenceManager(node_status(), broker_params)
    first = found()
    manager.handle_event(first)
    manager.handle_event(found())  # Enumerated again: seen_since is kept and nothing is published again
    assert manager.devices[(HOST, dev(12345))] is first
    manager.handle_event(found(uid=2))
    manager.handle_event(found(uid=3, host=OTHER_HOST))
    assert manager.devices == {
        (HOST, dev(12345)): first,
        (HOST, dev(2)): manager.devices[(HOST, dev(2))],
        (OTHER_HOST, dev(3)): manager.devices[(OTHER_HOST, dev(3))],
    }
    assert manager.pending[manager.device_topic(HOST, dev(12345))] == manager.device_payload(first)

    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(2)))
    assert set(manager.devices) == {(HOST, dev(12345)), (OTHER_HOST, dev(3))}
    assert manager.pending[manager.device_topic(HOST, dev(2))] == ""
    manager.handle_event(DeviceLostEvent(host_uuid=HOST))
    assert set(manager.devices) == {(OTHER_HOST, dev(3))}
    assert manager.pending[manager.device_topic(HOST, dev(12345))] == ""

    # The config changed: the device is published again, but keeps the time, when it was found
    manager.handle_event(found(uid=3, host=OTHER_HOST, label="Renamed", enabled=True))
    renamed = manager.devices[(OTHER_HOST, dev(3))]
    assert (renamed.label, renamed.enabled) == ("Renamed", True)
    assert json.loads(manager.pending[manager.device_topic(OTHER_HOST, dev(3))])["label"] == "Renamed"

    with caplog.at_level(logging.ERROR):
        manager.handle_event("garbage")
    assert "Dropping malformed presence event" in caplog.text


@pytest.mark.asyncio
async def test_devices_are_published_and_removed(broker_params, broker):
    """The devices are published as retained messages with QoS 1 and removed with an empty message."""
    manager = managers.PresenceManager(node_status(), broker_params)
    task = asyncio.create_task(manager.run())
    await asyncio.sleep(0)  # Subscribe to the event bus
    event_bus.publish(PRESENCE_EVENT_TOPIC, found())
    event_bus.publish(PRESENCE_EVENT_TOPIC, found(uid=2))
    topic = manager.device_topic(HOST, dev(12345))
    await wait_until(lambda: len(broker.retained) == 2 and not manager.pending)
    client = broker.clients[0]
    assert client.kwargs["identifier"] == f"Labkraken-{NODE_ID}_presence"
    assert "will" not in client.kwargs  # The status worker owns the last will
    assert (client.kwargs["hostname"], client.kwargs["port"], client.kwargs["username"]) == (
        "broker.example",
        1883,
        "user",
    )
    assert client.published[0] == (topic, manager.device_payload(manager.devices[(HOST, dev(12345))]), 1, True)

    event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=HOST, device_uuid=dev(12345)))
    await wait_until(lambda: topic not in broker.retained)
    assert client.published[-1] == (topic, None, 1, True)
    await stop(task)


@pytest.mark.asyncio
async def test_changes_while_publishing(broker_params, broker):
    """A change of a topic while its previous message is being published is published afterwards."""
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found())
    topic = manager.device_topic(HOST, dev(12345))
    publish = RecordingClient.publish

    async def publish_and_remove(self, *args, **kwargs):
        await publish(self, *args, **kwargs)
        if len(self.published) == 1:
            manager.handle_event(DeviceLostEvent(host_uuid=HOST))

    RecordingClient.publish = publish_and_remove
    try:
        task = asyncio.create_task(manager._publisher())
        await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 2)
        await stop(task)
    finally:
        RecordingClient.publish = publish
    assert [payload is None for _, payload, _, _ in broker.clients[0].published] == [False, True]
    assert topic not in broker.retained


@pytest.mark.asyncio
async def test_reconnect_republishes_everything(broker_params, broker, caplog):
    """Changes made while disconnected are published, and all present devices again after every reconnect."""
    manager = managers.PresenceManager(node_status(), broker_params, reconnect_interval=0.001)
    broker.connect_errors = [ConnectionRefusedError(), ConnectionRefusedError(), RuntimeError("boom")]
    broker.fail_after = [None, None, None, 2]  # The first connection fails after two messages
    manager.handle_event(found(uid=1))
    manager.handle_event(found(uid=2))
    manager.handle_event(
        DeviceLostEvent(host_uuid=HOST, device_uuid=dev(2))
    )  # Lost while disconnected: removed on the broker
    with caplog.at_level(logging.INFO):
        task = asyncio.create_task(manager._publisher())
        await wait_until(lambda: len(broker.clients) == 4 and not manager.pending)
        # The connection is lost while publishing a new device. The next connection publishes everything again.
        manager.handle_event(found(uid=3))
        manager.handle_event(found(uid=4))
        await wait_until(lambda: len(broker.clients) == 5 and not manager.pending)
        await stop(task)

    hosts = [(client.kwargs["hostname"], client.kwargs["port"]) for client in broker.clients]
    assert hosts == [("broker.example", 1883), ("other.example", 1884)] * 2 + [("broker.example", 1883)]
    assert [message[0][-1:] for message in broker.clients[3].published] == ["1", "2"]
    # The unpublished devices first, then the present devices again
    assert [message[0][-1:] for message in broker.clients[4].published] == ["3", "4", "1"]
    assert sorted(topic[-1:] for topic in broker.retained) == ["1", "3", "4"]
    assert caplog.text.count("Error 111 of MQTT broker") == 1  # Repeated errors are logged once
    assert "Error while publishing the hosts and devices" in caplog.text  # Unknown errors are logged with a traceback
    assert "Error 7 of MQTT broker (other.example:1884)" in caplog.text


@pytest.mark.asyncio
async def test_a_connection_lost_while_idle(broker_params, broker, caplog):
    """A connection lost without anything to publish is noticed, and all present devices are published again."""
    manager = managers.PresenceManager(node_status(), broker_params, reconnect_interval=0.001)
    manager.handle_event(found(uid=1))
    with caplog.at_level(logging.INFO):
        task = asyncio.create_task(manager._publisher())
        await wait_until(lambda: len(broker.clients) == 1 and not manager.pending)
        # The broker restarted without persistence: the retained messages are gone and the connection drops.
        broker.retained.clear()
        broker.clients[0].incoming.append(message("nodes/other/topic"))
        broker.clients[0].lost.set()
        await wait_until(lambda: len(broker.clients) == 2 and broker.retained)
        # The message iteration ends without an error: the connection is treated as lost all the same
        broker.clients[1].lost_error = None
        broker.clients[1].lost.set()
        await wait_until(lambda: len(broker.clients) == 3 and len(broker.clients[2].published) == 1)
        await stop(task)
    assert [client.published for client in broker.clients] == [
        [(manager.device_topic(HOST, dev(1)), manager.device_payload(manager.devices[(HOST, dev(1))]), 1, True)]
    ] * 3
    assert "Error 7 of MQTT broker" in caplog.text


@pytest.mark.asyncio
async def test_the_devices_are_published_again_when_a_client_asks_for_them(broker_params, broker):
    """
    Some brokers, e.g. RabbitMQ, do not deliver retained messages to subscriptions with wildcards. A client asks the
    nodes to publish their devices again instead. Other messages are ignored.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found(uid=1))
    manager.handle_event(found(uid=2))
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 2)
    client = broker.clients[0]
    assert client.subscriptions == [("nodes/announce", 1)]

    client.requests.put_nowait(message("nodes/other/topic"))
    client.requests.put_nowait(message("nodes/announce"))
    await wait_until(lambda: len(client.published) == 4)
    await asyncio.sleep(0.01)
    await stop(task)
    assert client.published[2:] == client.published[:2]


@pytest.mark.asyncio
async def test_a_flood_of_requests_is_throttled(broker_params, broker):
    """A burst of requests is answered at once and once more at the end of the announce interval."""
    manager = managers.PresenceManager(node_status(), broker_params, announce_interval=0.05)
    manager.handle_event(found(uid=1))
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 1)
    client = broker.clients[0]
    for _ in range(10):
        client.requests.put_nowait(message("nodes/announce"))
    await wait_until(lambda: len(client.published) == 3)
    await asyncio.sleep(0.1)
    await stop(task)
    assert len(client.published) == 3


@pytest.mark.asyncio
async def test_run_stops_the_publisher(broker_params, broker):
    """Cancelling the manager stops its publisher."""
    manager = managers.PresenceManager(node_status(), broker_params)
    task = asyncio.create_task(manager.run())
    await wait_until(lambda: broker.clients)
    await stop(task)
    assert task.cancelled()


@pytest.mark.asyncio
async def test_the_publisher_without_brokers():
    """Without brokers, there is nothing to connect to."""
    params = managers.MQTTParams.model_construct(hosts=[], username=None, password=None)
    await managers.PresenceManager(node_status(), params)._publisher()


def test_the_hosts(broker_params):
    """
    The state of a host is published when it is served and when it changes. When it is released, its status and its
    devices are deleted. A host, that is not served, is not deleted again.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(host_state())
    manager.handle_event(host_state(host=OTHER_HOST, enabled=False))
    manager.handle_event(found(uid=1))
    manager.handle_event(found(uid=2, host=OTHER_HOST))
    assert manager.pending[manager.host_topic(HOST)] == manager.host_payload(host_state())

    manager.handle_event(host_state(connected=True, since=1700000001.0))  # Connected
    assert manager.hosts[HOST] == host_state(connected=True, since=1700000001.0)
    assert json.loads(manager.pending[manager.host_topic(HOST)])["connected"] is True

    manager.handle_event(HostReleasedEvent(host_uuid=HOST))
    assert set(manager.hosts) == {OTHER_HOST}
    assert set(manager.devices) == {(OTHER_HOST, dev(2))}
    assert manager.pending[manager.host_topic(HOST)] == ""
    assert manager.pending[manager.device_topic(HOST, dev(1))] == ""

    manager.handle_event(HostReleasedEvent(host_uuid=uuid4()))  # Not served
    assert len(manager.pending) == 4


@pytest.mark.asyncio
async def test_the_hosts_are_published_updated_and_deleted(broker_params, broker):
    """The host status is a retained message with QoS 1. It is updated on change and deleted, when it is released."""
    manager = managers.PresenceManager(node_status(), broker_params)
    task = asyncio.create_task(manager.run())
    await asyncio.sleep(0)  # Subscribe to the event bus
    topic = manager.host_topic(HOST)
    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state())
    await wait_until(lambda: topic in broker.retained and not manager.pending)
    assert json.loads(broker.retained[topic])["connected"] is False

    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state(connected=True, since=1700000001.0))
    await wait_until(lambda: json.loads(broker.retained[topic])["connected"])
    assert json.loads(broker.retained[topic])["since"] == 1700000001.0

    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state(enabled=False))  # Disabled: still published
    await wait_until(lambda: not json.loads(broker.retained[topic])["enabled"])

    event_bus.publish(PRESENCE_EVENT_TOPIC, HostReleasedEvent(host_uuid=HOST))
    await wait_until(lambda: topic not in broker.retained)
    assert broker.clients[0].published[-1] == (topic, None, 1, True)
    await stop(task)


@pytest.mark.asyncio
async def test_the_hosts_are_published_again_when_a_client_asks_for_them(broker_params, broker):
    """A request on nodes/announce publishes the hosts again, like the devices."""
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(host_state())
    manager.handle_event(found(uid=1))
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 2)
    client = broker.clients[0]
    client.requests.put_nowait(message("nodes/announce"))
    await wait_until(lambda: len(client.published) == 4)
    await stop(task)
    assert client.published[2:] == client.published[:2]
    assert client.published[2][0] == manager.host_topic(HOST)
