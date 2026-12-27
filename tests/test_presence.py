"""Tests for the PresenceManager, that publishes the devices discovered by the hosts of this node via MQTT."""

# The tests intentionally exercise private helpers and asynchronous manager loops.
# pylint: disable=protected-access,redefined-outer-name

import asyncio
import json
import logging
import ssl
from typing import Any
from uuid import UUID, uuid4

import aiomqtt
import pytest

import managers
from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent, HostReleasedEvent, HostStateEvent
from device_presence import DevicePresence, unconfigured_device_uuid
from node_status import NodeInfo, NodeStatus
from tests.presence_events import collect_presence_events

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
    return managers.MQTTParams.model_validate(
        {"hosts": "broker.example:1883,other.example:1884", "username": "user", "password": "secret"}
    )


@pytest.fixture
def broker(monkeypatch):
    """A fake broker that replaces MqttClient"""
    fake_broker = FakeBroker()
    monkeypatch.setattr(managers, "MqttClient", fake_broker)
    return fake_broker


def node_status(node_id=NODE_ID):
    """The status of a node"""
    return NodeStatus(NodeInfo(node_id=node_id, label="Lab 1", hostname="lab1-pi", address=None, version="5.1.0"))


def dev(number):
    """The uuid of a device"""
    return UUID(int=number)


def found(number=12345, host=HOST, **kwargs):
    """A DeviceFoundEvent of a device, whose uuid is derived from a number"""
    values: dict[str, Any] = {
        "driver": "Temperature Bricklet 2.0",
        "label": "Lab temperature",
        "enabled": True,
    } | kwargs
    return DeviceFoundEvent(host_uuid=host, device_uuid=dev(number), **values)


def host_state(host=HOST, **kwargs):
    """A HostStateEvent of a host"""
    values: dict[str, Any] = {
        "driver": "tinkerforge2",
        "label": "Stack",
        "address": "192.0.2.1:4223",
        "enabled": True,
        "connected": False,
        "started": 1700000000.0,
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


def short(topic):
    """The topic relative to the hosts of the node, e.g. 'aaaaaaaa/info' or '3039/online' for the devices"""
    levels = topic.split("/")
    return (
        f"{levels[3][:8]}/{levels[-1]}" if len(levels) == 5 else f"{int(levels[5].replace('-', ''), 16)}/{levels[-1]}"
    )


def test_the_topics_and_payloads(broker_params):
    """
    The hosts and devices are published below the topic of the node, each with an info and an online topic. The info
    carries the start of the node.
    """
    status = node_status()
    manager = managers.PresenceManager(status, broker_params)
    assert manager.host_topic(HOST, "info") == f"nodes/{NODE_ID}/hosts/{HOST}/info"
    assert manager.host_topic(HOST, "online") == f"nodes/{NODE_ID}/hosts/{HOST}/online"
    # The keys keep the same order in all info payloads: label first, the start of the node last
    assert list(json.loads(manager.host_info(host_state(connected=True))).items()) == [
        ("label", "Stack"),
        ("driver", "tinkerforge2"),
        ("address", "192.0.2.1:4223"),
        ("enabled", True),
        ("started", 1700000000.0),
        ("node_started", status.started),
    ]
    assert manager.device_topic(HOST, dev(1), "info") == f"nodes/{NODE_ID}/hosts/{HOST}/devices/{dev(1)}/info"
    assert manager.device_topic(HOST, dev(1), "online") == f"nodes/{NODE_ID}/hosts/{HOST}/devices/{dev(1)}/online"
    event = found()
    assert list(json.loads(manager.device_info(event)).items()) == [
        ("label", "Lab temperature"),
        ("driver", "Temperature Bricklet 2.0"),  # The type of the device
        ("enabled", True),
        ("uid", None),
        ("device_type", None),  # A generic sensor has no numeric type
        ("configured", True),
        ("started", event.timestamp),
        ("node_started", status.started),
    ]
    # A Tinkerforge device without a config
    event = found(label=None, enabled=False, uid=12345, device_type=2113, configured=False)
    assert json.loads(manager.device_info(event)) | {"started": 0, "node_started": 0} == {
        "label": None,
        "driver": "Temperature Bricklet 2.0",
        "enabled": False,
        "uid": 12345,
        "device_type": 2113,
        "configured": False,
        "started": 0,
        "node_started": 0,
    }


def test_the_client_id(broker_params):
    """The presence manager connects with the node id as client id."""
    manager = managers.PresenceManager(node_status(), broker_params)
    assert getattr(manager, "_PresenceManager__client_id") == str(NODE_ID)


def test_the_lifecycle_of_a_device(broker_params, caplog):
    """
    A found device is online. A lost device is offline, its info is kept. It is removed, when its config is removed.
    Found again, it is online with a new start. Enumerated again or with a changed config, it keeps its start.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    info, online = manager.device_topic(HOST, dev(1), "info"), manager.device_topic(HOST, dev(1), "online")
    first = found(1)
    manager.handle_event(first)
    assert manager.pending == {info: manager.device_info(first), online: "true"}

    manager.handle_event(found(1))  # Enumerated again: nothing changed
    assert manager.devices[(HOST, dev(1))] is first
    getattr(manager, "_PresenceManager__pending").clear()  # Published
    manager.handle_event(found(1, label="Renamed", enabled=False))  # The config changed: the start is kept
    assert list(manager.pending) == [info]  # It is still online
    renamed = manager.devices[(HOST, dev(1))]
    assert (renamed.label, renamed.enabled, renamed.timestamp) == ("Renamed", False, first.timestamp)
    assert json.loads(manager.pending[info])["label"] == "Renamed"

    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(1)))  # Lost: offline, the info is kept
    assert manager.online == {(HOST, dev(1)): False}
    assert manager.pending[online] == "false"
    assert manager.pending[info] == manager.device_info(renamed)
    manager.handle_event(DeviceLostEvent(host_uuid=HOST))  # Already offline: not published again
    assert manager.online == {(HOST, dev(1)): False}

    again = found(1)
    manager.handle_event(again)  # Found again: online with a new start
    assert manager.devices[(HOST, dev(1))] is again
    assert manager.pending[online] == "true"

    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(1), removed=True))  # The config was removed
    assert not manager.devices and not manager.online
    assert manager.pending == {info: "", online: ""}

    with caplog.at_level(logging.ERROR):
        manager.handle_event("garbage")
    assert "Dropping malformed presence event" in caplog.text


def test_all_devices_of_a_host_go_offline(broker_params):
    """When the connection to a host is closed, all its devices are offline. Other hosts are not affected."""
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found(1))
    manager.handle_event(found(2))
    manager.handle_event(found(3, host=OTHER_HOST))
    manager.handle_event(DeviceLostEvent(host_uuid=HOST))
    assert manager.online == {(HOST, dev(1)): False, (HOST, dev(2)): False, (OTHER_HOST, dev(3)): True}


def test_all_devices_of_a_host_are_removed_when_it_disconnects_gracefully(broker_params):
    """
    When the connection to a host is closed without an error, all its devices are removed, whether they were online or
    already offline. A device, that is lost after it was removed, stays removed. Other hosts are not affected.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found(1))
    manager.handle_event(found(2))
    manager.handle_event(found(3, host=OTHER_HOST))
    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(2)))  # The sensor stopped first: offline
    getattr(manager, "_PresenceManager__pending").clear()  # Published
    manager.handle_event(DeviceLostEvent(host_uuid=HOST, removed=True))
    assert manager.online == {(OTHER_HOST, dev(3)): True}
    assert manager.pending == {
        manager.device_topic(HOST, dev(number), kind): "" for number in (1, 2) for kind in ("info", "online")
    }
    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(1)))  # Lost after it was removed
    assert manager.online == {(OTHER_HOST, dev(3)): True}
    assert set(manager.pending.values()) == {""}


def test_a_device_found_on_another_host_is_removed_from_the_old_host(broker_params):
    """A device, that moved to another host of this node, is removed from the old host."""
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found(1))
    manager.handle_event(DeviceLostEvent(host_uuid=HOST))
    manager.handle_event(found(1, host=OTHER_HOST))
    assert manager.online == {(OTHER_HOST, dev(1)): True}
    assert manager.pending[manager.device_topic(HOST, dev(1), "info")] == ""
    assert manager.pending[manager.device_topic(HOST, dev(1), "online")] == ""
    assert manager.pending[manager.device_topic(OTHER_HOST, dev(1), "online")] == "true"


def test_the_lifecycle_of_a_host(broker_params):
    """
    The info and the online state of a host are published when it is served and when it changes. When it is released,
    its messages and the messages of its devices are deleted. A host, that is not served, is not deleted again.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    info, online = manager.host_topic(HOST, "info"), manager.host_topic(HOST, "online")
    manager.handle_event(host_state())
    manager.handle_event(host_state(host=OTHER_HOST, enabled=False))
    manager.handle_event(found(1))
    manager.handle_event(found(2, host=OTHER_HOST))
    assert manager.pending[info] == manager.host_info(host_state())
    assert manager.pending[online] == "false"

    getattr(manager, "_PresenceManager__pending").clear()  # Published
    manager.handle_event(host_state(connected=True))  # Connected: the info, i.e. the start, does not change
    assert manager.hosts[HOST] == host_state(connected=True)
    assert manager.pending == {online: "true"}
    manager.handle_event(host_state(connected=True))  # Announced again without a change: nothing to publish
    assert manager.pending == {online: "true"}
    getattr(manager, "_PresenceManager__pending").clear()  # Published
    manager.handle_event(host_state(connected=True, label="New"))  # Still connected
    assert list(manager.pending) == [info]
    assert json.loads(manager.pending[info])["started"] == 1700000000.0

    manager.handle_event(HostReleasedEvent(host_uuid=HOST))
    assert set(manager.hosts) == {OTHER_HOST}
    assert set(manager.devices) == {(OTHER_HOST, dev(2))}
    assert manager.pending[info] == manager.pending[online] == ""
    assert manager.pending[manager.device_topic(HOST, dev(1), "info")] == ""
    assert manager.pending[manager.device_topic(HOST, dev(1), "online")] == ""

    pending = manager.pending
    manager.handle_event(HostReleasedEvent(host_uuid=uuid4()))  # Not served
    assert manager.pending == pending


@pytest.mark.asyncio
async def test_hosts_and_devices_are_published_updated_and_deleted(broker_params, broker):
    """The messages are retained with QoS 1, updated on change and deleted with an empty message."""
    manager = managers.PresenceManager(node_status(), broker_params)
    task = asyncio.create_task(manager.run())
    await asyncio.sleep(0)  # Subscribe to the event bus
    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state())
    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state(connected=True))
    event_bus.publish(PRESENCE_EVENT_TOPIC, found(1))
    await wait_until(lambda: len(broker.retained) == 4 and not manager.pending)
    client = broker.clients[0]
    assert client.kwargs["identifier"] == f"Labkraken-{NODE_ID}_presence"
    assert "will" not in client.kwargs  # The status worker owns the last will
    assert (client.kwargs["hostname"], client.kwargs["port"], client.kwargs["username"]) == (
        "broker.example",
        1883,
        "user",
    )
    assert {short(topic): payload for topic, payload in broker.retained.items()} == {
        "aaaaaaaa/info": manager.host_info(host_state(connected=True)),
        "aaaaaaaa/online": "true",
        "1/info": manager.device_info(manager.devices[(HOST, dev(1))]),
        "1/online": "true",
    }
    assert all(qos == 1 and retain for _, _, qos, retain in client.published)

    event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=HOST))  # The connection was closed
    event_bus.publish(PRESENCE_EVENT_TOPIC, host_state())
    await wait_until(lambda: broker.retained[manager.host_topic(HOST, "online")] == "false" and not manager.pending)
    assert broker.retained[manager.device_topic(HOST, dev(1), "online")] == "false"
    assert manager.device_topic(HOST, dev(1), "info") in broker.retained

    event_bus.publish(PRESENCE_EVENT_TOPIC, HostReleasedEvent(host_uuid=HOST))
    await wait_until(lambda: not broker.retained)
    assert sorted(short(topic) for topic, payload, _, _ in client.published[-4:] if payload is None) == [
        "1/info",
        "1/online",
        "aaaaaaaa/info",
        "aaaaaaaa/online",
    ]
    await stop(task)


@pytest.mark.asyncio
async def test_changes_while_publishing(broker_params, broker, monkeypatch):
    """A change of a topic while its previous message is being published is published afterwards."""
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(found())
    topic = manager.device_topic(HOST, dev(12345), "info")
    publish = RecordingClient.publish

    async def publish_and_remove(self, *args, **kwargs):
        await publish(self, *args, **kwargs)
        if len(self.published) == 1:
            manager.handle_event(DeviceLostEvent(host_uuid=HOST, removed=True))

    monkeypatch.setattr(RecordingClient, "publish", publish_and_remove)
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 3)
    await stop(task)
    assert [(short(topic), payload is None) for topic, payload, _, _ in broker.clients[0].published] == [
        ("12345/info", False),
        ("12345/info", True),  # Deleted again, because it changed while it was published
        ("12345/online", True),  # Never published as online: only the latest message of a topic is published
    ]
    assert topic not in broker.retained


@pytest.mark.asyncio
async def test_reconnect_republishes_everything(broker_params, broker, caplog):
    """Changes made while disconnected are published, and all devices again after every reconnect."""
    manager = managers.PresenceManager(node_status(), broker_params, reconnect_interval=0.001)
    broker.connect_errors = [ConnectionRefusedError(), ConnectionRefusedError(), RuntimeError("boom")]
    broker.fail_after = [None, None, None, 4]  # The first connection fails after four messages
    manager.handle_event(found(1))
    manager.handle_event(found(2))
    # Removed while disconnected: deleted on the broker
    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(2), removed=True))
    with caplog.at_level(logging.INFO):
        task = asyncio.create_task(manager._publisher())
        await wait_until(lambda: len(broker.clients) == 4 and not manager.pending)
        # The connection is lost while publishing a new device. The next connection publishes everything again.
        manager.handle_event(found(3))
        manager.handle_event(found(4))
        await wait_until(lambda: len(broker.clients) == 5 and not manager.pending)
        await stop(task)

    hosts = [(client.kwargs["hostname"], client.kwargs["port"]) for client in broker.clients]
    assert hosts == [("broker.example", 1883), ("other.example", 1884)] * 2 + [("broker.example", 1883)]
    assert [short(message[0]) for message in broker.clients[3].published] == [
        "1/info",
        "1/online",
        "2/info",
        "2/online",
    ]
    # The unpublished devices first, then the other devices again
    assert [short(message[0]).split("/")[0] for message in broker.clients[4].published] == [
        "3",
        "3",
        "4",
        "4",
        "1",
        "1",
    ]
    assert sorted(short(topic) for topic in broker.retained) == [
        "1/info",
        "1/online",
        "3/info",
        "3/online",
        "4/info",
        "4/online",
    ]
    # The errors of the connection are logged like those of the other MQTT workers. Repeated errors are logged once.
    assert caplog.text.count("Worker (presence): " + managers.MQTT_ERROR_MESSAGES[111] % "broker.example:1883") == 1
    assert "Error while publishing the hosts and devices" in caplog.text  # Unknown errors are logged with a traceback
    assert "Worker (presence): " + managers.MQTT_ERROR_MESSAGES[7] % "other.example:1884" in caplog.text


@pytest.mark.asyncio
async def test_a_connection_lost_while_idle(broker_params, broker, caplog):
    """A connection lost without anything to publish is noticed, and all devices are published again."""
    manager = managers.PresenceManager(node_status(), broker_params, reconnect_interval=0.001)
    manager.handle_event(found(1))
    with caplog.at_level(logging.INFO):
        task = asyncio.create_task(manager._publisher())
        await wait_until(lambda: len(broker.clients) == 1 and not manager.pending)
        # The broker restarted without persistence: the retained messages are gone and the connection drops.
        broker.retained.clear()
        broker.clients[0].incoming.append(message("nodes/other/topic"))
        broker.clients[0].lost.set()
        await wait_until(lambda: len(broker.clients) == 2 and len(broker.retained) == 2)
        # The message iteration ends without an error: the connection is treated as lost all the same
        broker.clients[1].lost_error = None
        broker.clients[1].lost.set()
        await wait_until(lambda: len(broker.clients) == 3 and len(broker.clients[2].published) == 2)
        await stop(task)
    device = manager.devices[(HOST, dev(1))]
    assert [client.published for client in broker.clients] == [
        [
            (manager.device_topic(HOST, dev(1), "info"), manager.device_info(device), 1, True),
            (manager.device_topic(HOST, dev(1), "online"), "true", 1, True),
        ]
    ] * 3
    assert managers.MQTT_ERROR_MESSAGES[7] % "broker.example:1883" in caplog.text


@pytest.mark.asyncio
async def test_everything_is_published_again_when_a_client_asks_for_it(broker_params, broker):
    """
    Some brokers, e.g. RabbitMQ, do not deliver retained messages to subscriptions with wildcards. A client asks the
    nodes to publish their hosts and devices again instead. Other messages are ignored.
    """
    manager = managers.PresenceManager(node_status(), broker_params)
    manager.handle_event(host_state())
    manager.handle_event(found(1))
    manager.handle_event(found(2))
    manager.handle_event(DeviceLostEvent(host_uuid=HOST, device_uuid=dev(2)))  # Offline devices are published, too
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 6)
    client = broker.clients[0]
    assert client.subscriptions == [("nodes/announce", 1)]

    client.requests.put_nowait(message("nodes/other/topic"))
    client.requests.put_nowait(message("nodes/announce"))
    await wait_until(lambda: len(client.published) == 12)
    await asyncio.sleep(0.01)
    await stop(task)
    assert client.published[6:] == client.published[:6]
    assert [short(topic) for topic, _, _, _ in client.published[:2]] == ["aaaaaaaa/info", "aaaaaaaa/online"]
    assert client.published[5][1] == "false"


@pytest.mark.asyncio
async def test_a_flood_of_requests_is_throttled(broker_params, broker):
    """A burst of requests is answered at once and once more at the end of the announce interval."""
    manager = managers.PresenceManager(node_status(), broker_params, announce_interval=0.05)
    manager.handle_event(found(1))
    task = asyncio.create_task(manager._publisher())
    await wait_until(lambda: len(broker.clients) == 1 and len(broker.clients[0].published) == 2)
    client = broker.clients[0]
    for _ in range(10):
        client.requests.put_nowait(message("nodes/announce"))
    await wait_until(lambda: len(client.published) == 6)
    await asyncio.sleep(0.1)
    await stop(task)
    assert len(client.published) == 6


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


@pytest.mark.asyncio
async def test_the_driver_of_a_device_can_be_changed():
    """
    A device is announced again, when its driver changes while it is announced, e.g. once the model of a generic SCPI
    device was read. The driver is kept, when the device is lost, so it is announced with it again.
    """
    presence = DevicePresence(host_uuid=HOST, driver="generic_scpi2")
    collector, events = await collect_presence_events()
    presence.driver = "34401A"  # Not announced yet
    presence.update(dev(1), {"label": "DMM"})
    presence.driver = "34401A"  # No change
    presence.driver = "34465A"
    presence.lost()
    presence.update(dev(1), {"label": "DMM"})
    await asyncio.sleep(0)
    collector.cancel()

    found_events = [event for event in events if isinstance(event, DeviceFoundEvent)]
    assert [(event.driver, event.label, event.enabled) for event in found_events] == [
        ("34401A", "DMM", True),
        ("34465A", "DMM", True),
        ("34465A", "DMM", True),
    ]


def test_the_uuid_of_a_device_without_a_config():
    """
    A device without a config is announced by a name-based uuid of its driver and uid. It must never change, because
    clients may remember devices by it, so it is pinned here.
    """
    uuid = unconfigured_device_uuid("tinkerforge", 12345)
    assert uuid == UUID("128349f2-b950-5866-a9d4-fde4941b4348")
    assert uuid.version == 5
    assert unconfigured_device_uuid("tinkerforge", 12346) != uuid
    assert unconfigured_device_uuid("labnode", 12345) != uuid


@pytest.mark.asyncio
async def test_a_device_without_a_config_is_announced_by_its_unconfigured_uuid():
    """
    A device with an unconfigured uuid is announced as not configured by it, while it has no config. It moves to the
    id of its config and back, when it gets a config or its config is removed. A device without an unconfigured uuid
    and without a config is not announced.
    """
    unconfigured = unconfigured_device_uuid("tinkerforge", 7)
    presence = DevicePresence(host_uuid=HOST, driver="Temperature Bricklet 2.0", uid=7, unconfigured_uuid=unconfigured)
    without = DevicePresence(host_uuid=HOST, driver="generic_scpi2")
    collector, events = await collect_presence_events()
    without.update(None)  # Not announced
    presence.update(None)
    presence.update(None)  # No change
    presence.update(dev(1), {"label": "Lab"})  # It got a config
    presence.update(None)  # The config was removed
    presence.lost()  # Offline
    presence.update(None)  # Found again
    await asyncio.sleep(0)
    collector.cancel()

    def unconfigured_found(event):
        return DeviceFoundEvent(
            host_uuid=HOST,
            driver="Temperature Bricklet 2.0",
            device_uuid=unconfigured,
            uid=7,
            configured=False,
            timestamp=event.timestamp,
        )

    assert events == [
        unconfigured_found(events[0]),
        DeviceLostEvent(host_uuid=HOST, device_uuid=unconfigured, removed=True),
        DeviceFoundEvent(
            host_uuid=HOST,
            driver="Temperature Bricklet 2.0",
            device_uuid=dev(1),
            label="Lab",
            enabled=True,
            uid=7,
            timestamp=events[2].timestamp,
        ),
        DeviceLostEvent(host_uuid=HOST, device_uuid=dev(1), removed=True),
        unconfigured_found(events[4]),
        DeviceLostEvent(host_uuid=HOST, device_uuid=unconfigured),
        unconfigured_found(events[6]),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scheme,insecure,verify_mode",
    [("", False, None), ("", True, None), ("mqtts://", False, ssl.CERT_REQUIRED), ("mqtts://", True, ssl.CERT_NONE)],
)
async def test_all_connections_to_the_broker_are_encrypted(broker, scheme, insecure, verify_mode):
    """
    With mqtts://, every worker checks the certificate of the broker and its hostname, unless this is turned off for
    testing. Without it, none uses TLS.
    """
    params = managers.MQTTParams.model_validate(
        {"hosts": f"{scheme}broker.example", "username": None, "password": None, "tls_insecure": insecure}
    )
    status = node_status()
    manager = managers.MqttManager(NODE_ID, params, number_of_workers=1, node_status=status)
    tasks = [asyncio.create_task(manager.run()), asyncio.create_task(managers.PresenceManager(status, params).run())]
    await wait_until(lambda: len(broker.clients) == 3)
    for task in tasks:
        await stop(task)

    contexts = {
        client.kwargs["identifier"].rpartition("_")[2]: client.kwargs["tls_context"] for client in broker.clients
    }
    assert set(contexts) == {"worker-MQTT consumer 0", "status", "presence"}
    for context in contexts.values():
        assert (context.verify_mode if context is not None else None) == verify_mode
        assert context is None or context.check_hostname != insecure
    assert all("tls_insecure" not in client.kwargs for client in broker.clients)
