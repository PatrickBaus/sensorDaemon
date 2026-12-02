"""Tests for the status of the Kraken node, that is published to the MQTT broker."""

# pylint: disable=protected-access

import asyncio
import socket
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
import simplejson as json

import node_status
from node_status import NodeInfo, NodeStatus, local_address

NODE_ID = UUID("a4777632-3de5-4682-a0a7-3f86d879c74d")


@pytest.fixture(name="info")
def info_fixture():
    """The static information about a node, whose address is detected automatically."""
    return NodeInfo(node_id=NODE_ID, name="Lab 1", hostname="lab1-pi", address=None, version="5.1.0")


class FakeClient:  # pylint: disable=too-few-public-methods
    """Records the messages published."""

    def __init__(self):
        self.messages = []
        self.published = asyncio.Event()

    async def publish(self, topic, payload, qos, retain):
        """Record a message"""
        self.messages.append((topic, json.loads(payload), qos, retain))
        self.published.set()


@pytest.mark.asyncio
async def test_the_local_address_used_to_reach_a_host():
    """The address of the interface, that routes to the broker, is used. Unknown hosts have no address."""
    assert await local_address("127.0.0.1", 1883) == "127.0.0.1"


@pytest.mark.asyncio
async def test_the_local_address_of_an_unknown_host(monkeypatch):
    """If the broker cannot be resolved, the address is unknown."""
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "getaddrinfo", AsyncMock(side_effect=socket.gaierror(-2, "Name or service not known")))
    assert await local_address("broker.invalid", 1883) is None


def test_the_offline_status(info, monkeypatch):
    """The last will of a node has no timestamp, because the time the connection is lost is unknown."""
    monkeypatch.setattr(node_status.time, "time", lambda: 1700000000.0)
    status = NodeStatus(info)

    assert status.topic == f"kraken/{NODE_ID}/status"
    assert status.info is info
    will = status.last_will("192.168.1.23")
    assert (will.topic, will.qos, will.retain) == (f"kraken/{NODE_ID}/status", 1, True)
    assert json.loads(will.payload) == {
        "node_id": str(NODE_ID),
        "name": "Lab 1",
        "hostname": "lab1-pi",
        "address": "192.168.1.23",
        "version": "5.1.0",
        "started": 1700000000.0,
        "online": False,
        "timestamp": None,
    }
    assert json.loads(status.offline_payload(None, timestamp=1700000005.0))["timestamp"] == 1700000005.0


def test_a_configured_address_replaces_the_detected_one(info):
    """The address detected inside a container is not useful, so it can be configured."""
    status = NodeStatus(info.model_copy(update={"address": "10.0.0.5"}))
    assert json.loads(status.offline_payload("172.17.0.2"))["address"] == "10.0.0.5"


@pytest.mark.asyncio
async def test_the_online_status_contains_the_details_of_the_providers(info, caplog):
    """The providers add details to the status. A failing provider is logged and skipped."""

    async def load():
        return {"load": [0.5, 0.25, 0.125]}

    async def broken():
        raise RuntimeError("broken")

    status = NodeStatus(info, providers=[load, broken])
    with caplog.at_level("ERROR"):
        payload = json.loads(await status.online_payload("192.168.1.23"))

    assert payload["online"] is True
    assert payload["timestamp"] >= payload["started"]
    assert payload["load"] == [0.5, 0.25, 0.125]
    assert "Error while gathering the node status" in caplog.text


@pytest.mark.asyncio
async def test_a_session_publishes_the_status_until_it_is_cancelled(info):
    """The status is published periodically. When the session is cancelled, the node says that it goes offline."""
    client = FakeClient()
    status = NodeStatus(info, interval=0.01)

    session = asyncio.create_task(status.run_session(client, "192.168.1.23"))
    while len(client.messages) < 2:
        await asyncio.sleep(0.01)
    session.cancel()
    with pytest.raises(asyncio.CancelledError):
        await session

    assert all(message[0] == f"kraken/{NODE_ID}/status" for message in client.messages)
    assert all(message[2:] == (1, True) for message in client.messages)
    assert [message[1]["online"] for message in client.messages[:2]] == [True, True]
    last_message = client.messages[-1][1]
    assert last_message["online"] is False
    assert last_message["timestamp"] is not None


@pytest.mark.asyncio
async def test_a_broker_that_does_not_answer_does_not_block_the_shutdown(info, monkeypatch):
    """If the broker does not acknowledge the offline status, the node does not wait forever."""
    monkeypatch.setattr(node_status, "OFFLINE_TIMEOUT", 0.01)
    client = FakeClient()
    status = NodeStatus(info, interval=10)

    session = asyncio.create_task(status.run_session(client, None))
    await client.published.wait()
    client.publish = AsyncMock(side_effect=asyncio.Event().wait)  # never returns
    session.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(session, timeout=1)

    client.publish.assert_awaited_once()
