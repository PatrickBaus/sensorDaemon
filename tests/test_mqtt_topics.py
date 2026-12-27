"""Tests for the topics of the sensor readings, that the MQTT manager publishes. They come from the sensor configs."""

import asyncio
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest

import managers


class FakeMqttClient:
    """A connected MQTT client, that refuses wildcards like paho-mqtt, but sends any character."""

    def __init__(self) -> None:
        self.publish = AsyncMock(side_effect=self.check_topic)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return None

    @staticmethod
    async def check_topic(topic, **_kwargs):
        """Refuse a topic like paho-mqtt"""
        if "#" in topic:
            raise ValueError("Publish topic cannot contain wildcards.")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "topic",
    ["sensors/#", "sensors/a\x00b", "sensors/a\nb", "sensors/a\x85b", "sensors/a\ufdd0b", "sensors/a\U0001ffffb"],
    ids=["refused by the client", "null character", "control character", "C1 control", "noncharacter", "plane 1"],
)
async def test_a_reading_with_an_invalid_topic_is_dropped(monkeypatch, caplog, topic):
    """A topic, that the client or the broker refuses, must not keep the worker from publishing the other readings."""
    fake_client = FakeMqttClient()
    monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: fake_client)
    statistics = managers.DatagramStatistics()
    broker = managers.MQTTParams.model_validate({"hosts": "broker.example", "username": None, "password": None})
    manager = managers.MqttManager(uuid4(), broker, statistics=statistics)
    queue: asyncio.Queue = asyncio.Queue()
    queue.put_nowait((topic, {"value": 1}))
    queue.put_nowait(("sensors/test", {"value": 2}))

    with caplog.at_level("ERROR"):
        task = asyncio.create_task(manager.consumer(queue, "worker", reconnect_interval=0))
        await asyncio.wait_for(queue.join(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert fake_client.publish.await_args_list[-1] == call("sensors/test", payload='{"value": 2}', qos=2)
    assert len(caplog.records) == 1  # Only the reading with the invalid topic is reported
    assert (statistics.published, statistics.dropped) == (1, 1)
