"""
Tests of the host manager with the host configs of a real database: the changes of the configs reach the host manager
through the change stream of the host context. They run on the MongoDB replica set of the tests, see tests/conftest.py.
"""

import asyncio
from unittest.mock import Mock
from uuid import UUID

import pytest
from aiostream import stream

import databases
import managers
from async_event_bus import event_bus
from sensor_registry import sensor_registry
from tests.test_databases import host_document, insert, notify_when_opened


@pytest.mark.asyncio
async def test_a_host_is_served_when_its_invalid_config_is_fixed(mongodb_database, monkeypatch, caplog):
    """
    A host with an invalid config is not served. When the config is fixed in the database, the host is served without
    a restart. A host, that is served, is not served twice, when its config changes.
    """
    host = host_document()
    hosts = mongodb_database[databases.HOSTS.name]
    await insert(mongodb_database, host)
    await hosts.update_one({"_id": host.id}, {"$set": {"port": "none"}})
    transports = []

    class FakeTransport:  # pylint: disable=too-few-public-methods
        """A transport that never sends data."""

        def __init__(self, uuid, label, **_kwargs):
            self.uuid = uuid
            self.label = label
            transports.append(self)

        @staticmethod
        def stream_data():
            """Wait until stopped."""
            return stream.never()

    async def wait_until(condition):
        async with asyncio.timeout(10):
            while not condition():
                await asyncio.sleep(0.01)

    monkeypatch.setattr(managers, "transport_factory", Mock(get=FakeTransport))
    tasks = []
    async with databases.HostContext(mongodb_database) as context:
        stream_opened = notify_when_opened(context, monkeypatch)
        tasks.append(asyncio.create_task(context.monitor_changes(timeout=0)))
        await asyncio.wait_for(stream_opened.wait(), 10)
        try:
            with caplog.at_level("ERROR"):
                tasks.append(asyncio.create_task(managers.HostManager(node_id=None).run()))
                await wait_until(lambda: f"Invalid configuration of host {host.id}" in caplog.text)
            assert not sensor_registry.hosts

            await hosts.update_one({"_id": host.id}, {"$set": {"port": host.port}})
            await wait_until(lambda: [served.uuid for served in sensor_registry.hosts] == [host.id])

            await hosts.update_one({"_id": host.id}, {"$set": {"label": "New label"}})
            await wait_until(lambda: [served.label for served in sensor_registry.hosts] == ["New label"])
            await asyncio.sleep(0.05)
            assert [transport.label for transport in transports] == ["Host", "New label"]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_a_removed_host_is_served_again_while_its_old_transport_disconnects(monkeypatch):
    """A host config, that is removed and inserted again, is served, even if the old transport is not closed yet."""
    uuid = UUID(int=1)
    config = {"uuid": uuid, "driver": "fake", "label": "Host", "node_id": None, "enabled": True}
    disconnected = asyncio.Event()
    transports = []

    class SlowTransport:  # pylint: disable=too-few-public-methods
        """A transport, that never sends data and does not disconnect, before it is allowed to."""

        def __init__(self, uuid, label, **_kwargs):
            self.uuid = uuid
            self.label = label
            transports.append(self)

        @staticmethod
        async def stream_data():
            """Wait until stopped, then disconnect."""
            try:
                await asyncio.Future()
                yield
            finally:
                await disconnected.wait()

    async def get_hosts():
        yield uuid

    async def get_config(_uuid):
        return config

    async def wait_for_transports(count):
        async with asyncio.timeout(5):
            while len(transports) < count:
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.01)  # Let the host manager listen to the changes of the host

    monkeypatch.setattr(managers, "transport_factory", Mock(get=SlowTransport))
    topic = "db_autodiscovery_sensors"
    event_bus.register(f"{topic}/get", get_hosts)
    event_bus.register(f"{topic}/get_config", get_config)
    manager = asyncio.create_task(managers.HostManager(node_id=None).run())
    try:
        await wait_for_transports(1)
        event_bus.publish(f"nodes/by_uuid/{uuid}/update", None)
        await asyncio.sleep(0.01)
        event_bus.publish(f"{topic}/add_host", uuid)
        await wait_for_transports(2)
    finally:
        disconnected.set()
        manager.cancel()
        await asyncio.gather(manager, return_exceptions=True)
        event_bus.unregister(f"{topic}/get")
        event_bus.unregister(f"{topic}/get_config")
