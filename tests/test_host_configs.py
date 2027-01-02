"""
Tests of the host manager with the host configs of a real database: the changes of the configs reach the host manager
through the change stream of the host context. They run on the MongoDB replica set of the tests, see tests/conftest.py.
"""

import asyncio
from unittest.mock import Mock

import pytest
from aiostream import stream

import databases
import managers
from sensor_registry import sensor_registry
from tests.test_databases import host_document, insert, notify_when_opened


@pytest.mark.asyncio
async def test_a_host_is_served_when_its_invalid_config_is_fixed(mongodb_database, monkeypatch, caplog):
    """
    A host with an invalid config is not served. When the config is fixed in the database, the host is served without
    a restart. A host, that is deleted and inserted again, is not served twice, when its config changes.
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

            await hosts.delete_one({"_id": host.id})
            await wait_until(lambda: not sensor_registry.hosts)
            await insert(mongodb_database, host)
            await wait_until(lambda: sensor_registry.hosts)

            await hosts.update_one({"_id": host.id}, {"$set": {"label": "New label"}})
            await wait_until(lambda: [served.label for served in sensor_registry.hosts] == ["New label"])
            await asyncio.sleep(0.05)
            assert [transport.label for transport in transports] == ["Host", "Host", "New label"]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
