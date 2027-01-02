"""
Tests of the generic sensors and their hosts with the configs of a real database: the changes of the configs reach the
transports and the drivers through the change streams of the contexts. They run on the MongoDB replica set of the
tests, see tests/conftest.py, with instruments on local TCP ports.
"""

import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest

import databases
import managers
from sensor_registry import sensor_registry
from sensors.transports.ethernet import EthernetTransport
from tests.sensors.transports.test_generic_transports import FakeScpiInstrument
from tests.test_databases import generic_document, host_document, insert, notify_when_opened

# The longest a test waits, e.g. for a change. It is only reached, if a test fails.
TIMEOUT = 10  # in s


async def wait_until(condition) -> None:
    """Wait until the condition is met."""
    async with asyncio.timeout(TIMEOUT):
        while not condition():
            await asyncio.sleep(0.01)


@asynccontextmanager
async def served_by(database, monkeypatch, *instruments: FakeScpiInstrument):
    """
    Publish the changes of the sensors of the database and serve one host per instrument. Yields the ids of the hosts.
    """
    transports = [
        EthernetTransport(uuid=uuid4(), hostname="127.0.0.1", port=instrument.port, reconnect_interval=0, label="Host")
        for instrument in instruments
    ]

    async def serve(transport):
        async with transport.stream_data().stream() as streamer:
            async for _ in streamer:
                pass

    async with databases.SensorContext(database) as context:
        stream_opened = notify_when_opened(context, monkeypatch)
        tasks = [asyncio.create_task(context.monitor_changes(timeout=0))]
        await asyncio.wait_for(stream_opened.wait(), TIMEOUT)
        tasks += [asyncio.create_task(serve(transport)) for transport in transports]
        try:
            yield [transport.uuid for transport in transports]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_a_generic_sensor_moves_to_its_new_host(mongodb_database, monkeypatch):
    """A sensor, whose host is changed in the database, is no longer read on its old host, but on the new one."""
    sensors = mongodb_database[databases.SENSORS.name]
    async with FakeScpiInstrument() as old, FakeScpiInstrument() as new:
        async with served_by(mongodb_database, monkeypatch, old, new) as (old_host, new_host):
            sensor = generic_document(host=old_host, interval=0.01)
            await insert(mongodb_database, sensor)
            await wait_until(lambda: "MEAS?" in old.commands)
            assert not new.commands

            await sensors.update_one({"_id": sensor.id}, {"$set": {"host": new_host}})
            await wait_until(lambda: "MEAS?" in new.commands)
            read_by_the_old_host = len(old.commands)
            await asyncio.sleep(0.1)
            assert len(old.commands) == read_by_the_old_host
            assert [(entry.uuid, entry.host) for entry in sensor_registry.sensors] == [(sensor.id, new_host)]


@pytest.mark.asyncio
async def test_a_changed_generic_sensor_is_replaced(mongodb_database, monkeypatch):
    """A new sensor with the new config replaces the old one, and the instrument is still read."""
    sensors = mongodb_database[databases.SENSORS.name]
    async with FakeScpiInstrument() as instrument:
        async with served_by(mongodb_database, monkeypatch, instrument) as (host,):
            sensor = generic_document(host=host, interval=0.01)
            await insert(mongodb_database, sensor)
            await wait_until(lambda: "MEAS?" in instrument.commands)

            await sensors.update_one({"_id": sensor.id}, {"$set": {"label": "New label"}})
            await wait_until(lambda: [entry.label for entry in sensor_registry.sensors] == ["New label"])
            instrument.commands.clear()
            await wait_until(lambda: "MEAS?" in instrument.commands)


@pytest.mark.asyncio
async def test_a_generic_sensor_is_only_read_while_its_config_is_valid(mongodb_database, monkeypatch, caplog):
    """
    A sensor with an invalid config has no driver. When the config is fixed in the database, the transport of its host
    creates the driver without a reconnect. When it becomes invalid again, the sensor is stopped.
    """
    sensors = mongodb_database[databases.SENSORS.name]
    async with FakeScpiInstrument() as instrument:
        async with served_by(mongodb_database, monkeypatch, instrument) as (host,):
            sensor = generic_document(host=host, interval=0.01)
            with caplog.at_level("ERROR"):
                await sensors.insert_one(sensor.model_dump(by_alias=True) | {"interval": "often"})
                await wait_until(lambda: f"The config {sensor.id} is invalid" in caplog.text)
            assert not instrument.commands

            await sensors.update_one({"_id": sensor.id}, {"$set": {"interval": 0.01}})
            await wait_until(lambda: "MEAS?" in instrument.commands)

            await sensors.update_one({"_id": sensor.id}, {"$set": {"interval": "often"}})
            await wait_until(lambda: not sensor_registry.sensors)


@pytest.mark.asyncio
async def test_a_host_is_only_served_while_its_config_is_valid(mongodb_database, monkeypatch, caplog):
    """
    A host, that is added with an invalid config, is served, once the config is fixed in the database. When it becomes
    invalid again, the host is stopped, until it is fixed.
    """
    hosts = mongodb_database[databases.HOSTS.name]
    async with FakeScpiInstrument() as instrument, databases.HostContext(mongodb_database) as context:
        stream_opened = notify_when_opened(context, monkeypatch)
        tasks = [
            asyncio.create_task(context.monitor_changes(timeout=0)),
            asyncio.create_task(managers.HostManager(node_id=None).run()),
        ]
        try:
            await asyncio.wait_for(stream_opened.wait(), TIMEOUT)
            host = host_document().model_copy(update={"hostname": "127.0.0.1", "port": instrument.port})
            invalid, valid = {"$set": {"port": "unknown"}}, {"$set": {"port": instrument.port}}
            with caplog.at_level("ERROR"):
                await hosts.insert_one(host.model_dump(by_alias=True) | invalid["$set"])
                await wait_until(lambda: f"Invalid configuration of host {host.id}" in caplog.text)
            assert not sensor_registry.hosts

            for _ in range(2):
                await hosts.update_one({"_id": host.id}, valid)
                await wait_until(lambda: [entry.connected for entry in sensor_registry.hosts] == [True])
                await hosts.update_one({"_id": host.id}, invalid)
                await wait_until(lambda: not sensor_registry.hosts)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
