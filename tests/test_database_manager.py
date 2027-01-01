"""Tests of the DatabaseManager with a database, that cannot be migrated."""

import asyncio

import pytest

import kraken_ethernet
import managers
from errors import MigrationError


@pytest.mark.asyncio
async def test_kraken_stops_if_the_migration_fails(monkeypatch, caplog):
    """
    A database, that cannot be migrated, stops Kraken. The migration is not tried again. The error tells what to fix, so
    it is logged once and without a traceback.
    """
    attempts = []

    class Database:
        """A database, whose migration fails."""

        async def __aenter__(self):
            attempts.append(self)
            raise MigrationError("Fix the sensor config 7.")

        async def __aexit__(self, *_exc_info):
            return None

    class Manager:  # pylint: disable=too-few-public-methods
        """Replaces the other managers."""

        async def run(self):
            """Run, until Kraken stops."""
            await asyncio.Event().wait()

    monkeypatch.delenv("NODE_ID", raising=False)
    monkeypatch.setenv("MQTT_HOST", "broker.example")
    monkeypatch.setenv("CONFIG_DATABASE_HOST", "mongodb://kraken:secret@db.example")
    monkeypatch.setattr(managers, "MongoDb", lambda **kwargs: Database())
    monkeypatch.setattr(kraken_ethernet, "MqttManager", lambda **kwargs: Manager())
    monkeypatch.setattr(kraken_ethernet, "HostManager", lambda **kwargs: Manager())

    with caplog.at_level("ERROR"):
        assert await asyncio.wait_for(kraken_ethernet.Kraken().run(), timeout=5) == 1

    assert len(attempts) == 1
    assert [(record.getMessage(), record.exc_info) for record in caplog.records] == [("Fix the sensor config 7.", None)]
