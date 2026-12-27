"""Tests of the DatabaseManager with a database, that cannot be migrated."""

import pytest

import managers
from errors import MigrationError, SchemaChangedError


@pytest.mark.asyncio
async def test_a_failed_migration_is_retried_without_a_traceback(monkeypatch, caplog):
    """
    A database, that cannot be migrated, is migrated again, until it is fixed. The error tells what to fix, so it is
    logged once and without a traceback.
    """
    waits: list[float] = []

    class Database:
        """A database, whose migration fails twice with the same error. Its schema changes, once it is connected."""

        async def __aenter__(self):
            if len(waits) < 2:
                raise MigrationError("Fix the sensor config 7.")
            return self

        async def __aexit__(self, *_exc_info):
            return None

        async def watch_schema(self, timeout):  # pylint: disable=unused-argument
            """Stop the manager."""
            raise SchemaChangedError

    async def wait(delay):
        waits.append(delay)

    monkeypatch.setattr(managers, "MongoDb", lambda **kwargs: Database())
    monkeypatch.setattr(managers, "DATABASE_CONTEXTS", set())
    monkeypatch.setattr(managers.asyncio, "sleep", wait)

    with caplog.at_level("ERROR"), pytest.raises(SchemaChangedError):
        await managers.DatabaseManager(database="sensor_config", host="mongodb://localhost").run()

    assert waits == [5, 5]
    (record,) = [record for record in caplog.records if "Fix the sensor config 7." in record.getMessage()]
    assert record.exc_info is None
