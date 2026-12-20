"""Unit tests for migrate.py, that shows and changes the schema version of the configuration database by hand."""

from typing import Any
from unittest.mock import Mock

import mongomock
import pymongo.errors
import pytest
from mongomock_motor import AsyncMongoMockClient

import migrate
from tests.test_migrations import (
    ADD_LOCATION,
    RENAME_LABEL,
    TEST_MIGRATIONS,
    FakeClient,
    current_migration,
    gadgets,
    insert_gadget,
)


class Client(FakeClient):
    """A client of the in-memory database, that supports transactions."""

    def __init__(self) -> None:
        super().__init__()
        self.mock_client: AsyncMongoMockClient[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard")
        self.closed = False
        self.create_client = Mock(return_value=self)

    def __getitem__(self, name: str) -> Any:
        return self.mock_client[name]

    def close(self) -> None:
        """Close the connection"""
        self.closed = True


@pytest.fixture(autouse=True)
def mongomock_sessions():
    """Let mongomock ignore the sessions, that are passed to the queries of a migration."""
    mongomock.ignore_feature("session")
    yield
    mongomock.warn_on_feature("session")


@pytest.fixture(name="client")
def client_fixture(monkeypatch):
    """The client of the configuration database of the script. It uses the test migrations."""
    monkeypatch.setenv("CONFIG_DATABASE_HOST", "mongodb://kraken:secret@db.example")
    monkeypatch.setenv("CONFIG_DATABASE_NAME", "lab_config")
    client = Client()
    monkeypatch.setattr(migrate.motor.motor_asyncio, "AsyncIOMotorClient", client.create_client)
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", TEST_MIGRATIONS)
    return client


async def run(*argv: str) -> None:
    """Run the script with the arguments in the event loop of the test."""
    (settings,) = migrate.load_settings(migrate.DatabaseSettings)
    await migrate.run(migrate.parse_arguments(list(argv)), settings)


def test_the_status_shows_both_schema_versions(client, capsys):
    """`status` shows the migration of the database and the one of this version."""
    assert migrate.main(["status"]) == 0

    assert capsys.readouterr().out.splitlines() == [
        "The config database is at:  initial",
        f"This version of Kraken uses: {RENAME_LABEL}",
    ]
    assert client.closed
    kwargs = client.create_client.call_args.kwargs
    assert kwargs["host"] == "mongodb://kraken:secret@db.example"
    assert kwargs["uuidRepresentation"] == "standard"


@pytest.mark.asyncio
async def test_the_database_is_migrated_forward_and_back(client):
    """`forward` applies the migrations, `back` undoes those after the target, `back initial` all of them."""
    database = client["lab_config"]
    await insert_gadget(database)

    await run("forward")
    assert await current_migration(database) == RENAME_LABEL

    await run("back", ADD_LOCATION)
    assert await current_migration(database) == ADD_LOCATION

    await run("back", "initial")
    assert await current_migration(database) is None
    assert await gadgets(database) == [{"label": "Gadget 1"}]


def test_invalid_settings_are_reported(client, monkeypatch, caplog):
    """Without the settings of the database, the script reports them and fails."""
    monkeypatch.delenv("CONFIG_DATABASE_HOST")

    assert migrate.main(["status"]) == 1

    assert "CONFIG_DATABASE_HOST" in caplog.text
    client.create_client.assert_not_called()


def test_a_failed_migration_is_reported(client, caplog):
    """A target unknown to this version is reported without a traceback."""
    assert migrate.main(["back", "2026-01-01T000000Z_unknown"]) == 1

    assert "The migration 2026-01-01T000000Z_unknown is unknown" in caplog.text
    assert not any(record.exc_info for record in caplog.records)
    assert client.closed


def test_an_unreachable_database_is_reported(client, monkeypatch, caplog):
    """An error of the database is reported without a traceback."""

    def unreachable(*_args, **_kwargs):
        raise pymongo.errors.ServerSelectionTimeoutError("db.example:27017: [Errno 111] Connection refused")

    monkeypatch.setattr(migrate, "current_migration", unreachable)

    assert migrate.main(["status"]) == 1

    assert "Connection refused" in caplog.text
    assert not any(record.exc_info for record in caplog.records)
    assert client.closed
