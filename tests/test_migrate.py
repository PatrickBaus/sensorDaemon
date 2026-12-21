"""Unit tests for migrate.py, that shows and changes the schema version of the configuration database by hand."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pymongo
import pymongo.errors
import pytest
from pymongo import AsyncMongoClient

import migrate
from tests.test_migration_switch import ADD_COLOR, with_disabled_migration
from tests.test_migrations import (
    ADD_LOCATION,
    RENAME_LABEL,
    TEST_MIGRATIONS,
    current_migration,
    gadgets,
    insert_gadget,
    set_current_migration,
)


@pytest.fixture(name="client")
def client_fixture(mongodb_uri, monkeypatch):
    """
    The clients of the configuration database, that the script creates. They connect to the replica set of the tests,
    whatever host is configured, and use a database of the test, that is dropped afterwards. The script uses the test
    migrations.
    """
    name = f"kraken_test_{uuid4().hex}"
    monkeypatch.setenv("CONFIG_DATABASE_HOST", "mongodb://kraken:secret@db.example")
    monkeypatch.setenv("CONFIG_DATABASE_NAME", name)
    clients: list[AsyncMongoClient[dict[str, Any]]] = []

    def connect(*, host: str, **kwargs: Any) -> AsyncMongoClient[dict[str, Any]]:  # pylint: disable=unused-argument
        created: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(mongodb_uri, **kwargs)
        created.close = AsyncMock(wraps=created.close)  # type: ignore[method-assign]
        clients.append(created)
        return created

    create_client = Mock(side_effect=connect)
    monkeypatch.setattr(migrate, "AsyncMongoClient", create_client)
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", TEST_MIGRATIONS)
    yield SimpleNamespace(name=name, create_client=create_client, clients=clients)
    admin: pymongo.MongoClient[dict[str, Any]]
    with pymongo.MongoClient(mongodb_uri) as admin:
        admin.drop_database(name)


def closed(client) -> bool:
    """Return whether each client, that the script created, was closed."""
    return bool(client.clients) and all(created.close.await_count == 1 for created in client.clients)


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
    assert closed(client)
    kwargs = client.create_client.call_args.kwargs
    assert kwargs["host"] == "mongodb://kraken:secret@db.example"
    assert kwargs["uuidRepresentation"] == "standard"


@pytest.mark.asyncio
async def test_the_status_shows_the_pending_disabled_migrations(client, mongodb_client, monkeypatch, tmp_path, capsys):
    """`status` lists the disabled migrations, that are not applied, and this version uses the last enabled one."""
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", with_disabled_migration(tmp_path))

    await run("forward")
    await run("status")

    assert capsys.readouterr().out.splitlines() == [
        f"The config database is at:  {RENAME_LABEL}",
        f"This version of Kraken uses: {RENAME_LABEL}",
        f"Pending, not enabled yet:    {ADD_COLOR}",
    ]

    # A newer version enabled and applied it, so it is not pending
    await set_current_migration(mongodb_client[client.name], ADD_COLOR)
    await run("status")
    assert capsys.readouterr().out.splitlines() == [
        f"The config database is at:  {ADD_COLOR}",
        f"This version of Kraken uses: {RENAME_LABEL}",
    ]


@pytest.mark.asyncio
async def test_the_database_is_migrated_forward_and_back(client, mongodb_client):
    """`forward` applies the migrations, `back` undoes those after the target, `back initial` all of them."""
    database = mongodb_client[client.name]
    await insert_gadget(database)

    await run("forward")
    assert await current_migration(database) == RENAME_LABEL

    await run("back", ADD_LOCATION)
    assert await current_migration(database) == ADD_LOCATION

    await run("back", "initial")
    assert await current_migration(database) is None
    assert await gadgets(database) == [{"label": "Gadget 1"}]
    assert closed(client)


@pytest.mark.asyncio
async def test_a_dry_run_changes_nothing(client, mongodb_client, caplog):
    """`forward --dry-run` and `back --dry-run` only check the migrations and log the issues."""
    database = mongodb_client[client.name]
    await insert_gadget(database)

    with caplog.at_level("INFO"):
        await run("forward", "--dry-run")
    assert await current_migration(database) is None
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."

    await run("forward")
    caplog.clear()
    with caplog.at_level("INFO"):
        await run("back", "initial", "--dry-run")
    assert await current_migration(database) == RENAME_LABEL
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."
    assert closed(client)


@pytest.mark.usefixtures("client")
def test_a_migration_that_would_fail_in_a_dry_run_is_reported(monkeypatch, tmp_path, caplog):
    """A dry run, that finds an issue, is reported without a traceback and fails with exit code 1."""
    (tmp_path / "2026-01-01T000000Z_broken.py").write_text(
        "async def forward(database, session):\n    raise ValueError('duplicate topic')\n\n"
        "async def backward(database, session):\n    pass\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", tmp_path)

    assert migrate.main(["forward", "--dry-run"]) == 1

    assert (
        "Dry run: Migrating forward 2026-01-01T000000Z_broken would fail: ValueError('duplicate topic')" in caplog.text
    )
    assert not any(record.exc_info for record in caplog.records)


@pytest.mark.usefixtures("client")
def test_a_dry_run_checks_the_disabled_migrations(monkeypatch, tmp_path, caplog):
    """`forward --dry-run` checks the disabled migrations as well and fails with exit code 1, if one would fail."""
    path = with_disabled_migration(tmp_path)  # There is no gadget with a name
    monkeypatch.setattr(migrate, "MIGRATIONS_PATH", path)

    with caplog.at_level("INFO"):
        assert migrate.main(["forward", "--dry-run"]) == 1

    assert f"Dry run: The migrations {ADD_COLOR} are not enabled in this version of Kraken" in caplog.text
    assert f"Dry run: Migrating forward {ADD_COLOR} would fail: ValueError('no gadget with a name')" in caplog.text
    # Kraken itself only logs the issue
    caplog.clear()
    assert migrate.main(["forward"]) == 0
    assert f"Dry run: Migrating forward {ADD_COLOR} would fail" in caplog.text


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
    assert closed(client)


def test_an_unreachable_database_is_reported(client, monkeypatch, caplog):
    """An error of the database is reported without a traceback."""

    def unreachable(*_args, **_kwargs):
        raise pymongo.errors.ServerSelectionTimeoutError("db.example:27017: [Errno 111] Connection refused")

    monkeypatch.setattr(migrate, "current_migration", unreachable)

    assert migrate.main(["status"]) == 1

    assert "Connection refused" in caplog.text
    assert not any(record.exc_info for record in caplog.records)
    assert closed(client)
