"""Unit tests for the schema migrations of the configuration database."""

import asyncio
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock
from uuid import UUID

import kraken_config_models as config_models
import pymongo
import pytest
from bson import Binary
from pymongo.asynchronous.collection import AsyncCollection

import databases
import managers
from database import migrations
from database.migrations import (
    LOCK_COLLECTION,
    LOG_COLLECTION,
    MigrationLock,
    latest_migration,
    load_migrations,
    migrate,
    migrate_back,
    migration_names,
    watch_schema,
)
from errors import MigrationError, SchemaChangedError
from tests.test_databases import offline_database

TEST_MIGRATIONS = Path(__file__).parent / "migrations"
ADD_LOCATION = "2026-01-01T000000Z_add_location"
RENAME_LABEL = "2026-01-02T000000Z_rename_label"
OWNER = "kraken-test/1"


@pytest.fixture(name="database")
def database_fixture(mongodb_database):
    """An empty configuration database on the MongoDB replica set of the tests."""
    return mongodb_database


@pytest.fixture(name="client")
def client_fixture(mongodb_client):
    """The client of the database. It supports transactions, because it is connected to a replica set."""
    return mongodb_client


def migrations_directory(tmp_path: Path, *names: str) -> Path:
    """Copy the test migrations with the given names to a directory of their own."""
    for name in names:
        shutil.copy(TEST_MIGRATIONS / f"{name}.py", tmp_path / f"{name}.py")
    return tmp_path


def write_migration(path: Path, name: str, body: str) -> None:
    """Write a migration module with empty migration functions, that the definitions in `body` may replace."""
    defaults = "async def forward(database, session):\n    pass\n\nasync def backward(database, session):\n    pass\n"
    (path / f"{name}.py").write_text(defaults + "\n" + body, encoding="utf-8")


async def current_migration(database) -> str | None:
    """Return the name of the last migration applied, as recorded in the migration log."""
    log = await database[LOG_COLLECTION].find_one({"is_current": True})
    return None if log is None else log["name"]


async def insert_gadget(database, label: str = "Gadget 1") -> None:
    """Insert a gadget in the schema before the test migrations."""
    await database.Gadget.insert_one(
        {"_id": Binary.from_uuid(UUID("00000000-0000-4000-8000-000000000001")), "label": label}
    )


async def gadgets(database) -> list[dict[str, Any]]:
    """Return the gadgets without their ids."""
    return await database.Gadget.find({}, {"_id": False}).to_list(None)


async def migrations_applied(database) -> list[tuple[str | None, str]]:
    """
    Return the migrations recorded in the log, and their direction, in the order they were applied or undone. The log
    entry of a migration is written in its transaction, so this is the list of the transactions, that were committed.
    """
    log = await database[LOG_COLLECTION].find({}, {"_id": False}).sort("_id").to_list(None)
    return [(entry["name"], entry["direction"]) for entry in log]


@pytest.mark.asyncio
async def test_the_migrations_are_applied_in_order(client, database, caplog):
    """Each migration runs in a transaction of its own and the last one applied is recorded."""
    await insert_gadget(database)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    assert await gadgets(database) == [{"location": "lab", "name": "Gadget 1"}]
    assert await current_migration(database) == RENAME_LABEL
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert f"Migrating the config database forward: {ADD_LOCATION}" in caplog.text
    assert (
        f"Migrated the config database to {RENAME_LABEL}. Applied the migrations:\n"
        f"  - {ADD_LOCATION}\n  - {RENAME_LABEL}" in caplog.text
    )
    assert await database[LOCK_COLLECTION].count_documents({}) == 0  # The lock was released


@pytest.mark.asyncio
async def test_each_migration_is_logged(client, database):
    """The log keeps an entry for each migration applied, only the last one is the current one."""
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    log = await database[LOG_COLLECTION].find({}, {"_id": False}).sort("_id").to_list(None)
    assert [(entry["name"], entry["is_current"], entry["direction"]) for entry in log] == [
        (ADD_LOCATION, False, "forward"),
        (RENAME_LABEL, True, "forward"),
    ]
    assert all(isinstance(entry["applied_at"], datetime) for entry in log)


@pytest.mark.asyncio
async def test_only_the_new_migrations_are_applied(client, database, tmp_path):
    """A database, that is up to date, is not changed. New migrations are applied on top of the old ones."""
    path = migrations_directory(tmp_path, ADD_LOCATION)
    await migrate(client, database, owner=OWNER, path=path)
    await migrate(client, database, owner=OWNER, path=path)
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward")]
    # The gadget was added after the first migration
    await database.Gadget.insert_one(
        {"_id": Binary.from_uuid(UUID("00000000-0000-4000-8000-000000000002")), "label": "Gadget 2", "location": "lab"}
    )

    await migrate(client, database, owner=OWNER, path=migrations_directory(tmp_path, RENAME_LABEL))

    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert await database.Gadget.find_one({"name": "Gadget 2"}) is not None
    assert await current_migration(database) == RENAME_LABEL


@pytest.mark.asyncio
async def test_a_database_without_migrations_is_up_to_date(client, database, tmp_path, caplog):
    """Without any migration, nothing is changed."""
    with caplog.at_level("DEBUG"):
        await migrate(client, database, owner=OWNER, path=tmp_path)

    assert not await migrations_applied(database)
    assert await current_migration(database) is None
    assert "The config database is up to date" in caplog.text


@pytest.mark.asyncio
async def test_a_database_migrated_by_a_newer_version_is_refused(client, database, tmp_path):
    """If the database was migrated further than this version knows, the migrations are not applied again."""
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    with pytest.raises(MigrationError, match=f"migrated to {RENAME_LABEL}, which is unknown"):
        await migrate(client, database, owner=OWNER, path=migrations_directory(tmp_path, ADD_LOCATION))

    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert await current_migration(database) == RENAME_LABEL
    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_a_failed_migration_is_not_recorded(client, database, tmp_path):
    """A failed migration is aborted and reported. The migrations before it stay applied."""
    path = migrations_directory(tmp_path, ADD_LOCATION)
    write_migration(
        path, "2026-01-03T000000Z_broken", "async def forward(database, session):\n    raise ValueError('x')\n"
    )

    with pytest.raises(MigrationError, match="Cannot migrate forward 2026-01-03T000000Z_broken: ValueError"):
        await migrate(client, database, owner=OWNER, path=path)

    assert await migrations_applied(database) == [(ADD_LOCATION, "forward")]
    assert await current_migration(database) == ADD_LOCATION
    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_a_connection_loss_while_migrating_is_raised(client, database, tmp_path):
    """A connection loss is not a failed migration. The caller reconnects and migrates again."""
    write_migration(
        tmp_path,
        "2026-01-01T000000Z_lost",
        "import pymongo.errors\n"
        "async def forward(database, session):\n"
        "    raise pymongo.errors.AutoReconnect('lost')\n",
    )

    with pytest.raises(pymongo.errors.AutoReconnect):
        await migrate(client, database, owner=OWNER, path=tmp_path)

    assert await current_migration(database) is None


# The steps of a migration outside of its transaction. They append the name of the step to the collection Steps.
AFTER_STEPS = """
async def after_forward(database):
    await database.Steps.insert_one({"step": "after_forward"})

async def after_backward(database):
    await database.Steps.insert_one({"step": "after_backward"})
"""


async def steps(database) -> list[str]:
    """Return the steps run outside of the transactions, see AFTER_STEPS."""
    return [step["step"] async for step in database.Steps.find({})]


@pytest.mark.asyncio
async def test_the_steps_after_the_transaction_are_run_after_the_commit(client, database, tmp_path):
    """after_forward() runs after the transaction, e.g. to drop a collection, which cannot be done in a transaction."""
    write_migration(tmp_path, "2026-01-01T000000Z_drop", AFTER_STEPS)

    await migrate(client, database, owner=OWNER, path=tmp_path)

    assert await migrations_applied(database) == [("2026-01-01T000000Z_drop", "forward")]
    assert await steps(database) == ["after_forward"]


@pytest.mark.asyncio
async def test_the_steps_after_the_transaction_are_not_run_if_it_fails(client, database, tmp_path):
    """A failed migration is not finished."""
    write_migration(
        tmp_path,
        "2026-01-01T000000Z_drop",
        AFTER_STEPS + "async def forward(database, session):\n    raise ValueError()\n",
    )

    with pytest.raises(MigrationError):
        await migrate(client, database, owner=OWNER, path=tmp_path)

    assert not await steps(database)


@pytest.mark.asyncio
async def test_the_steps_after_the_transaction_are_run_again(client, database, tmp_path):
    """
    If Kraken crashed between the commit and the end of after_forward(), the step is run again, the next time the
    database is migrated, even if it is up to date. The steps must therefore be safe to run again.
    """
    write_migration(tmp_path, "2026-01-01T000000Z_drop", AFTER_STEPS)
    await migrate(client, database, owner=OWNER, path=tmp_path)

    await migrate(client, database, owner=OWNER, path=tmp_path)

    assert await migrations_applied(database) == [("2026-01-01T000000Z_drop", "forward")]
    assert await steps(database) == ["after_forward", "after_forward"]


@pytest.mark.asyncio
async def test_a_failing_step_after_the_transaction_is_reported(client, database, tmp_path):
    """The migration is recorded, but the error is reported and the step is run again the next time."""
    write_migration(
        tmp_path, "2026-01-01T000000Z_drop", "async def after_forward(database):\n    raise ValueError('x')\n"
    )

    with pytest.raises(MigrationError, match="Cannot migrate forward 2026-01-01T000000Z_drop: ValueError"):
        await migrate(client, database, owner=OWNER, path=tmp_path)

    assert await current_migration(database) == "2026-01-01T000000Z_drop"


@pytest.mark.asyncio
async def test_the_migrations_are_rolled_back_in_reverse_order(client, database, caplog):
    """migrate_back() undoes the migrations after the target, the last one first, each in a transaction."""
    await insert_gadget(database)
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    with caplog.at_level("INFO"):
        await migrate_back(client, database, owner=OWNER, target=ADD_LOCATION, path=TEST_MIGRATIONS)
    assert await gadgets(database) == [{"label": "Gadget 1", "location": "lab"}]
    assert await current_migration(database) == ADD_LOCATION
    assert f"Migrating the config database backward: {RENAME_LABEL}" in caplog.text
    assert f"The config database is at {ADD_LOCATION}. Undid the migrations:\n  - {RENAME_LABEL}" in caplog.text

    await migrate_back(client, database, owner=OWNER, target=None, path=TEST_MIGRATIONS)
    assert await gadgets(database) == [{"label": "Gadget 1"}]
    assert await current_migration(database) is None
    rolled_back = [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward"), (ADD_LOCATION, "backward"), (None, "backward")]
    assert await migrations_applied(database) == rolled_back
    log = await database[LOG_COLLECTION].find({"is_current": True}, {"_id": False}).to_list(None)
    assert [(entry["name"], entry["direction"]) for entry in log] == [(None, "backward")]
    assert await database[LOCK_COLLECTION].count_documents({}) == 0

    # A database at the target is not changed
    caplog.clear()
    with caplog.at_level("INFO"):
        await migrate_back(client, database, owner=OWNER, target=None, path=TEST_MIGRATIONS)
    assert await migrations_applied(database) == rolled_back
    assert "The config database is at the initial schema." in caplog.text
    assert "Undid" not in caplog.text


@pytest.mark.asyncio
async def test_a_rolled_back_migration_is_applied_again(client, database):
    """After migrating back, Kraken migrates the database forward again, when it connects."""
    await insert_gadget(database)
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)
    await migrate_back(client, database, owner=OWNER, target=None, path=TEST_MIGRATIONS)

    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    assert await gadgets(database) == [{"location": "lab", "name": "Gadget 1"}]
    assert await current_migration(database) == RENAME_LABEL


@pytest.mark.asyncio
async def test_the_steps_after_the_rollback_are_run_after_the_commit(client, database, tmp_path):
    """after_backward() runs after the transaction of backward()."""
    write_migration(tmp_path, "2026-01-01T000000Z_drop", AFTER_STEPS)
    await migrate(client, database, owner=OWNER, path=tmp_path)

    await migrate_back(client, database, owner=OWNER, target=None, path=tmp_path)

    assert await steps(database) == ["after_forward", "after_backward"]


@pytest.mark.asyncio
async def test_a_failed_rollback_is_not_recorded(client, database, tmp_path):
    """A rollback, that fails, is aborted and reported. The database stays at its migration."""
    write_migration(
        tmp_path, "2026-01-01T000000Z_stuck", "async def backward(database, session):\n    raise ValueError()\n"
    )
    await migrate(client, database, owner=OWNER, path=tmp_path)

    with pytest.raises(MigrationError, match="Cannot migrate backward 2026-01-01T000000Z_stuck: ValueError"):
        await migrate_back(client, database, owner=OWNER, target=None, path=tmp_path)

    assert await current_migration(database) == "2026-01-01T000000Z_stuck"


@pytest.mark.asyncio
async def test_an_unknown_target_is_refused(client, database):
    """The target of a rollback must be a migration of this version."""
    with pytest.raises(MigrationError, match="The migration 2026-01-01T000000Z_unknown is unknown"):
        await migrate_back(client, database, owner=OWNER, target="2026-01-01T000000Z_unknown", path=TEST_MIGRATIONS)


@pytest.mark.asyncio
async def test_a_rollback_to_a_newer_migration_is_refused(client, database):
    """migrate_back() does not migrate forward."""
    with pytest.raises(MigrationError, match=f"at the initial schema, which is older than {ADD_LOCATION}"):
        await migrate_back(client, database, owner=OWNER, target=ADD_LOCATION, path=TEST_MIGRATIONS)
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)
    await migrate_back(client, database, owner=OWNER, target=ADD_LOCATION, path=TEST_MIGRATIONS)

    with pytest.raises(MigrationError, match=f"at {ADD_LOCATION}, which is older than {RENAME_LABEL}"):
        await migrate_back(client, database, owner=OWNER, target=RENAME_LABEL, path=TEST_MIGRATIONS)


# A migration, that depends on the changes of the one before it
NEEDS_LOCATION = """
async def forward(database, session):
    if await database.Gadget.count_documents({"location": "lab"}, session=session) == 0:
        raise ValueError("no gadget in the lab")
"""


async def nothing_was_changed(database) -> None:
    """Check, that a dry run left the database unchanged: the gadget, the log, the lock and the steps."""
    assert await gadgets(database) == [{"label": "Gadget 1"}]
    assert not await migrations_applied(database)
    assert await database[LOCK_COLLECTION].count_documents({}) == 0
    assert not await steps(database)


@pytest.mark.asyncio
async def test_a_dry_run_changes_nothing(client, database, caplog):
    """A dry run applies the migrations in a transaction, that is aborted, and does not record them."""
    await insert_gadget(database)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS, dry_run=True)

    await nothing_was_changed(database)
    assert f"Dry run: Migrating the config database forward: {ADD_LOCATION}." in caplog.messages
    assert f"Dry run: Migrating the config database forward: {RENAME_LABEL}." in caplog.messages
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."


@pytest.mark.asyncio
async def test_a_dry_run_runs_the_migrations_on_top_of_each_other(client, database, tmp_path):
    """The later migrations of a dry run see the changes of the earlier ones, like in a real run."""
    await insert_gadget(database)
    path = migrations_directory(tmp_path, ADD_LOCATION)
    write_migration(path, "2026-01-03T000000Z_needs_location", NEEDS_LOCATION)

    await migrate(client, database, owner=OWNER, path=path, dry_run=True)

    await nothing_was_changed(database)


@pytest.mark.asyncio
async def test_a_dry_run_reports_a_failing_migration(client, database, tmp_path):
    """A migration, that would fail, is reported. The changes of the migrations before it are undone as well."""
    await insert_gadget(database)
    path = migrations_directory(tmp_path, ADD_LOCATION)
    write_migration(
        path, "2026-01-03T000000Z_broken", "async def forward(database, session):\n    raise ValueError('x')\n"
    )

    with pytest.raises(
        MigrationError,
        match=r"^Dry run: Migrating forward 2026-01-03T000000Z_broken would fail: ValueError\('x'\)\. "
        r"Nothing was changed\.$",
    ):
        await migrate(client, database, owner=OWNER, path=path, dry_run=True)

    await nothing_was_changed(database)


@pytest.mark.asyncio
async def test_a_dry_run_lists_the_issues_of_a_migration(client, database, tmp_path):
    """The issues, that a migration lists in its MigrationError, keep their lines, followed by a line of their own."""
    write_migration(
        tmp_path,
        "2026-01-01T000000Z_refused",
        "from errors import MigrationError\n"
        "async def forward(database, session):\n"
        "    raise MigrationError('Fix the gadgets:\\n  - Gadget 1 has no label.\\n  - Gadget 2 has no label.')\n",
    )

    with pytest.raises(MigrationError) as error:
        await migrate(client, database, owner=OWNER, path=tmp_path, dry_run=True)

    assert str(error.value) == (
        "Dry run: Migrating forward 2026-01-01T000000Z_refused would fail: Fix the gadgets:\n"
        "  - Gadget 1 has no label.\n"
        "  - Gadget 2 has no label.\n"
        "Nothing was changed."
    )


@pytest.mark.asyncio
async def test_a_dry_run_does_not_run_the_steps_after_the_transaction(client, database, tmp_path, caplog):
    """The steps after the commit cannot be undone, so a dry run only says, that they are not run."""
    await insert_gadget(database)
    write_migration(tmp_path, "2026-01-01T000000Z_drop", AFTER_STEPS)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=tmp_path, dry_run=True)

    await nothing_was_changed(database)
    assert (
        "Dry run: The steps of 2026-01-01T000000Z_drop after its transaction are not run, e.g. dropping collections."
        in caplog.messages
    )


@pytest.mark.asyncio
async def test_a_dry_run_of_a_database_that_is_up_to_date(client, database, caplog):
    """There is nothing to check."""
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS, dry_run=True)

    assert caplog.messages[-1] == "Dry run: The config database is up to date."


@pytest.mark.asyncio
async def test_a_dry_run_does_not_take_the_lock(client, database):
    """A dry run changes nothing, so it does not wait for another instance, that migrates the database."""
    await insert_gadget(database)
    await hold_lock(database)

    await asyncio.wait_for(migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS, dry_run=True), timeout=10)

    assert (await database[LOCK_COLLECTION].find_one({}))["owner"] == "other"


@pytest.mark.asyncio
async def test_a_connection_loss_during_a_dry_run_is_raised(client, database, tmp_path):
    """A lost connection is not a migration, that would fail."""
    write_migration(
        tmp_path,
        "2026-01-01T000000Z_lost",
        "import pymongo.errors\n"
        "async def forward(database, session):\n"
        "    raise pymongo.errors.AutoReconnect('lost')\n",
    )

    with pytest.raises(pymongo.errors.AutoReconnect):
        await migrate(client, database, owner=OWNER, path=tmp_path, dry_run=True)


@pytest.mark.asyncio
async def test_a_dry_run_of_a_rollback_changes_nothing(client, database, caplog):
    """A rollback can be checked as well. It undoes the migrations in a transaction, that is aborted."""
    await insert_gadget(database)
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    with caplog.at_level("INFO"):
        await migrate_back(client, database, owner=OWNER, target=None, path=TEST_MIGRATIONS, dry_run=True)

    assert await gadgets(database) == [{"location": "lab", "name": "Gadget 1"}]
    assert await current_migration(database) == RENAME_LABEL
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert f"Dry run: Migrating the config database backward: {RENAME_LABEL}." in caplog.messages
    assert caplog.messages[-1] == "Dry run: The migrations would succeed. Nothing was changed."


@pytest.mark.asyncio
async def test_a_dry_run_reports_a_failing_rollback(client, database, tmp_path):
    """A rollback, that would fail, is reported, and nothing is changed."""
    write_migration(
        tmp_path, "2026-01-01T000000Z_stuck", "async def backward(database, session):\n    raise ValueError()\n"
    )
    await migrate(client, database, owner=OWNER, path=tmp_path)

    with pytest.raises(MigrationError, match="^Dry run: Migrating backward 2026-01-01T000000Z_stuck would fail"):
        await migrate_back(client, database, owner=OWNER, target=None, path=tmp_path, dry_run=True)

    assert await current_migration(database) == "2026-01-01T000000Z_stuck"


@pytest.mark.asyncio
async def test_a_dry_run_of_a_rollback_to_a_newer_migration_is_refused(client, database):
    """The checks of the target apply to a dry run as well."""
    with pytest.raises(MigrationError, match=f"at the initial schema, which is older than {ADD_LOCATION}"):
        await migrate_back(client, database, owner=OWNER, target=ADD_LOCATION, path=TEST_MIGRATIONS, dry_run=True)


def test_the_migrations_are_loaded_in_the_order_of_their_names(tmp_path):
    """The names start with the time they were written. Modules starting with an underscore are skipped."""
    for name in ("2026-01-02T000000Z_second", "2026-01-01T000000Z_first"):
        write_migration(tmp_path, name, AFTER_STEPS)
    (tmp_path / "_template.py").write_text("", encoding="utf-8")

    loaded = load_migrations(tmp_path)

    assert [migration.name for migration in loaded] == ["2026-01-01T000000Z_first", "2026-01-02T000000Z_second"]
    assert loaded[0].after_forward is not None and loaded[0].after_backward is not None


def test_the_steps_after_the_transaction_are_optional():
    """A migration, that only changes documents, needs no steps outside of its transaction."""
    add_location, _ = load_migrations(TEST_MIGRATIONS)
    assert add_location.after_forward is None and add_location.after_backward is None


@pytest.mark.parametrize(
    "name",
    [
        "add_location",
        "2026_add_location",
        "2026-01-01T120000Z",  # Without what it changes
        "20260101120000_add_location",  # The format of beanie
        "2026-01-01T12:00:00Z_add_location",  # Colons cannot be checked out on Windows
        "2026-01-01T120000_add_location",  # Not UTC
        "2026-13-01T120000Z_add_location",  # No such month
        "2026-01-01T246000Z_add_location",  # No such time
    ],
)
def test_a_migration_must_be_named_after_the_time_it_was_written(tmp_path, name):
    """Otherwise it would not be applied in the order it was written."""
    write_migration(tmp_path, name, "")

    with pytest.raises(MigrationError, match=f"The name of the migration {name}.py does not start with the time"):
        migration_names(tmp_path)


@pytest.mark.parametrize(
    "body,function",
    [
        ("forward = None\n", "forward"),
        ("def backward(database, session):\n    pass\n", "backward"),
        ("after_forward = 'drop'\n", "after_forward"),
    ],
)
def test_a_migration_must_define_coroutine_functions(tmp_path, body, function):
    """A migration, that does not define its functions as coroutine functions, is refused."""
    write_migration(tmp_path, "2026-01-01T000000Z_broken", body)

    with pytest.raises(
        MigrationError, match=f"2026-01-01T000000Z_broken does not define the coroutine function {function}"
    ):
        load_migrations(tmp_path)


def hold_lock(database, owner: str = "other", expires_in: timedelta = timedelta(hours=1)):
    """Let another instance hold the migration lock."""
    return database[LOCK_COLLECTION].insert_one(
        {"_id": MigrationLock.LOCK_ID, "owner": owner, "expires_at": datetime.now(timezone.utc) + expires_in}
    )


@pytest.mark.asyncio
async def test_the_migrations_wait_for_the_lock_of_another_instance(client, database, tmp_path, monkeypatch, caplog):
    """Only one instance migrates at a time. The others wait, then apply only what is left."""
    await insert_gadget(database)
    await hold_lock(database)

    async def other_instance_finishes(_interval):
        await migrate(client, database, owner="other", path=migrations_directory(tmp_path, ADD_LOCATION))

    sleep = AsyncMock(side_effect=other_instance_finishes)
    monkeypatch.setattr(migrations, "asyncio", SimpleNamespace(sleep=sleep))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    sleep.assert_awaited_once_with(1)
    # The other instance applied the first migration, only the second one was left
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert await current_migration(database) == RENAME_LABEL
    assert caplog.text.count("Waiting for another instance of Kraken") == 1


@pytest.mark.asyncio
async def test_the_waiting_is_logged_once(database, monkeypatch, caplog):
    """An instance waits until the lock is released and logs it only once."""
    await hold_lock(database)

    async def release_after_two_attempts(_interval):
        if sleep.await_count == 2:
            await database[LOCK_COLLECTION].delete_many({})

    sleep = AsyncMock(side_effect=release_after_two_attempts)
    monkeypatch.setattr(migrations, "asyncio", SimpleNamespace(sleep=sleep))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        async with MigrationLock(database, OWNER, retry_interval=0.5):
            assert (await database[LOCK_COLLECTION].find_one({}))["owner"] == OWNER

    assert sleep.await_count == 2
    assert caplog.text.count("Waiting for another instance of Kraken") == 1


@pytest.mark.asyncio
async def test_an_expired_lock_is_taken_over(database):
    """The lock of an instance, that crashed while migrating, expires."""
    await hold_lock(database, expires_in=timedelta(seconds=-1))

    async with MigrationLock(database, OWNER, lease=60) as lock:
        stored = await database[LOCK_COLLECTION].find_one({})
        assert stored["owner"] == OWNER
        assert await lock.renew()

    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_an_instance_takes_its_own_lock_again(database):
    """An instance, that lost the connection while holding the lock, does not wait for its own lease to expire."""
    await hold_lock(database, owner=OWNER)

    async with MigrationLock(database, OWNER):
        pass

    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("backward", [False, True])
async def test_the_migrations_stop_if_the_lock_is_lost(client, database, monkeypatch, backward):
    """If the lease expired and another instance took the lock, no further migration is applied or undone."""
    if backward:
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)
    applied = await migrations_applied(database)
    monkeypatch.setattr(migrations.MigrationLock, "renew", AsyncMock(side_effect=[True, False]))

    if backward:
        with pytest.raises(MigrationError, match=f"Lost the migration lock before migrating backward {RENAME_LABEL}"):
            await migrate_back(client, database, owner=OWNER, target=None, path=TEST_MIGRATIONS)
    else:
        with pytest.raises(MigrationError, match=f"Lost the migration lock before migrating forward {ADD_LOCATION}"):
            await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    assert await migrations_applied(database) == applied


@pytest.mark.asyncio
async def test_a_lock_that_cannot_be_released_expires(database, monkeypatch, caplog):
    """If the lock cannot be released, the error is logged and the lock expires on its own."""
    lock = MigrationLock(database, OWNER)
    await lock.__aenter__()  # pylint: disable=unnecessary-dunder-call
    monkeypatch.setattr(AsyncCollection, "delete_one", AsyncMock(side_effect=pymongo.errors.AutoReconnect("lost")))

    with caplog.at_level("WARNING"):
        await lock.__aexit__(None, None, None)

    assert "Cannot release the migration lock. It expires in 0:02:00" in caplog.text


@pytest.mark.asyncio
async def test_the_database_is_migrated_before_it_is_used(monkeypatch):
    """The daemon migrates the database before it creates the indexes and serves the configs."""
    calls = []
    database = offline_database(monkeypatch)
    database.migrate.side_effect = lambda *args, **kwargs: calls.append("migrate")
    database.create_indexes.side_effect = lambda *args, **kwargs: calls.append("create_indexes")

    async with databases.MongoDb(database="sensor_config", host="mongodb://db.example"):
        pass

    assert calls == ["migrate", "create_indexes"]
    (migrated_client, migrated_database), kwargs = database.migrate.call_args
    assert migrated_client is database.clients[0]
    assert migrated_database.name == "sensor_config"
    assert kwargs["owner"]


@pytest.mark.asyncio
async def test_the_name_of_the_database_is_configurable(monkeypatch):
    """The daemon migrates, indexes and watches the database of CONFIG_DATABASE_NAME."""
    offline = offline_database(monkeypatch)
    watch = AsyncMock()
    monkeypatch.setattr(databases, "watch_schema", watch)

    async with databases.MongoDb(database="lab_config", host="mongodb://db.example") as database:
        await database.watch_schema(timeout=5)

    assert offline.migrate.call_args.args[1].name == "lab_config"
    assert offline.create_indexes.call_args.args[0].name == "lab_config"
    assert watch.call_args.args[0].name == "lab_config"


@pytest.mark.asyncio
async def test_the_configs_are_not_served_if_the_migration_fails(monkeypatch):
    """A database, that cannot be migrated, is not used."""
    database = offline_database(monkeypatch)
    database.migrate.side_effect = MigrationError("broken")

    with pytest.raises(MigrationError):
        async with databases.MongoDb(database="sensor_config", host="mongodb://db.example"):
            pass

    database.create_indexes.assert_not_called()


@pytest.mark.asyncio
async def test_the_migration_log_is_not_a_config_collection(client, database):
    """The collections of the migrations are not watched or served like the configs."""
    await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)
    config_collections = {collection.name for collection in config_models.COLLECTIONS}
    assert LOG_COLLECTION not in config_collections
    assert LOCK_COLLECTION not in config_collections


# The schema watcher, that stops Kraken, when another instance migrates the database. The change streams are fakes, to
# control what they yield and when they fail. See tests/test_mongodb.py for the change stream of MongoDB.


class StopWatching(Exception):
    """Raised by the fake migration log, when the test has no more change streams to serve."""


class FakeLogStream:
    """A change stream of the migration log, that yields the given changes and then ends."""

    def __init__(self, changes: list[dict[str, Any]]) -> None:
        self.changes = changes

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc_info):
        return None

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.changes:
            raise StopAsyncIteration
        return self.changes.pop(0)


class FakeLogDatabase:
    """
    A database, whose migration log serves one change stream per item of `streams`. An item is either the list of
    changes of the stream or an exception raised when opening it. The log entries are stored in `database`.
    """

    def __init__(self, database, streams: list[Any]) -> None:
        self.database = database
        self.streams = streams
        self.pipelines: list[Any] = []

    def __getitem__(self, name: str):
        assert name == LOG_COLLECTION
        return self

    async def find_one(self, *args, **kwargs):
        """Query the migration log"""
        return await self.database[LOG_COLLECTION].find_one(*args, **kwargs)

    async def watch(self, pipeline) -> FakeLogStream:
        """Open a change stream"""
        self.pipelines.append(pipeline)
        if not self.streams:
            raise StopWatching()
        stream = self.streams.pop(0)
        if isinstance(stream, Exception):
            raise stream
        return FakeLogStream(stream)


def migration_applied(name: str | None) -> dict[str, Any]:
    """The change of the migration log, when a migration is marked as the current one."""
    return {"operationType": "insert", "fullDocument": {"name": name, "is_current": True}}


async def set_current_migration(database, name: str | None) -> None:
    """Record a migration as the last one applied."""
    await database[LOG_COLLECTION].update_many({}, {"$set": {"is_current": False}})
    await database[LOG_COLLECTION].insert_one({"name": name, "is_current": True})


def test_the_latest_migration_is_the_schema_version(tmp_path):
    """The last migration, in the order of the names, is the schema of this version. Templates are skipped."""
    assert latest_migration(TEST_MIGRATIONS) == RENAME_LABEL
    assert latest_migration(migrations_directory(tmp_path, ADD_LOCATION)) == ADD_LOCATION
    (tmp_path / "_template.py").write_text("")
    assert latest_migration(tmp_path) == ADD_LOCATION


def test_without_migrations_there_is_no_schema_version(tmp_path):
    """Without migrations, the database keeps its initial schema."""
    assert latest_migration(tmp_path) is None


@pytest.mark.asyncio
async def test_kraken_stops_if_another_instance_migrates_the_database(database, tmp_path):
    """A migration applied by a newer version of Kraken stops this one."""
    await set_current_migration(database, ADD_LOCATION)
    log = FakeLogDatabase(database, [[migration_applied(ADD_LOCATION), migration_applied(RENAME_LABEL)]])

    with pytest.raises(SchemaChangedError, match=f"migrated to {RENAME_LABEL}, but this version.* uses {ADD_LOCATION}"):
        await watch_schema(cast(Any, log), timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    # Only the migrations marked as the current one are watched
    assert log.pipelines == [[{"$match": {"operationType": "insert", "fullDocument.is_current": True}}]]


@pytest.mark.asyncio
async def test_a_migration_while_disconnected_stops_kraken(database, tmp_path, monkeypatch):
    """A migration applied while the connection was down is found, when the change stream is opened again."""
    sleep = AsyncMock()
    monkeypatch.setattr(migrations, "asyncio", SimpleNamespace(sleep=sleep))  # Not the one pymongo uses
    # The connection is lost, then another instance migrates the database
    log = FakeLogDatabase(database, [pymongo.errors.AutoReconnect("connection lost"), []])
    await set_current_migration(database, RENAME_LABEL)

    with pytest.raises(SchemaChangedError, match=f"migrated to {RENAME_LABEL}"):
        await watch_schema(cast(Any, log), timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    sleep.assert_awaited_once_with(5)


@pytest.mark.asyncio
async def test_kraken_keeps_running_while_the_schema_is_unchanged(database, tmp_path, monkeypatch):
    """The watcher reopens ended change streams and ignores the migration of this version."""
    await set_current_migration(database, ADD_LOCATION)
    monkeypatch.setattr(migrations, "asyncio", SimpleNamespace(sleep=AsyncMock()))  # Not the one pymongo uses
    log = FakeLogDatabase(database, [[], [migration_applied(ADD_LOCATION)], pymongo.errors.OperationFailure("x"), []])

    with pytest.raises(StopWatching):
        await watch_schema(cast(Any, log), timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    assert len(log.pipelines) == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("rolled_back", [False, True])
async def test_the_initial_schema_matches_a_version_without_migrations(database, tmp_path, rolled_back):
    """A database without migrations, or with all of them rolled back, has the schema of a version without any."""
    if rolled_back:
        await set_current_migration(database, None)
    log = FakeLogDatabase(database, [[]])

    with pytest.raises(StopWatching):
        await watch_schema(cast(Any, log), timeout=5, path=tmp_path)


@pytest.mark.asyncio
async def test_a_rollback_stops_kraken(database):
    """Kraken cannot read a database, that was migrated back to an older schema."""
    await set_current_migration(database, RENAME_LABEL)
    log = FakeLogDatabase(database, [[migration_applied(None)]])

    with pytest.raises(SchemaChangedError, match=f"migrated to the initial schema, but this version.* {RENAME_LABEL}"):
        await watch_schema(cast(Any, log), timeout=5, path=TEST_MIGRATIONS)


@pytest.mark.asyncio
async def test_the_daemon_watches_the_schema_of_its_database(monkeypatch):
    """The daemon watches the schema of the database it is connected to."""
    offline_database(monkeypatch)
    watch = AsyncMock()
    monkeypatch.setattr(databases, "watch_schema", watch)

    async with databases.MongoDb(database="sensor_config", host="mongodb://db.example") as database:
        await database.watch_schema(timeout=5)

    (watched_database,), kwargs = watch.call_args
    assert watched_database.name == "sensor_config"
    assert kwargs == {"timeout": 5}


@pytest.mark.asyncio
async def test_database_manager_stops_if_the_schema_changes(monkeypatch):
    """Kraken stops, when another instance migrated the database to a schema this version cannot read."""
    started = asyncio.Event()
    cancelled = asyncio.Event()

    class Context:
        """A database context whose worker runs until cancelled."""

        def __init__(self, database):
            assert database == "config database"

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc_info):
            return None

        async def monitor_changes(self, timeout):  # pylint: disable=unused-argument
            """Run until cancelled."""
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    class MigratedDatabase:
        """A database, that is migrated by another instance."""

        database = "config database"

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc_info):
            return None

        async def watch_schema(self, timeout):  # pylint: disable=unused-argument
            """Stop, once the configs are served."""
            await started.wait()
            raise SchemaChangedError("migrated")

    monkeypatch.setattr(managers, "MongoDb", lambda **kwargs: MigratedDatabase())
    monkeypatch.setattr(managers, "DATABASE_CONTEXTS", {Context})
    manager = managers.DatabaseManager(database="sensor_config", host="mongodb://localhost")

    with pytest.raises(SchemaChangedError):
        await asyncio.wait_for(manager.run(), timeout=5)

    assert cancelled.is_set()  # The workers serving the configs were stopped
