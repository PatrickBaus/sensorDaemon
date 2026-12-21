"""Unit tests for the migrations, that are shipped disabled: Kraken only checks them with a dry run."""

from pathlib import Path
from typing import Any, cast

import pymongo.errors
import pytest

from database.migrations import (
    LOCK_COLLECTION,
    disabled_migrations,
    latest_migration,
    load_migrations,
    migrate,
    migrate_back,
    watch_schema,
)
from errors import MigrationError, SchemaChangedError
from tests.test_migrations import (
    ADD_LOCATION,
    AFTER_STEPS,
    OWNER,
    RENAME_LABEL,
    TEST_MIGRATIONS,
    FakeLogDatabase,
    StopWatching,
    current_migration,
    gadgets,
    insert_gadget,
    migration_applied,
    migrations_applied,
    migrations_directory,
    nothing_was_changed,
    set_current_migration,
    steps,
    write_migration,
)


@pytest.fixture(name="database")
def database_fixture(mongodb_database):
    """An empty configuration database on the MongoDB replica set of the tests."""
    return mongodb_database


@pytest.fixture(name="client")
def client_fixture(mongodb_client):
    """The client of the database. It supports transactions, because it is connected to a replica set."""
    return mongodb_client


# A migration shipped disabled. It needs the field `name` of the enabled migration RENAME_LABEL before it, and adds a
# color to the gadgets.
ADD_COLOR = "2026-01-03T000000Z_add_color"
DISABLED_ADD_COLOR = """
ENABLED = False

async def forward(database, session):
    if await database.Gadget.count_documents({"name": {"$exists": True}}, session=session) == 0:
        raise ValueError("no gadget with a name")
    await database.Gadget.update_many({}, {"$set": {"color": "green"}}, session=session)

async def backward(database, session):
    await database.Gadget.update_many({}, {"$unset": {"color": ""}}, session=session)
"""
PENDING_WARNING = (
    f"Worker (MongoDB): The migrations {ADD_COLOR} are pending, but not enabled in this version of Kraken. The config"
    " database keeps its schema. Checking them with a dry run."
)


def with_disabled_migration(tmp_path: Path, body: str = DISABLED_ADD_COLOR) -> Path:
    """The test migrations followed by the disabled migration ADD_COLOR."""
    path = migrations_directory(tmp_path, ADD_LOCATION, RENAME_LABEL)
    write_migration(path, ADD_COLOR, body)
    return path


def enable(path: Path, name: str) -> None:
    """Enable a disabled migration, like a later version of Kraken does."""
    module = path / f"{name}.py"
    module.write_text(module.read_text(encoding="utf-8").replace("ENABLED = False", ""), encoding="utf-8")


@pytest.mark.asyncio
async def test_a_disabled_migration_is_only_checked(client, database, tmp_path, caplog):
    """
    The enabled migrations are applied. The disabled one is not applied, but checked with a dry run on top of them, and
    the steps after its transaction are not run.
    """
    await insert_gadget(database)
    path = with_disabled_migration(tmp_path, DISABLED_ADD_COLOR + AFTER_STEPS)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=path)

    assert await gadgets(database) == [{"location": "lab", "name": "Gadget 1"}]
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert not await steps(database)
    assert await database[LOCK_COLLECTION].count_documents({}) == 0
    assert ("WARNING", PENDING_WARNING) in [(record.levelname, record.getMessage()) for record in caplog.records]
    assert caplog.messages[-4:] == [
        PENDING_WARNING,
        f"Dry run: Migrating the config database forward: {ADD_COLOR}.",
        f"Dry run: The steps of {ADD_COLOR} after its transaction are not run, e.g. dropping collections.",
        "Dry run: The migrations would succeed. Nothing was changed.",
    ]

    # It is checked again, each time Kraken connects, even if the database is up to date
    caplog.clear()
    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=path)
    assert caplog.messages[0] == PENDING_WARNING
    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]


@pytest.mark.asyncio
async def test_a_failing_disabled_migration_is_logged_and_kraken_continues(client, database, tmp_path, caplog):
    """A disabled migration, that would fail, does not stop Kraken. It keeps the schema of the enabled migrations."""
    path = with_disabled_migration(tmp_path, "ENABLED = False\n" + "async def forward(database, session):\n    1 / 0\n")

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=path)

    assert await migrations_applied(database) == [(ADD_LOCATION, "forward"), (RENAME_LABEL, "forward")]
    assert caplog.records[-1].levelname == "ERROR"
    assert caplog.messages[-1] == (
        f"Worker (MongoDB): Dry run: Migrating forward {ADD_COLOR} would fail: ZeroDivisionError('division by zero')."
        " Nothing was changed. The migration is not enabled yet, so Kraken keeps running with the current schema. Fix"
        " the issues before enabling it."
    )
    assert not any(record.exc_info for record in caplog.records)


@pytest.mark.asyncio
async def test_a_connection_loss_while_checking_a_disabled_migration_is_raised(client, database, tmp_path):
    """Kraken reconnects and migrates again, like after a connection loss during a migration."""
    path = with_disabled_migration(
        tmp_path,
        "ENABLED = False\nimport pymongo.errors\n"
        "async def forward(database, session):\n    raise pymongo.errors.AutoReconnect('lost')\n",
    )

    with pytest.raises(pymongo.errors.AutoReconnect):
        await migrate(client, database, owner=OWNER, path=path)

    # The enabled migrations were applied before
    assert await current_migration(database) == RENAME_LABEL


@pytest.mark.asyncio
async def test_an_enabled_migration_is_applied_later(client, database, tmp_path):
    """A later version enables the migration, and Kraken applies it, when it connects."""
    await insert_gadget(database)
    path = with_disabled_migration(tmp_path)
    await migrate(client, database, owner=OWNER, path=path)

    enable(path, ADD_COLOR)
    await migrate(client, database, owner=OWNER, path=path)

    assert await gadgets(database) == [{"location": "lab", "name": "Gadget 1", "color": "green"}]
    assert await current_migration(database) == ADD_COLOR
    assert latest_migration(path) == ADD_COLOR


@pytest.mark.asyncio
async def test_a_dry_run_checks_the_disabled_migrations_as_well(client, database, tmp_path, caplog):
    """`migrate.py forward --dry-run` checks the new enabled migrations and the disabled ones on top of them."""
    await insert_gadget(database)
    path = with_disabled_migration(tmp_path)

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=path, dry_run=True)

    await nothing_was_changed(database)
    assert caplog.messages == [
        f"Dry run: The migrations {ADD_COLOR} are not enabled in this version of Kraken. They are checked as well.",
        f"Dry run: Migrating the config database forward: {ADD_LOCATION}.",
        f"Dry run: Migrating the config database forward: {RENAME_LABEL}.",
        f"Dry run: Migrating the config database forward: {ADD_COLOR}.",
        "Dry run: The migrations would succeed. Nothing was changed.",
    ]


@pytest.mark.asyncio
async def test_a_dry_run_reports_a_failing_disabled_migration(client, database, tmp_path):
    """Unlike Kraken, a dry run by hand fails, if a disabled migration would fail."""
    path = with_disabled_migration(tmp_path)  # There is no gadget with a name
    await migrate(client, database, owner=OWNER, path=path)

    with pytest.raises(MigrationError, match=f"^Dry run: Migrating forward {ADD_COLOR} would fail: ValueError"):
        await migrate(client, database, owner=OWNER, path=path, dry_run=True)


@pytest.mark.asyncio
async def test_a_database_at_a_disabled_migration_is_refused(client, database, tmp_path):
    """
    A database at a migration, that is disabled in this version, was migrated by a newer version, that enabled it. This
    version cannot read its schema, like the one of an unknown migration, and does not undo it.
    """
    path = with_disabled_migration(tmp_path)
    await set_current_migration(database, ADD_COLOR)

    with pytest.raises(MigrationError, match=f"migrated to {ADD_COLOR}, which is not enabled in this version"):
        await migrate(client, database, owner=OWNER, path=path)
    with pytest.raises(MigrationError, match=f"migrated to {ADD_COLOR}, which is not enabled in this version"):
        await migrate(client, database, owner=OWNER, path=path, dry_run=True)
    with pytest.raises(MigrationError, match=f"migrated to {ADD_COLOR}, which is not enabled in this version"):
        await migrate_back(client, database, owner=OWNER, target=None, path=path)

    assert await current_migration(database) == ADD_COLOR


@pytest.mark.asyncio
async def test_the_enabled_migrations_are_rolled_back(client, database, tmp_path):
    """migrate_back() undoes the enabled migrations. A disabled one is not a target, because it is never applied."""
    path = with_disabled_migration(tmp_path)
    await insert_gadget(database)
    await migrate(client, database, owner=OWNER, path=path)

    with pytest.raises(MigrationError, match=f"^The migration {ADD_COLOR} is not enabled in this version of Kraken"):
        await migrate_back(client, database, owner=OWNER, target=ADD_COLOR, path=path)
    await migrate_back(client, database, owner=OWNER, target=None, path=path)

    assert await gadgets(database) == [{"label": "Gadget 1"}]
    assert await current_migration(database) is None


def test_the_schema_version_is_the_last_enabled_migration(tmp_path):
    """Kraken keeps the schema of the last enabled migration, while a migration is disabled."""
    path = with_disabled_migration(tmp_path)
    write_migration(path, "2026-01-04T000000Z_add_size", "ENABLED = False\n")

    assert latest_migration(path) == RENAME_LABEL
    assert disabled_migrations(path) == [ADD_COLOR, "2026-01-04T000000Z_add_size"]
    assert not disabled_migrations(TEST_MIGRATIONS)


def test_without_enabled_migrations_there_is_no_schema_version(tmp_path):
    """A disabled first migration does not change the initial schema."""
    write_migration(tmp_path, ADD_COLOR, "ENABLED = False\n")
    assert latest_migration(tmp_path) is None


@pytest.mark.asyncio
async def test_a_disabled_migration_does_not_stop_kraken(database, tmp_path):
    """The schema watcher expects the last enabled migration, so a disabled one does not stop Kraken."""
    await set_current_migration(database, RENAME_LABEL)
    log = FakeLogDatabase(database, [[migration_applied(RENAME_LABEL)]])

    with pytest.raises(StopWatching):
        await watch_schema(cast(Any, log), timeout=5, path=with_disabled_migration(tmp_path))


@pytest.mark.asyncio
async def test_a_newer_version_enabling_the_migration_stops_kraken(database, tmp_path):
    """Another instance enabled and applied the migration. This one cannot read the schema."""
    await set_current_migration(database, RENAME_LABEL)
    log = FakeLogDatabase(database, [[migration_applied(ADD_COLOR)]])

    with pytest.raises(SchemaChangedError, match=f"migrated to {ADD_COLOR}, but this version.* uses {RENAME_LABEL}"):
        await watch_schema(cast(Any, log), timeout=5, path=with_disabled_migration(tmp_path))


def test_a_disabled_migration_must_not_be_followed_by_an_enabled_one(tmp_path):
    """The migrations are applied in order, so an enabled migration cannot be applied after a disabled one."""
    write_migration(tmp_path, "2026-01-01T000000Z_add_color", "ENABLED = False\n")
    write_migration(tmp_path, "2026-01-02T000000Z_add_size", "")

    with pytest.raises(
        MigrationError,
        match="^The migration 2026-01-02T000000Z_add_size is enabled, but the migration 2026-01-01T000000Z_add_color"
        " before it is disabled",
    ):
        load_migrations(tmp_path)


@pytest.mark.parametrize("value", ["'no'", "0", "1", "None"])
def test_enabled_must_be_a_bool(tmp_path, value):
    """A typo, e.g. ENABLED = 0 or 'False', is refused instead of being read as true or false."""
    write_migration(tmp_path, ADD_COLOR, f"ENABLED = {value}\n")

    with pytest.raises(MigrationError, match=f"^The migration {ADD_COLOR} sets ENABLED to {value}. It must be True or"):
        load_migrations(tmp_path)


def test_a_migration_is_enabled_by_default(tmp_path):
    """Only a migration, that sets ENABLED = False, is disabled."""
    write_migration(tmp_path, ADD_LOCATION, "")
    write_migration(tmp_path, RENAME_LABEL, "ENABLED = True\n")

    assert [migration.enabled for migration in load_migrations(tmp_path)] == [True, True]
