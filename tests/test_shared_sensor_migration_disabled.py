"""
Tests of this version of Kraken with the migration to the shared collection Sensor, which it ships disabled: it keeps
the old collections, but checks the migration with a dry run at each start and logs the result.
"""

from typing import Any

import pytest

import databases
from database.migrations import MIGRATIONS_PATH, current_migration, disabled_migrations, latest_migration
from tests.test_shared_sensor_migration import (
    MIGRATION,
    OLD_COLLECTIONS,
    bricklet,
    collections,
    documents,
    labnode,
    store,
    store_all,
)

PENDING = (
    f"Worker (MongoDB): The migrations {MIGRATION} are pending, but not enabled in this version of Kraken. The config"
    " database keeps its schema. Checking them with a dry run."
)


async def start_kraken(database) -> None:
    """Start the database worker of Kraken, which migrates the database at startup, and stop it again."""
    async with databases.MongoDb(database=database.name, host="mongodb://db.example:27017"):
        pass


async def old_collections(database) -> dict[str, list[dict[str, Any]]]:
    """The documents of the old sensor collections."""
    return {collection: await documents(database, collection) for collection in OLD_COLLECTIONS}


def test_the_migration_is_disabled():
    """This version keeps the schema before the migration, see `migrate.py status`."""
    assert latest_migration(MIGRATIONS_PATH) is None
    assert disabled_migrations(MIGRATIONS_PATH) == [MIGRATION]


@pytest.mark.asyncio
async def test_kraken_keeps_the_old_collections_and_logs_the_dry_run(daemon_database, caplog):
    """Kraken does not move the sensors, but logs, that the migration is pending and that it would succeed."""
    await store_all(daemon_database)
    before = await old_collections(daemon_database)

    with caplog.at_level("INFO", logger="database.migrations"):
        await start_kraken(daemon_database)

    assert await old_collections(daemon_database) == before
    assert await collections(daemon_database) == set(OLD_COLLECTIONS)
    assert await current_migration(daemon_database) is None
    assert await daemon_database.migrations_log.count_documents({}) == 0
    # Kraken went on and created the indexes of the old collections
    assert "uid_1" in await daemon_database.TinkerforgeSensor.index_information()
    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
        ("WARNING", PENDING),
        ("INFO", f"Dry run: Migrating the config database forward: {MIGRATION}."),
        ("INFO", f"Dry run: The steps of {MIGRATION} after its transaction are not run, e.g. dropping collections."),
        ("INFO", "Dry run: The migrations would succeed. Nothing was changed."),
    ]


@pytest.mark.asyncio
async def test_a_conflict_is_logged_and_kraken_keeps_running(daemon_database, caplog):
    """
    Two enabled sensors of different types, that share a topic, are allowed by the old schema, but not by the shared
    collection. Kraken logs the conflict, so that it can be fixed before the migration is enabled, and keeps running.
    """
    shared_topic = labnode()
    shared_topic["config"]["16"]["topic"] = "fictitious/coldbox/temperature"  # The topic of the bricklet
    await store(daemon_database, "TinkerforgeSensor", bricklet())
    await store(daemon_database, "LabnodeSensor", shared_topic)
    before = await old_collections(daemon_database)

    with caplog.at_level("WARNING", logger="database.migrations"):
        await start_kraken(daemon_database)

    assert await old_collections(daemon_database) == before
    assert "Sensor" not in await collections(daemon_database)
    assert await current_migration(daemon_database) is None
    assert "uid_1" in await daemon_database.LabnodeSensor.index_information()
    assert [record.levelname for record in caplog.records] == ["WARNING", "ERROR"]
    assert caplog.records[0].getMessage() == PENDING
    error = caplog.records[1].getMessage()
    assert error.startswith(f"Worker (MongoDB): Dry run: Migrating forward {MIGRATION} would fail: ")
    # The issues are listed one per line, not as the repr() of the error
    assert "\\n" not in error and "\n  - " in error
    assert (
        f"The enabled sensors 'Cold box humidity' ({bricklet()['_id']}) in TinkerforgeSensor, 'Laser current"
        f" controller' ({shared_topic['_id']}) in LabnodeSensor share the topic 'fictitious/coldbox/temperature'."
    ) in error
    assert error.endswith(
        "Nothing was changed. The migration is not enabled yet, so Kraken keeps running with the current schema. Fix"
        " the issues before enabling it."
    )
