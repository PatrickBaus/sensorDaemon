"""
Tests against a real MongoDB replica set, of what mongomock cannot test: transactions, change streams, and the unique
indexes and errors of MongoDB. They are skipped without KRAKEN_TEST_MONGODB_URI, see tests/conftest.py.
"""

import asyncio
from typing import Any

import pymongo
import pytest

import databases
from database import migrations
from database.migrations import MigrationLock, migrate, watch_schema
from database.models import SensorHostModel
from errors import MigrationError, SchemaChangedError
from tests.test_migrations import (
    ADD_LOCATION,
    RENAME_LABEL,
    TEST_MIGRATIONS,
    current_migration,
    insert_gadget,
    migrations_directory,
)

# The longest a test waits for MongoDB, e.g. for a change. It is only reached, if a test fails.
TIMEOUT = 10  # in s
# A sensor host without its label
HOST = {"hostname": "192.0.2.1", "port": 1234, "pad": None, "driver": "generic_ethernet2", "reconnect_interval": 1}

# A migration, that changes the gadgets in its transaction and then fails
BROKEN_MIGRATION = """
from uuid import UUID

from beanie import free_fall_migration
from beanie.migrations.database import DBHandler
from bson import Binary


class Forward:
    @free_fall_migration(document_models=[])
    async def break_it(self, session):
        gadgets = DBHandler.get_db().Gadget
        await gadgets.update_many({}, {"$set": {"location": "moved"}}, session=session)
        await gadgets.insert_one(
            {"_id": Binary.from_uuid(UUID("00000000-0000-4000-8000-000000000002")), "label": "Gadget 2"},
            session=session,
        )
        raise ValueError("broken")
"""


async def connect_kraken(times: int = 1) -> None:
    """Connect the daemon to the database (see the fixture `mongodb`) and disconnect again."""
    for _ in range(times):
        async with databases.MongoDb(host="mongodb://db.example:27017"):
            pass


class IsolatedClient:  # pylint: disable=too-few-public-methods
    """
    A motor client, that serves the database of a test as the configuration database, so that the tests do not share
    the database `sensor_config`.
    """

    def __init__(self, client, database) -> None:
        self.__client = client
        self.sensor_config = database

    def __getattr__(self, name: str) -> Any:
        return getattr(self.__client, name)


@pytest.fixture(name="mongodb")
def mongodb_fixture(mongodb_client, mongodb_database, monkeypatch):
    """Connect the daemon (databases.MongoDb) to the database of the test."""
    client = IsolatedClient(mongodb_client, mongodb_database)
    monkeypatch.setattr(databases.motor.motor_asyncio, "AsyncIOMotorClient", lambda **_kwargs: client)
    return mongodb_database


@pytest.mark.asyncio
async def test_a_failed_migration_is_rolled_back(mongodb_client, mongodb_database, tmp_path):
    """The changes of a migration, that fails, are rolled back with its transaction. The migrations before it stay."""
    await insert_gadget(mongodb_database)
    path = migrations_directory(tmp_path, ADD_LOCATION)
    (path / "20260103000000_broken.py").write_text(BROKEN_MIGRATION, encoding="utf-8")

    with pytest.raises(MigrationError, match="Cannot apply the migration 20260103000000_broken.py: ValueError"):
        await migrate(mongodb_client, mongodb_database, owner="kraken-test/1", path=path)

    gadgets = await mongodb_database.Gadget.find({}, {"_id": False}).to_list(None)
    assert gadgets == [{"label": "Gadget 1", "location": "lab"}]
    assert await current_migration(mongodb_database) == ADD_LOCATION
    assert await mongodb_database[migrations.LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_a_migration_by_another_instance_is_seen_by_the_change_stream(
    mongodb_client, mongodb_database, tmp_path, monkeypatch
):
    """A running instance learns from its change stream, that a newer instance migrated the database, and stops."""
    path = migrations_directory(tmp_path, ADD_LOCATION)
    await migrate(mongodb_client, mongodb_database, owner="kraken-test/1", path=path)
    # The watcher checks the schema, once its change stream is open. Migrate the database after that, so that the
    # migration is only seen by the change stream.
    stream_opened = asyncio.Event()
    read_schema = migrations.current_migration

    async def checked_after_opening_the_stream(database):
        schema = await read_schema(database)
        stream_opened.set()
        return schema

    monkeypatch.setattr(migrations, "current_migration", checked_after_opening_the_stream)
    watcher = asyncio.create_task(watch_schema(mongodb_database, timeout=1, path=path))
    await asyncio.wait_for(stream_opened.wait(), TIMEOUT)
    assert not watcher.done()

    await migrate(mongodb_client, mongodb_database, owner="kraken-test/2", path=TEST_MIGRATIONS)

    with pytest.raises(SchemaChangedError, match=f"migrated to {RENAME_LABEL}, but this version.* uses {ADD_LOCATION}"):
        await asyncio.wait_for(watcher, TIMEOUT)


@pytest.mark.asyncio
async def test_only_one_instance_holds_the_migration_lock(mongodb_database):
    """MongoDB refuses the lock of a second instance (DuplicateKeyError of the upsert), until it is released."""
    async with MigrationLock(mongodb_database, "kraken-test/1"):
        assert not await MigrationLock(mongodb_database, "kraken-test/2").renew()
    assert await MigrationLock(mongodb_database, "kraken-test/2").renew()


@pytest.mark.asyncio
async def test_an_outdated_unique_index_is_replaced_by_the_partial_index(mongodb, caplog):
    """
    MongoDB does not create an index with the name of an existing one, that has other options. The unique index on
    (hostname, port) of all hosts, that older versions created, is replaced, and the new one only applies to the enabled
    hosts.
    """
    await mongodb.SensorHost.create_index([("hostname", 1), ("port", 1)], unique=True)

    with caplog.at_level("WARNING"):
        await connect_kraken(times=2)  # The second time, the index is up to date

    replaced = [message for message in caplog.messages if message.startswith("Worker (MongoDB): Replacing the index")]
    assert replaced == [
        "Worker (MongoDB): Replacing the index hostname_1_port_1 of the SensorHost collection by the unique index of"
        " the documents matching {'enabled': True}."
    ]
    index = (await mongodb.SensorHost.index_information())["hostname_1_port_1"]
    assert index["unique"] is True
    assert index["partialFilterExpression"] == {"enabled": True}
    host = HOST | {"label": "Host"}
    for enabled in (True, False, False):
        await SensorHostModel.model_validate(host | {"enabled": enabled}).insert()
    with pytest.raises(pymongo.errors.DuplicateKeyError):
        await SensorHostModel.model_validate(host | {"enabled": True}).insert()


@pytest.mark.asyncio
async def test_existing_duplicates_are_logged_and_the_indexes_skipped(mongodb, caplog):
    """MongoDB refuses to create a unique index over duplicates. They are logged and the configs are still served."""
    for label, enabled in (("Old", True), ("New", True), ("Disabled", False)):
        document = SensorHostModel.model_validate(HOST | {"label": label, "enabled": enabled}).model_dump(by_alias=True)
        await mongodb.SensorHost.insert_one(document)

    with caplog.at_level("ERROR"):
        await connect_kraken()

    assert caplog.messages == [
        "Worker (MongoDB): Cannot create the unique index of the SensorHost collection. The configs 'Old', 'New' share"
        " hostname='192.0.2.1', port=1234. Running without the indexes until the duplicates are fixed."
    ]
    indexes = await mongodb.SensorHost.index_information()
    assert not any(index.get("unique") for index in indexes.values())
    assert len(await SensorHostModel.find_all().to_list()) == 3
