"""Unit tests for the schema migrations of the configuration database."""

import asyncio
import shutil
import types
from datetime import datetime, timedelta, timezone
from importlib.machinery import SourceFileLoader
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import kraken_config_models as config_models
import mongomock
import mongomock.collection
import pymongo
import pytest
import pytest_asyncio
from beanie.executors.migrate import MigrationSettings, run_migrate
from beanie.migrations.database import DBHandler
from beanie.migrations.models import MigrationLog, RunningDirections
from bson import Binary
from mongomock_motor import AsyncMongoMockClient, AsyncMongoMockCollection
from mongomock_motor import AsyncMongoMockDatabase as MockDatabase

import databases
import managers
from database import migrations
from database.migrations import (
    LOCK_COLLECTION,
    LOG_COLLECTION,
    MIGRATIONS_PATH,
    MigrationLock,
    latest_migration,
    migrate,
    migration_names,
    watch_schema,
)
from errors import MigrationError, SchemaChangedError

TEST_MIGRATIONS = Path(__file__).parent / "migrations"
ADD_LOCATION = "2026-01-01-00_00_00_add_location.py"
RENAME_LABEL = "2026-01-02-00_00_00_rename_label.py"
OWNER = "kraken-test/1"


class FakeTransaction:
    """A transaction, that records whether it was committed or aborted. mongomock does not support transactions."""

    def __init__(self, transactions: list[str]) -> None:
        self.transactions = transactions

    async def __aenter__(self):
        """Start the transaction"""
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        """Commit the transaction, or abort it, if an error was raised."""
        self.transactions.append("aborted" if exc_type else "committed")


class FakeSession:
    """A session of a client, that supports transactions."""

    def __init__(self, transactions: list[str]) -> None:
        self.transactions = transactions

    async def __aenter__(self):
        """Start the session"""
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        """End the session"""

    def start_transaction(self) -> FakeTransaction:
        """Start a transaction"""
        return FakeTransaction(self.transactions)


class FakeClient:
    """A motor client of a replica set, that supports sessions and transactions."""

    def __init__(self) -> None:
        self.transactions: list[str] = []
        self.closed = False

    async def start_session(self) -> FakeSession:
        """Start a session"""
        return FakeSession(self.transactions)

    def close(self) -> None:
        """Close the connection"""
        self.closed = True


@pytest.fixture(autouse=True)
def mongomock_sessions():
    """Let mongomock ignore the sessions, that beanie passes to the queries of a migration."""
    mongomock.ignore_feature("session")
    yield
    mongomock.warn_on_feature("session")


@pytest.fixture(autouse=True)
def mongomock_bulk_replace(monkeypatch):
    """
    The bulk writes of mongomock 4.3 do not work with pymongo 4.20, that passes a sort to each replacement, and do not
    take the comment, that beanie passes. Apply the replacements of beanie's replace_many(), that an iterative migration
    uses, one by one instead.
    """

    def bulk_write(self, requests, ordered=True, session=None, **_kwargs):  # pylint: disable=unused-argument
        for request in requests:
            assert isinstance(request, pymongo.ReplaceOne)
            # pylint: disable=protected-access
            self.replace_one(request._filter, request._doc, upsert=request._upsert)

    monkeypatch.setattr(mongomock.collection.Collection, "bulk_write", bulk_write)


@pytest_asyncio.fixture(name="database")
async def database_fixture():
    """An empty in-memory configuration database."""
    database: MockDatabase[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard").sensor_config
    return database


def migrations_directory(tmp_path: Path, *names: str) -> Path:
    """Copy the test migrations with the given names to a directory of their own."""
    for name in names:
        shutil.copy(TEST_MIGRATIONS / name, tmp_path / name)
    return tmp_path


async def current_migration(database) -> str | None:
    """Return the name of the last migration applied, as recorded by beanie."""
    log = await database.migrations_log.find_one({"is_current": True})
    return None if log is None else log["name"]


async def insert_gadget(database, label: str = "Gadget 1") -> None:
    """Insert a gadget in the schema before the test migrations."""
    await database.Gadget.insert_one(
        {"_id": Binary.from_uuid(UUID("00000000-0000-4000-8000-000000000001")), "label": label}
    )


@pytest.mark.asyncio
async def test_the_migrations_are_applied_in_order(database, caplog):
    """Each migration runs in a transaction of its own and the last one applied is recorded."""
    await insert_gadget(database)
    client = FakeClient()

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    gadget = await database.Gadget.find_one({})
    assert {key: value for key, value in gadget.items() if key != "_id"} == {"name": "Gadget 1", "location": "lab"}
    assert await current_migration(database) == RENAME_LABEL
    assert client.transactions == ["committed", "committed"]
    assert f"Applying the migration {ADD_LOCATION}" in caplog.text
    assert f"Migrated the config database to {RENAME_LABEL}" in caplog.text
    assert await database[LOCK_COLLECTION].count_documents({}) == 0  # The lock was released


@pytest.mark.asyncio
async def test_only_the_new_migrations_are_applied(database, tmp_path):
    """A database, that is up to date, is not changed. New migrations are applied on top of the old ones."""
    path = migrations_directory(tmp_path, ADD_LOCATION)
    client = FakeClient()
    await migrate(client, database, owner=OWNER, path=path)
    await migrate(client, database, owner=OWNER, path=path)
    assert client.transactions == ["committed"]
    # The gadget was added after the first migration
    await database.Gadget.insert_one(
        {"_id": Binary.from_uuid(UUID("00000000-0000-4000-8000-000000000002")), "label": "Gadget 2", "location": "lab"}
    )

    await migrate(client, database, owner=OWNER, path=migrations_directory(tmp_path, RENAME_LABEL))

    assert client.transactions == ["committed", "committed"]
    assert await database.Gadget.find_one({"name": "Gadget 2"}) is not None
    assert await current_migration(database) == RENAME_LABEL


@pytest.mark.asyncio
async def test_a_database_without_migrations_is_up_to_date(database, tmp_path, caplog):
    """Without any migration, nothing is changed."""
    client = FakeClient()

    with caplog.at_level("DEBUG"):
        await migrate(client, database, owner=OWNER, path=tmp_path)

    assert not client.transactions
    assert await current_migration(database) is None
    assert "The config database is up to date" in caplog.text


@pytest.mark.asyncio
async def test_a_database_migrated_by_a_newer_version_is_refused(database, tmp_path):
    """If the database was migrated further than this version knows, the migrations are not applied again."""
    await migrate(FakeClient(), database, owner=OWNER, path=TEST_MIGRATIONS)
    client = FakeClient()

    with pytest.raises(MigrationError, match=f"migrated to {RENAME_LABEL}, which is unknown"):
        await migrate(client, database, owner=OWNER, path=migrations_directory(tmp_path, ADD_LOCATION))

    assert not client.transactions
    assert await current_migration(database) == RENAME_LABEL
    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_a_failed_migration_is_not_recorded(database, tmp_path):
    """A failed migration is aborted and reported. The migrations before it stay applied."""
    path = migrations_directory(tmp_path, ADD_LOCATION)
    (path / "2026-01-03-00_00_00_broken.py").write_text(
        "from beanie import free_fall_migration\n"
        "class Forward:\n"
        "    @free_fall_migration(document_models=[])\n"
        "    async def break_it(self, session):\n"
        "        raise ValueError('broken')\n",
        encoding="utf-8",
    )
    client = FakeClient()

    with pytest.raises(MigrationError, match="Cannot apply the migration 2026-01-03-00_00_00_broken.py: ValueError"):
        await migrate(client, database, owner=OWNER, path=path)

    assert client.transactions == ["committed", "aborted"]
    assert await current_migration(database) == ADD_LOCATION
    assert await database[LOCK_COLLECTION].count_documents({}) == 0


@pytest.mark.asyncio
async def test_a_connection_loss_while_migrating_is_raised(database, monkeypatch):
    """A connection loss is not a failed migration. The caller reconnects and migrates again."""
    monkeypatch.setattr(
        migrations.MigrationNode, "run_forward", AsyncMock(side_effect=pymongo.errors.AutoReconnect("lost"))
    )

    with pytest.raises(pymongo.errors.AutoReconnect):
        await migrate(FakeClient(), database, owner=OWNER, path=TEST_MIGRATIONS)

    assert await current_migration(database) is None


def hold_lock(database, owner: str = "other", expires_in: timedelta = timedelta(hours=1)):
    """Let another instance hold the migration lock."""
    return database[LOCK_COLLECTION].insert_one(
        {"_id": MigrationLock.LOCK_ID, "owner": owner, "expires_at": datetime.now(timezone.utc) + expires_in}
    )


@pytest.mark.asyncio
async def test_the_migrations_wait_for_the_lock_of_another_instance(database, tmp_path, monkeypatch, caplog):
    """Only one instance migrates at a time. The others wait, then apply only what is left."""
    await insert_gadget(database)
    await hold_lock(database)

    async def other_instance_finishes(_interval):
        await migrate(FakeClient(), database, owner="other", path=migrations_directory(tmp_path, ADD_LOCATION))

    sleep = AsyncMock(side_effect=other_instance_finishes)
    monkeypatch.setattr(migrations.asyncio, "sleep", sleep)
    client = FakeClient()

    with caplog.at_level("INFO"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    sleep.assert_awaited_once_with(1)
    assert client.transactions == ["committed"]  # Only the second migration was left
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
    monkeypatch.setattr(migrations.asyncio, "sleep", sleep)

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
async def test_the_migrations_stop_if_the_lock_is_lost(database, monkeypatch):
    """If the lease expired and another instance took the lock, no further migration is applied."""
    monkeypatch.setattr(migrations.MigrationLock, "renew", AsyncMock(side_effect=[True, False]))
    client = FakeClient()

    with pytest.raises(MigrationError, match=f"Lost the migration lock before applying the migration {ADD_LOCATION}"):
        await migrate(client, database, owner=OWNER, path=TEST_MIGRATIONS)

    assert not client.transactions


@pytest.mark.asyncio
async def test_a_lock_that_cannot_be_released_expires(database, monkeypatch, caplog):
    """If the lock cannot be released, the error is logged and the lock expires on its own."""
    lock = MigrationLock(database, OWNER)
    await lock.__aenter__()  # pylint: disable=unnecessary-dunder-call
    monkeypatch.setattr(
        AsyncMongoMockCollection, "delete_one", AsyncMock(side_effect=pymongo.errors.AutoReconnect("lost"))
    )

    with caplog.at_level("WARNING"):
        await lock.__aexit__(None, None, None)

    assert "Cannot release the migration lock. It expires in 0:02:00" in caplog.text


@pytest.mark.asyncio
async def test_the_migrations_can_be_run_and_rolled_back_with_the_beanie_cli(database, monkeypatch):
    """`beanie migrate` uses the settings of pyproject.toml and runs the same migrations."""
    client = FakeClient()

    def set_db(_uri, database_name):
        DBHandler.client = client  # type: ignore[attr-defined]
        DBHandler.database = database.client[database_name]  # type: ignore[attr-defined]

    monkeypatch.setattr(DBHandler, "set_db", set_db)
    monkeypatch.chdir(Path(__file__).parent.parent)
    assert MigrationSettings().database_name == "sensor_config"
    assert MigrationSettings().path.resolve() == MIGRATIONS_PATH
    await insert_gadget(database)

    await run_migrate(MigrationSettings(connection_uri="mongodb://db.example", path=TEST_MIGRATIONS))
    assert await current_migration(database) == RENAME_LABEL
    await run_migrate(
        MigrationSettings(
            connection_uri="mongodb://db.example", path=TEST_MIGRATIONS, direction=RunningDirections.BACKWARD
        )
    )

    gadget = await database.Gadget.find_one({})
    assert {key: value for key, value in gadget.items() if key != "_id"} == {"label": "Gadget 1"}
    assert await current_migration(database) is None
    assert client.closed


def test_the_migrations_of_kraken_can_be_loaded():
    """Each migration shipped with Kraken, and the template of new ones, is named correctly and migrates forward."""
    names = migration_names(MIGRATIONS_PATH)
    for module_path in [MIGRATIONS_PATH / "_template.py", *(MIGRATIONS_PATH / name for name in names)]:
        loader = SourceFileLoader(module_path.stem, str(module_path))
        module = types.ModuleType(loader.name)
        loader.exec_module(module)
        assert hasattr(module, "Forward"), module_path.name


@pytest.mark.asyncio
async def test_the_database_is_migrated_before_it_is_used(monkeypatch):
    """The daemon migrates the database before it creates the indexes and serves the configs."""
    calls = []
    client: AsyncMongoMockClient[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard")
    monkeypatch.setattr(databases.motor.motor_asyncio, "AsyncIOMotorClient", Mock(return_value=client))
    migrate_mock = AsyncMock(side_effect=lambda *args, **kwargs: calls.append("migrate"))
    monkeypatch.setattr(databases, "migrate", migrate_mock)
    monkeypatch.setattr(databases, "init_beanie", AsyncMock(side_effect=lambda *args, **kwargs: calls.append("init")))

    async with databases.MongoDb(host="mongodb://db.example"):
        pass

    assert calls == ["migrate", "init"]
    (migrated_client, migrated_database), kwargs = migrate_mock.call_args
    assert migrated_client is client
    assert migrated_database.name == "sensor_config"
    assert kwargs["owner"]


@pytest.mark.asyncio
async def test_the_configs_are_not_served_if_the_migration_fails(monkeypatch):
    """A database, that cannot be migrated, is not used."""
    client: AsyncMongoMockClient[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard")
    monkeypatch.setattr(databases.motor.motor_asyncio, "AsyncIOMotorClient", Mock(return_value=client))
    monkeypatch.setattr(databases, "migrate", AsyncMock(side_effect=MigrationError("broken")))
    init = AsyncMock()
    monkeypatch.setattr(databases, "init_beanie", init)

    with pytest.raises(MigrationError):
        async with databases.MongoDb(host="mongodb://db.example"):
            pass

    init.assert_not_called()


@pytest.mark.asyncio
async def test_the_migration_log_is_not_a_config_collection(database):
    """The collections of the migrations are not watched or served like the configs."""
    await migrate(FakeClient(), database, owner=OWNER, path=TEST_MIGRATIONS)
    config_collections = {collection.name for collection in config_models.COLLECTIONS}
    assert MigrationLog.get_settings().name not in config_collections
    assert LOCK_COLLECTION not in config_collections


# The schema watcher, that stops Kraken, when another instance migrates the database. mongomock has no change streams.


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
    changes of the stream or an exception raised when opening it. The log entries are stored in a mongomock database.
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

    def watch(self, pipeline) -> FakeLogStream:
        """Open a change stream"""
        self.pipelines.append(pipeline)
        if not self.streams:
            raise StopWatching()
        stream = self.streams.pop(0)
        if isinstance(stream, Exception):
            raise stream
        return FakeLogStream(stream)


def migration_applied(name: str) -> dict[str, Any]:
    """The change of the migration log, when beanie marks a migration as the current one."""
    return {"operationType": "insert", "fullDocument": {"name": name, "is_current": True}}


async def set_current_migration(database, name: str | None) -> None:
    """Record a migration as the last one applied, like beanie does."""
    await database[LOG_COLLECTION].update_many({}, {"$set": {"is_current": False}})
    if name is not None:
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


@pytest.mark.parametrize(
    "name",
    [
        "20261219184200_add_location.py",  # The name created by beanie new-migration
        "2026-12-19_18_42_00_add_location.py",
        "2026-12-19-18_42_add_location.py",
        "2026-12-19-18_42_00.py",
        "2026-12-19-18_42_00_Add-Location.py",
    ],
)
def test_a_misnamed_migration_is_refused(tmp_path, name):
    """A migration, that is not named YYYY-MM-DD-HH_MM_SS_<name>.py, could be applied out of order."""
    migrations_directory(tmp_path, ADD_LOCATION)
    shutil.copy(TEST_MIGRATIONS / RENAME_LABEL, tmp_path / name)

    with pytest.raises(MigrationError, match=f"The migration {name} must be named YYYY-MM-DD-HH_MM_SS_<name>.py"):
        latest_migration(tmp_path)


@pytest.mark.asyncio
async def test_a_misnamed_migration_is_not_applied(database, tmp_path):
    """Kraken does not migrate the database, if a migration is misnamed."""
    await insert_gadget(database)
    migrations_directory(tmp_path, ADD_LOCATION)
    shutil.copy(TEST_MIGRATIONS / RENAME_LABEL, tmp_path / "20260102000000_rename_label.py")

    with pytest.raises(MigrationError, match="must be named"):
        await migrate(FakeClient(), database, owner=OWNER, path=tmp_path)

    assert await current_migration(database) is None
    assert await database[LOCK_COLLECTION].count_documents({}) == 0  # The lock was released


@pytest.mark.asyncio
async def test_kraken_stops_if_another_instance_migrates_the_database(database, tmp_path):
    """A migration applied by a newer version of Kraken stops this one."""
    await set_current_migration(database, ADD_LOCATION)
    log = FakeLogDatabase(database, [[migration_applied(ADD_LOCATION), migration_applied(RENAME_LABEL)]])

    with pytest.raises(SchemaChangedError, match=f"migrated to {RENAME_LABEL}, but this version.* uses {ADD_LOCATION}"):
        await watch_schema(log, timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    # Only the migrations marked as the current one are watched
    assert log.pipelines == [[{"$match": {"operationType": "insert", "fullDocument.is_current": True}}]]


@pytest.mark.asyncio
async def test_a_migration_while_disconnected_stops_kraken(database, tmp_path, monkeypatch):
    """A migration applied while the connection was down is found, when the change stream is opened again."""
    sleep = AsyncMock()
    monkeypatch.setattr(migrations.asyncio, "sleep", sleep)
    # The connection is lost, then another instance migrates the database
    log = FakeLogDatabase(database, [pymongo.errors.AutoReconnect("connection lost"), []])
    await set_current_migration(database, RENAME_LABEL)

    with pytest.raises(SchemaChangedError, match=f"migrated to {RENAME_LABEL}"):
        await watch_schema(log, timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    sleep.assert_awaited_once_with(5)


@pytest.mark.asyncio
async def test_kraken_keeps_running_while_the_schema_is_unchanged(database, tmp_path, monkeypatch):
    """The watcher reopens ended change streams and ignores the migration of this version."""
    await set_current_migration(database, ADD_LOCATION)
    monkeypatch.setattr(migrations.asyncio, "sleep", AsyncMock())
    log = FakeLogDatabase(database, [[], [migration_applied(ADD_LOCATION)], pymongo.errors.OperationFailure("x"), []])

    with pytest.raises(StopWatching):
        await watch_schema(log, timeout=5, path=migrations_directory(tmp_path, ADD_LOCATION))

    assert len(log.pipelines) == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("current", [None, "root"])
async def test_the_initial_schema_matches_a_version_without_migrations(database, tmp_path, current):
    """A database without migrations, or with all of them rolled back, has the schema of a version without any."""
    await set_current_migration(database, current)
    log = FakeLogDatabase(database, [[]])

    with pytest.raises(StopWatching):
        await watch_schema(log, timeout=5, path=tmp_path)


@pytest.mark.asyncio
async def test_a_rollback_stops_kraken(database):
    """Kraken cannot read a database, that was migrated back to an older schema."""
    await set_current_migration(database, RENAME_LABEL)
    log = FakeLogDatabase(database, [[migration_applied("root")]])

    with pytest.raises(SchemaChangedError, match=f"migrated to the initial schema, but this version.* {RENAME_LABEL}"):
        await watch_schema(log, timeout=5, path=TEST_MIGRATIONS)


@pytest.mark.asyncio
async def test_the_daemon_watches_the_schema_of_its_database(monkeypatch):
    """The daemon watches the schema of the database it is connected to."""
    client: AsyncMongoMockClient[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard")
    monkeypatch.setattr(databases.motor.motor_asyncio, "AsyncIOMotorClient", Mock(return_value=client))
    monkeypatch.setattr(databases, "migrate", AsyncMock())
    monkeypatch.setattr(databases, "init_beanie", AsyncMock())
    watch = AsyncMock()
    monkeypatch.setattr(databases, "watch_schema", watch)

    async with databases.MongoDb(host="mongodb://db.example") as database:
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
    manager = managers.DatabaseManager(host="mongodb://localhost")

    with pytest.raises(SchemaChangedError):
        await asyncio.wait_for(manager.run(), timeout=5)

    assert cancelled.is_set()  # The workers serving the configs were stopped
