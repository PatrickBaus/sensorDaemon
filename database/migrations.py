"""
The schema migrations of the configuration database.

The migrations are the modules in `migrations/` at the root of the repository. They are written for and run by the
migration runner of beanie, so they can be applied by the daemon, when it connects to the database, or by hand with the
beanie command line tool. See the README for how to write one.

beanie records the last migration applied in the collection `migrations_log`. Before a migration is applied, the daemon
takes a lock in the collection `migrations_lock`, so that only one instance of Kraken migrates the database at a time.

While Kraken is running, it watches the collection `migrations_log`. If another instance migrates the database to a
schema other than the one of this version, Kraken stops, because it cannot read the new schema.
"""

import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import pymongo
from beanie.migrations.database import DBHandler
from beanie.migrations.models import MigrationLog
from beanie.migrations.runner import MigrationNode

from errors import MigrationError, SchemaChangedError

MIGRATIONS_PATH = Path(__file__).resolve().parent.parent / "migrations"
LOCK_COLLECTION = "migrations_lock"
LOG_COLLECTION = MigrationLog.Settings.name  # "migrations_log"
# A migration is named after the time (UTC) it was written and the change, e.g. 2026-12-19-18_42_00_add_location.py, so
# that the order of the names is the order of the migrations. Modules starting with an underscore are skipped.
MIGRATION_NAME = re.compile(r"\d{4}-\d{2}-\d{2}-\d{2}_\d{2}_\d{2}_[a-z0-9_]+\.py")


class MigrationLock:
    """
    A lock in the database, that is held while migrating it, so that only one instance of Kraken migrates the database
    at a time. Two instances started at the same time would otherwise apply the same migration twice.

    The lock is a lease: it expires `lease` seconds after it was taken or last renewed, so that the lock of an instance,
    that crashed while migrating, does not block the others forever. The lease is renewed before each migration, so it
    must be longer than a single migration takes. A migration, that runs in a transaction, is aborted by MongoDB after
    60 s by default (transactionLifetimeLimitSeconds). The lease is based on the clocks of the hosts, so their clocks
    must not be off by more than a small fraction of the lease.

    Parameters
    ----------
    database: Any
        The motor database
    owner: str
        A unique name of the instance taking the lock. An instance, that takes the lock again with the same name, e.g.
        after a connection loss, does not wait for its own lease to expire.
    lease: float
        The time in seconds after which the lock expires, if it is not renewed
    retry_interval: float
        The time in seconds to wait, before trying again to take a lock held by another instance
    """

    LOCK_ID = "sensor_config"

    def __init__(self, database: Any, owner: str, lease: float = 120, retry_interval: float = 1) -> None:
        self.__collection = database[LOCK_COLLECTION]
        self.__owner = owner
        self.__lease = timedelta(seconds=lease)
        self.__retry_interval = retry_interval
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        waiting_logged = False
        while not await self.renew():
            if not waiting_logged:
                self.__logger.info(
                    "Worker (MongoDB): Waiting for another instance of Kraken to finish migrating the config database."
                )
                waiting_logged = True
            await asyncio.sleep(self.__retry_interval)
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        try:
            await self.__collection.delete_one({"_id": self.LOCK_ID, "owner": self.__owner})
        except pymongo.errors.PyMongoError as error:
            # Do not hide the error, that ended the migration. The lock expires on its own.
            self.__logger.warning(
                "Worker (MongoDB): Cannot release the migration lock. It expires in %s. Error: %s", self.__lease, error
            )

    async def renew(self) -> bool:
        """
        Take the lock or renew the lease of the lock held.

        Returns
        -------
        bool
            False if another instance holds the lock
        """
        now = datetime.now(timezone.utc)
        try:
            # If another instance holds the lock, the filter does not match and the upsert fails, because the lock
            # document exists.
            await self.__collection.update_one(
                {"_id": self.LOCK_ID, "$or": [{"owner": self.__owner}, {"expires_at": {"$lt": now}}]},
                {"$set": {"owner": self.__owner, "expires_at": now + self.__lease}},
                upsert=True,
            )
        except pymongo.errors.DuplicateKeyError:
            return False
        return True


async def migrate(
    client: Any, database: Any, *, owner: str, path: Path = MIGRATIONS_PATH, use_transaction: bool = True
) -> None:
    """
    Apply the migrations, that were not applied to the database yet, in the order of their names. Each migration runs
    in a transaction of its own, so a migration, that fails, leaves the database at the previous migration.

    Parameters
    ----------
    client: Any
        The motor client connected to the database. It must support transactions, i.e. be connected to a replica set,
        unless `use_transaction` is False.
    database: Any
        The motor database to migrate
    owner: str
        A unique name of this instance for the migration lock
    path: Path
        The directory of the migration modules
    use_transaction: bool
        Run each migration in a transaction

    Raises
    ------
    MigrationError
        If a migration is misnamed, if the database was migrated by a newer version of Kraken, if a migration fails,
        or if the migration lock was lost
    pymongo.errors.AutoReconnect
        If the connection to the database was lost. The migration, that was running, was not applied.
    """
    logger = logging.getLogger(__name__)
    async with MigrationLock(database, owner) as lock:
        # The migration runner of beanie gets the connection from these class attributes. DBHandler.set_db() would open
        # a second client from a bare URI without the credentials and the uuid representation of this one.
        DBHandler.client = client  # type: ignore[attr-defined]
        DBHandler.database = database  # type: ignore[attr-defined]
        migration_names(path)  # A misnamed migration would be applied out of order
        current_node = await MigrationNode.build(path)
        current_log = await MigrationLog.find_one({"is_current": True})
        if current_log is not None and current_log.name != current_node.name:
            # beanie would apply all migrations again, if the current one is unknown
            raise MigrationError(
                f"The config database was migrated to {current_log.name}, which is unknown to this version of Kraken."
                " It was probably migrated by a newer version. Update Kraken or migrate the database back."
            )
        if current_node.next_migration is None:
            logger.debug("Worker (MongoDB): The config database is up to date.")
            return

        while current_node.next_migration is not None:
            current_node = current_node.next_migration
            if not await lock.renew():
                raise MigrationError(
                    f"Lost the migration lock before applying the migration {current_node.name}. Another instance of"
                    " Kraken migrates the config database."
                )
            logger.info("Worker (MongoDB): Applying the migration %s to the config database.", current_node.name)
            try:
                await current_node.run_forward(allow_index_dropping=False, use_transaction=use_transaction)
            except pymongo.errors.AutoReconnect:
                raise
            except Exception as exc:
                raise MigrationError(f"Cannot apply the migration {current_node.name}: {exc!r}") from exc
        logger.info("Worker (MongoDB): Migrated the config database to %s.", current_node.name)


def migration_names(path: Path = MIGRATIONS_PATH) -> list[str]:
    """
    Return the file names of the migrations in the order they are applied, like the migration runner of beanie orders
    them. Modules starting with an underscore are skipped.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of str
        The file names of the migrations

    Raises
    ------
    MigrationError
        If a migration is not named `YYYY-MM-DD-HH_MM_SS_<name>.py`
    """
    names = sorted(module_path.name for module_path in path.glob("[!_]*.py"))
    for name in names:
        if MIGRATION_NAME.fullmatch(name) is None:
            raise MigrationError(
                f"The migration {name} must be named YYYY-MM-DD-HH_MM_SS_<name>.py, after the time (UTC) it was"
                " written, so that it is applied in order."
            )
    return names


def latest_migration(path: Path = MIGRATIONS_PATH) -> str | None:
    """
    Return the name of the last migration of this version of Kraken, i.e. the schema version it reads and writes. The
    migrations are ordered by their names, like the migration runner of beanie does.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    str or None
        The file name of the last migration, as recorded by beanie, or None if there are no migrations

    Raises
    ------
    MigrationError
        If a migration is misnamed
    """
    names = migration_names(path)
    return names[-1] if names else None


async def current_migration(database: Any) -> str | None:
    """
    Return the name of the last migration applied to the database.

    Parameters
    ----------
    database: Any
        The motor database

    Returns
    -------
    str or None
        The name of the migration, or None if no migration was applied
    """
    log = await database[LOG_COLLECTION].find_one({"is_current": True})
    return None if log is None else _schema_version(log["name"])


def _schema_version(name: str) -> str | None:
    """Return the schema version of a migration recorded by beanie. None is the initial schema."""
    # beanie records the start of the chain as "root", when all migrations were rolled back
    return None if name == "root" else name


async def watch_schema(database: Any, *, timeout: float, path: Path = MIGRATIONS_PATH) -> None:
    """
    Watch the migration log of the database, and return only by raising an error, when the database was migrated to a
    schema other than the one of this version of Kraken, e.g. by a newer version on another node. The configs of the new
    schema cannot be read by this version, so it must stop.

    Parameters
    ----------
    database: Any
        The motor database
    timeout: float
        The time in seconds to wait after a connection error
    path: Path
        The directory of the migration modules

    Raises
    ------
    SchemaChangedError
        If the database was migrated to another schema
    """
    logger = logging.getLogger(__name__)
    expected = latest_migration(path)

    def check(current: str | None) -> None:
        if current != expected:
            raise SchemaChangedError(
                f"The config database was migrated to {current or 'the initial schema'}, but this version of Kraken"
                f" uses {expected or 'the initial schema'}. Stopping. Update Kraken on this node."
            )

    # beanie marks the new migration as current by inserting a log entry
    pipeline = [{"$match": {"operationType": "insert", "fullDocument.is_current": True}}]
    while "loop not cancelled":
        try:
            async with database[LOG_COLLECTION].watch(pipeline) as change_stream:
                # Check after the change stream was opened, so that no migration is missed, neither one applied while
                # the connection was down, nor one applied while opening the stream.
                check(await current_migration(database))
                async for change in change_stream:
                    check(_schema_version(change["fullDocument"]["name"]))
        except pymongo.errors.PyMongoError as exc:
            # The workers of the configs log the connection errors
            logger.debug(
                "Worker (MongoDB): Cannot watch the migration log. Retrying in %.2f s. Error: %s", timeout, exc
            )
            await asyncio.sleep(timeout)
