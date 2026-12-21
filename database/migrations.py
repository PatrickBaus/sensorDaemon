"""
The schema migrations of the configuration database.

The migrations are the modules in `migrations/` at the root of the repository, named `<YYYY-MM-DDTHHMMSSZ>_<name>.py`
after the time they were written in ISO 8601 (UTC). They are applied in the order of their names, by the daemon, when it
connects to the database, or by hand with `migrate.py`. See `migrations/_template.py` for how to write one.

Each migration module defines two coroutine functions, that take the database and the session of the transaction:

    async def forward(database, session) -> None: ...
    async def backward(database, session) -> None: ...

A migration runs in a transaction of its own. The migration log in the collection `migrations_log` is written in the
same transaction, so a migration is either applied and recorded, or neither. Some commands cannot run in a transaction,
e.g. dropping a collection. A migration runs them in the optional coroutine functions `after_forward(database)` and
`after_backward(database)`, which are called after the commit. They must be safe to call again: `after_forward()` of the
current migration is called again, each time the database is migrated, in case Kraken crashed before it was done.

Before a migration is applied, the runner takes a lock in the collection `migrations_lock`, so that only one instance of
Kraken migrates the database at a time.

A migration module may set `ENABLED = False` to ship the migration disabled. Kraken does not apply it and keeps the
schema of the last enabled migration, but checks it with a dry run each time it migrates the database, and logs the
result. A later version enables the migration and Kraken applies it. A disabled migration must not be followed by an
enabled one.

While Kraken is running, it watches the collection `migrations_log`. If another instance migrates the database to a
schema other than the one of this version, Kraken stops, because it cannot read the new schema.
"""

import asyncio
import importlib.util
import inspect
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType, TracebackType
from typing import Any, Awaitable, Callable, Iterable, Self

import pymongo
import pymongo.errors
from pymongo import AsyncMongoClient
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase

from errors import MigrationError, SchemaChangedError

MIGRATIONS_PATH = Path(__file__).resolve().parent.parent / "migrations"
LOCK_COLLECTION = "migrations_lock"
LOG_COLLECTION = "migrations_log"
# The name of a migration: the time it was written (UTC) in ISO 8601, e.g. 2026-01-01T120000Z, and what it changes
MIGRATION_NAME = re.compile(r"^(?P<time>\d{4}-\d{2}-\d{2}T\d{6}Z)_\w+$")
MIGRATION_TIME_FORMAT = "%Y-%m-%dT%H%M%SZ"


@dataclass(frozen=True)
class Migration:
    """A migration of the configuration database, loaded from its module."""

    name: str
    forward: Callable[[AsyncDatabase[Any], AsyncClientSession], Awaitable[None]]
    backward: Callable[[AsyncDatabase[Any], AsyncClientSession], Awaitable[None]]
    after_forward: Callable[[AsyncDatabase[Any]], Awaitable[None]] | None = None
    after_backward: Callable[[AsyncDatabase[Any]], Awaitable[None]] | None = None
    # A disabled migration is not applied, only checked with a dry run
    enabled: bool = True


def _is_migration_name(name: str) -> bool:
    """Return whether the name starts with a valid time in ISO 8601 (UTC), followed by what the migration changes."""
    match = MIGRATION_NAME.match(name)
    if match is None:
        return False
    try:
        datetime.strptime(match["time"], MIGRATION_TIME_FORMAT)
    except ValueError:  # E.g. the 13th month
        return False
    return True


def migration_names(path: Path = MIGRATIONS_PATH) -> list[str]:
    """
    Return the names of the migrations in the order they are applied. Modules, whose names start with an underscore,
    like the template, are skipped.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of str
        The names of the modules without the suffix

    Raises
    ------
    MigrationError
        If the name of a module is not `<YYYY-MM-DDTHHMMSSZ>_<name>.py`, because it would be applied out of order
    """
    names = sorted(module_path.stem for module_path in path.glob("[!_]*.py"))
    for name in names:
        if not _is_migration_name(name):
            raise MigrationError(
                f"The name of the migration {name}.py does not start with the time it was written in ISO 8601"
                " (UTC), e.g. 2026-01-01T120000Z_add_location.py."
            )
    return names


def load_migration(path: Path, name: str) -> Migration:
    """
    Load a migration from its module.

    Parameters
    ----------
    path: Path
        The directory of the migration modules
    name: str
        The name of the module without the suffix

    Returns
    -------
    Migration
        The migration

    Raises
    ------
    MigrationError
        If the module does not define the migration functions, or sets `ENABLED` to anything but a bool
    """
    spec = importlib.util.spec_from_file_location(f"kraken_migrations.{name}", path / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module: ModuleType = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def function(function_name: str, required: bool) -> Any:
        value = getattr(module, function_name, None)
        if value is None and not required:
            return None
        if not inspect.iscoroutinefunction(value):
            raise MigrationError(f"The migration {name} does not define the coroutine function {function_name}().")
        return value

    enabled = getattr(module, "ENABLED", True)
    if not isinstance(enabled, bool):
        raise MigrationError(f"The migration {name} sets ENABLED to {enabled!r}. It must be True or False.")

    return Migration(
        name=name,
        forward=function("forward", True),
        backward=function("backward", True),
        after_forward=function("after_forward", False),
        after_backward=function("after_backward", False),
        enabled=enabled,
    )


def load_migrations(path: Path = MIGRATIONS_PATH) -> list[Migration]:
    """
    Load the migrations in the order they are applied.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of Migration
        The migrations

    Raises
    ------
    MigrationError
        If the name of a module is invalid, a module does not define the migration functions, or an enabled migration
        follows a disabled one
    """
    migrations = [load_migration(path, name) for name in migration_names(path)]
    for earlier, later in zip(migrations, migrations[1:]):
        if not earlier.enabled and later.enabled:
            raise MigrationError(
                f"The migration {later.name} is enabled, but the migration {earlier.name} before it is disabled."
                " The migrations are applied in order, so a disabled migration must not be followed by an enabled one."
            )
    return migrations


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
    database: AsyncDatabase
        The database
    owner: str
        A unique name of the instance taking the lock. An instance, that takes the lock again with the same name, e.g.
        after a connection loss, does not wait for its own lease to expire.
    lease: float
        The time in seconds after which the lock expires, if it is not renewed
    retry_interval: float
        The time in seconds to wait, before trying again to take a lock held by another instance
    """

    LOCK_ID = "sensor_config"

    def __init__(self, database: AsyncDatabase[Any], owner: str, lease: float = 120, retry_interval: float = 1) -> None:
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


async def current_migration(database: AsyncDatabase[Any], session: AsyncClientSession | None = None) -> str | None:
    """
    Return the name of the last migration applied to the database.

    Parameters
    ----------
    database: AsyncDatabase
        The database
    session: AsyncClientSession or None
        The session to read the log in, e.g. the one of a transaction

    Returns
    -------
    str or None
        The name of the migration, or None if the database has the initial schema
    """
    log = await database[LOG_COLLECTION].find_one({"is_current": True}, session=session)
    return None if log is None else log["name"]


async def _record(database: AsyncDatabase[Any], session: AsyncClientSession, name: str | None, direction: str) -> None:
    """Record the migration, that the database was migrated to, as the current one, in the transaction `session`."""
    log = database[LOG_COLLECTION]
    await log.update_many({"is_current": True}, {"$set": {"is_current": False}}, session=session)
    # The schema watchers of the running instances watch for this insert
    await log.insert_one(
        {"name": name, "is_current": True, "direction": direction, "applied_at": datetime.now(timezone.utc)},
        session=session,
    )


def _position(migrations: list[Migration], name: str | None) -> int:
    """
    Return the number of migrations applied, if `name` is the current one, or raise if it is unknown or disabled. A
    disabled migration is never applied by this version, so the database was migrated by a newer one, that enabled it.
    """
    if name is None:
        return 0
    for index, migration in enumerate(migrations):
        if migration.name == name and migration.enabled:
            return index + 1
        if migration.name == name:
            raise MigrationError(
                f"The config database was migrated to {name}, which is not enabled in this version of Kraken. It was"
                " probably migrated by a newer version. Update Kraken or migrate the database back with that version."
            )
    raise MigrationError(
        f"The config database was migrated to {name}, which is unknown to this version of Kraken. It was probably"
        " migrated by a newer version. Update Kraken or migrate the database back with that version."
    )


def _bullets(names: Iterable[str]) -> str:
    """Return the names as a list with one name per line."""
    return "\n".join(f"  - {name}" for name in names)


async def _run_step(  # pylint: disable=too-many-arguments
    client: AsyncMongoClient[Any],
    database: AsyncDatabase[Any],
    lock: MigrationLock,
    migration: Migration,
    *,
    backward: bool,
    recorded: str | None,
) -> None:
    """
    Apply a migration forward or backward in a transaction, that also records `recorded` as the current migration,
    then run its steps outside of the transaction.
    """
    direction = "backward" if backward else "forward"
    if not await lock.renew():
        raise MigrationError(
            f"Lost the migration lock before migrating {direction} {migration.name}. Another instance of Kraken"
            " migrates the config database."
        )
    logging.getLogger(__name__).info(
        "Worker (MongoDB): Migrating the config database %s: %s.", direction, migration.name
    )
    step = migration.backward if backward else migration.forward

    async def transaction(session: AsyncClientSession) -> None:
        await step(database, session)
        await _record(database, session, recorded, direction)

    try:
        async with client.start_session() as session:
            # with_transaction() retries the transaction on transient errors, e.g. a write conflict or an election
            await session.with_transaction(transaction)
        after = migration.after_backward if backward else migration.after_forward
        if after is not None:
            await after(database)
    except pymongo.errors.AutoReconnect:
        # Not a failed migration. The caller reconnects and migrates again.
        raise
    except Exception as exc:
        # A migration explains why it refuses to run with a MigrationError. Other errors are shown with their type.
        reason = str(exc) if isinstance(exc, MigrationError) else repr(exc)
        raise MigrationError(f"Cannot migrate {direction} {migration.name}: {reason}") from exc


async def _dry_run(
    client: AsyncMongoClient[Any], database: AsyncDatabase[Any], steps: list[tuple[Migration, bool]]
) -> None:
    """
    Run the migration steps in a single transaction, then abort it, so that nothing is changed. The later steps see the
    changes of the earlier ones. The steps after the commit (`after_forward()`, `after_backward()`) are not run, because
    they cannot be undone, and the migration log and the lock are not written either.

    Parameters
    ----------
    client: AsyncMongoClient
        The client connected to the database
    database: AsyncDatabase
        The database
    steps: list of tuple of Migration and bool
        The migrations and whether each one is undone (True) or applied (False), in the order they would run

    Raises
    ------
    MigrationError
        If a step fails. The error names the step and the reason.
    pymongo.errors.AutoReconnect
        If the connection to the database was lost
    """
    logger = logging.getLogger(__name__)
    async with client.start_session() as session:
        await session.start_transaction()
        try:
            for migration, backward in steps:
                direction = "backward" if backward else "forward"
                logger.info("Dry run: Migrating the config database %s: %s.", direction, migration.name)
                try:
                    await (migration.backward if backward else migration.forward)(database, session)
                except pymongo.errors.AutoReconnect:
                    raise
                except Exception as exc:
                    # A MigrationError lists the issues, one per line, each ending with a full stop. Other errors are
                    # shown with their type.
                    if isinstance(exc, MigrationError):
                        reason = f"{exc}\nNothing was changed."
                    else:
                        reason = f"{exc!r}. Nothing was changed."
                    raise MigrationError(
                        f"Dry run: Migrating {direction} {migration.name} would fail: {reason}"
                    ) from exc
                if (migration.after_backward if backward else migration.after_forward) is not None:
                    logger.info(
                        "Dry run: The steps of %s after its transaction are not run, e.g. dropping collections.",
                        migration.name,
                    )
        finally:
            await session.abort_transaction()
    logger.info("Dry run: The migrations would succeed. Nothing was changed.")


async def _check_disabled(
    client: AsyncMongoClient[Any], database: AsyncDatabase[Any], disabled: list[Migration]
) -> None:
    """
    Check the disabled migrations with a dry run on top of the database and log the result. A failing dry run is only
    logged: the migrations are not applied, so Kraken keeps running with the current schema.

    Raises
    ------
    pymongo.errors.AutoReconnect
        If the connection to the database was lost. The caller reconnects and migrates again, like after a connection
        loss during a migration.
    """
    logger = logging.getLogger(__name__)
    logger.warning(
        "Worker (MongoDB): The migrations %s are pending, but not enabled in this version of Kraken. The config"
        " database keeps its schema. Checking them with a dry run.",
        ", ".join(migration.name for migration in disabled),
    )
    try:
        await _dry_run(client, database, [(migration, False) for migration in disabled])
    except MigrationError as exc:
        logger.error(
            "Worker (MongoDB): %s The migration is not enabled yet, so Kraken keeps running with the current schema."
            " Fix the issues before enabling it.",
            exc,
        )


async def migrate(
    client: AsyncMongoClient[Any],
    database: AsyncDatabase[Any],
    *,
    owner: str,
    path: Path = MIGRATIONS_PATH,
    dry_run: bool = False,
) -> None:
    """
    Apply the enabled migrations, that were not applied to the database yet, in the order of their names. Each
    migration runs in a transaction of its own, so a migration, that fails, leaves the database at the previous
    migration. Then the disabled migrations are checked with a dry run on top of the database, see `_check_disabled()`.

    Parameters
    ----------
    client: AsyncMongoClient
        The client connected to the database. It must support transactions, i.e. be connected to a replica set.
    database: AsyncDatabase
        The database to migrate
    owner: str
        A unique name of this instance for the migration lock
    path: Path
        The directory of the migration modules
    dry_run: bool
        Only check, whether the migrations would succeed, the disabled ones included, and log the issues, without
        changing the database. See `_dry_run()`.

    Raises
    ------
    MigrationError
        If the database was migrated by a newer version of Kraken, if an enabled migration fails, or if the migration
        lock was lost. A disabled migration, that would fail, is only logged.
    pymongo.errors.AutoReconnect
        If the connection to the database was lost. The migration, that was running, was not applied.
    """
    logger = logging.getLogger(__name__)
    migrations = load_migrations(path)
    enabled = [migration for migration in migrations if migration.enabled]
    # The disabled migrations follow the enabled ones, see load_migrations()
    disabled = migrations[len(enabled) :]
    if dry_run:
        applied = _position(migrations, await current_migration(database))
        if applied == len(migrations):
            logger.info("Dry run: The config database is up to date.")
            return
        if disabled:
            logger.info(
                "Dry run: The migrations %s are not enabled in this version of Kraken. They are checked as well.",
                ", ".join(migration.name for migration in disabled),
            )
        await _dry_run(client, database, [(migration, False) for migration in migrations[applied:]])
        return
    async with MigrationLock(database, owner) as lock:
        applied = _position(migrations, await current_migration(database))
        if applied > 0 and migrations[applied - 1].after_forward is not None:
            # Finish the current migration, in case Kraken crashed after its transaction was committed
            await migrations[applied - 1].after_forward(database)  # type: ignore[misc]
        if applied == len(enabled):
            logger.debug("Worker (MongoDB): The config database is up to date.")
        else:
            for migration in enabled[applied:]:
                await _run_step(client, database, lock, migration, backward=False, recorded=migration.name)
            logger.info(
                "Worker (MongoDB): Migrated the config database to %s. Applied the migrations:\n%s",
                enabled[-1].name,
                _bullets(migration.name for migration in enabled[applied:]),
            )
    if disabled:
        # Outside of the lock: the dry run changes nothing
        await _check_disabled(client, database, disabled)


async def _back_range(database: AsyncDatabase[Any], migrations: list[Migration], target: str | None) -> tuple[int, int]:
    """Return the number of migrations applied and the number to keep, when migrating back to `target`."""
    applied = _position(migrations, await current_migration(database))
    keep = _position(migrations, target)
    if keep > applied:
        raise MigrationError(
            f"The config database is at {migrations[applied - 1].name if applied else 'the initial schema'}, which"
            f" is older than {target}. Start Kraken to migrate it forward."
        )
    return applied, keep


async def migrate_back(  # pylint: disable=too-many-arguments
    client: AsyncMongoClient[Any],
    database: AsyncDatabase[Any],
    *,
    owner: str,
    target: str | None,
    path: Path = MIGRATIONS_PATH,
    dry_run: bool = False,
) -> None:
    """
    Migrate the database back to the migration `target`, e.g. before going back to an older version of Kraken. The
    migrations after it are undone in the reverse order, each in a transaction of its own.

    Parameters
    ----------
    client: AsyncMongoClient
        The client connected to the database. It must support transactions, i.e. be connected to a replica set.
    database: AsyncDatabase
        The database to migrate
    owner: str
        A unique name of this instance for the migration lock
    target: str or None
        The name of the migration to go back to, or None for the initial schema
    path: Path
        The directory of the migration modules
    dry_run: bool
        Only check, whether the migrations could be undone, and log the issues, without changing the database. See
        `_dry_run()`.

    Raises
    ------
    MigrationError
        If the database or the target is at a migration unknown to this version of Kraken or not enabled in it, if the
        target is newer than the database, if a migration fails, or if the migration lock was lost
    pymongo.errors.AutoReconnect
        If the connection to the database was lost. The migration, that was running, was not undone.
    """
    logger = logging.getLogger(__name__)
    migrations = load_migrations(path)
    if target is not None and target not in {migration.name for migration in migrations}:
        raise MigrationError(f"The migration {target} is unknown to this version of Kraken.")
    if target is not None and target not in {migration.name for migration in migrations if migration.enabled}:
        raise MigrationError(f"The migration {target} is not enabled in this version of Kraken.")
    if dry_run:
        applied, keep = await _back_range(database, migrations, target)
        await _dry_run(client, database, [(migrations[index], True) for index in range(applied - 1, keep - 1, -1)])
        return
    async with MigrationLock(database, owner) as lock:
        applied, keep = await _back_range(database, migrations, target)
        for index in range(applied - 1, keep - 1, -1):
            previous = migrations[index - 1].name if index > 0 else None
            await _run_step(client, database, lock, migrations[index], backward=True, recorded=previous)
        if applied > keep:
            logger.info(
                "Worker (MongoDB): The config database is at %s. Undid the migrations:\n%s",
                target or "the initial schema",
                _bullets(migrations[index].name for index in range(applied - 1, keep - 1, -1)),
            )
        else:
            logger.info("Worker (MongoDB): The config database is at %s.", target or "the initial schema")


def latest_migration(path: Path = MIGRATIONS_PATH) -> str | None:
    """
    Return the name of the last enabled migration of this version of Kraken, i.e. the schema version it reads and
    writes. The disabled migrations are not applied, so they do not change the schema.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    str or None
        The name of the last enabled migration, or None if there is none

    Raises
    ------
    MigrationError
        If the migrations cannot be loaded
    """
    names = [migration.name for migration in load_migrations(path) if migration.enabled]
    return names[-1] if names else None


def disabled_migrations(path: Path = MIGRATIONS_PATH) -> list[str]:
    """
    Return the names of the disabled migrations of this version of Kraken, that it only checks with a dry run.

    Parameters
    ----------
    path: Path
        The directory of the migration modules

    Returns
    -------
    list of str
        The names of the disabled migrations in the order they would be applied

    Raises
    ------
    MigrationError
        If the migrations cannot be loaded
    """
    return [migration.name for migration in load_migrations(path) if not migration.enabled]


async def watch_schema(database: AsyncDatabase[Any], *, timeout: float, path: Path = MIGRATIONS_PATH) -> None:
    """
    Watch the migration log of the database, and return only by raising an error, when the database was migrated to a
    schema other than the one of this version of Kraken, e.g. by a newer version on another node. The configs of the new
    schema cannot be read by this version, so it must stop.

    Parameters
    ----------
    database: AsyncDatabase
        The database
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

    # Each migration inserts a log entry, that marks the migration as the current one
    pipeline = [{"$match": {"operationType": "insert", "fullDocument.is_current": True}}]
    while "loop not cancelled":
        try:
            async with await database[LOG_COLLECTION].watch(pipeline) as change_stream:
                # Check after the change stream was opened, so that no migration is missed, neither one applied while
                # the connection was down, nor one applied while opening the stream.
                check(await current_migration(database))
                async for change in change_stream:
                    check(change["fullDocument"]["name"])
        except pymongo.errors.PyMongoError as exc:
            # The workers of the configs log the connection errors
            logger.debug(
                "Worker (MongoDB): Cannot watch the migration log. Retrying in %.2f s. Error: %s", timeout, exc
            )
            await asyncio.sleep(timeout)
