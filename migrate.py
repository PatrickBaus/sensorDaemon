#!/usr/bin/env python3
"""
Show or change the schema version of the configuration database by hand. Kraken migrates the database forward on its
own, when it connects. Use this script to see where the database is, or to migrate it back, e.g. before going back to
an older version of Kraken:

    python3 migrate.py status
    python3 migrate.py forward --dry-run  # Check the new migrations, the disabled ones too, without changing anything
    python3 migrate.py back <migration>   # Undo the migrations after <migration>
    python3 migrate.py back initial       # Undo all migrations

It reads the CONFIG_DATABASE_* settings like Kraken does, and takes the same migration lock.
"""

import argparse
import asyncio
import logging
import socket
import sys
from typing import Any
from uuid import uuid4

import pymongo.errors
from pymongo import AsyncMongoClient

from database.error_messages import format_error
from database.migrations import (
    MIGRATIONS_PATH,
    current_migration,
    disabled_migrations,
    latest_migration,
    migrate,
    migrate_back,
)
from errors import MigrationError
from kraken_settings import DatabaseSettings
from settings_sources import SettingsError, load_settings

# The name of the target of `back`, that stands for the schema before the first migration
INITIAL = "initial"
# The time in seconds to wait for the database
SERVER_SELECTION_TIMEOUT = 10


def parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description="Show or change the schema version of the configuration database.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "status", help="show the migration the database is at, the one of this version and those not enabled yet"
    )
    forward = commands.add_parser("forward", help="apply the new migrations, like Kraken does, when it connects")
    back = commands.add_parser("back", help="undo the migrations after the given one")
    back.add_argument("target", help=f"the name of the migration to go back to, or '{INITIAL}' to undo all migrations")
    for command in (forward, back):
        command.add_argument(
            "--dry-run",
            action="store_true",
            help="run the migrations in a transaction, that is aborted, and log the issues, without changing anything",
        )
    return parser.parse_args(argv)


async def run(arguments: argparse.Namespace, settings: DatabaseSettings) -> None:
    """Run the command on the configuration database."""
    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(
        **settings.parameters(), serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT * 1000, uuidRepresentation="standard"
    )
    database = client[settings.name]
    owner = f"{socket.gethostname()}/migrate.py/{uuid4()}"
    try:
        if arguments.command == "status":
            current = await current_migration(database)
            print(f"The config database is at:  {current or INITIAL}")
            print(f"This version of Kraken uses: {latest_migration(MIGRATIONS_PATH) or INITIAL}")
            # The names sort in the order the migrations are applied
            for name in disabled_migrations(MIGRATIONS_PATH):
                if current is None or name > current:
                    print(f"Pending, not enabled yet:    {name}")
        elif arguments.command == "forward":
            await migrate(client, database, owner=owner, path=MIGRATIONS_PATH, dry_run=arguments.dry_run)
        else:
            target = None if arguments.target == INITIAL else arguments.target
            await migrate_back(
                client, database, owner=owner, target=target, path=MIGRATIONS_PATH, dry_run=arguments.dry_run
            )
    finally:
        await client.close()


def main(argv: list[str] | None = None) -> int:
    """
    Run the command given on the command line.

    Returns
    -------
    int
        The exit code: 0 on success, 1 on an error
    """
    arguments = parse_arguments(argv)
    logging.basicConfig(format="%(levelname)-8s %(message)s", level=logging.INFO)
    try:
        (settings,) = load_settings(DatabaseSettings)
        asyncio.run(run(arguments, settings))
    except (SettingsError, MigrationError) as exc:
        logging.error("%s", exc)
        return 1
    except pymongo.errors.PyMongoError as exc:
        logging.error("%s", format_error(exc))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
