"""
<What this migration changes and why.>

Copy this template to a module named after the current time (UTC) and the change, e.g.
`cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_<name>.py"`.

A migration works on the documents as they are stored (pymongo), e.g. with `update_many()`. It must not import the
models of Kraken (`database.models`, `kraken_config_models`), because they change with the schema, while a migration
converts the documents of the schema it was written for, forever. Kraken creates the indexes from its models after
migrating. Keep it short: MongoDB aborts a transaction after 60 s by default. Test it like the ones in
`tests/migrations`.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name,unused-argument
from typing import Any

# Optional: ship the migration disabled. Kraken then only checks it with a dry run and keeps the current schema.
# ENABLED = False


async def forward(database: Any, session: Any) -> None:
    """Migrate the database to the new schema. Pass the session to each query, so that it is part of the transaction."""


async def backward(database: Any, session: Any) -> None:
    """Migrate the database back to the previous schema. Pass the session to each query."""


# Optional: the steps, that cannot run in a transaction, e.g. dropping a collection. They run after the commit and must
# be safe to run again.
# async def after_forward(database: Any) -> None:
# async def after_backward(database: Any) -> None:
