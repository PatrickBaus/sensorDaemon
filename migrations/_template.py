"""
<What this migration changes and why.>

Copy this template to a module named after the current time (UTC) and the change, e.g.
`cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_<name>.py"`. See "Migrations of the configuration
database" in the README.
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
