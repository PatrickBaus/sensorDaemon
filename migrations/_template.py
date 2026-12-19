"""
<What this migration changes and why.>

Copy this template to a module named after the current time (UTC) and the change, e.g.
`cp migrations/_template.py "migrations/$(date -u +%Y-%m-%d-%H_%M_%S)_<name>.py"`. See "Migrations of the configuration
database" in the README.
"""

# The names of the migrations start with a timestamp. The frozen snapshots are beanie documents.
# pylint: disable=invalid-name,too-few-public-methods,too-many-ancestors,unused-argument


class Forward:
    """Migrate the database to the new schema. Add the migration functions here."""


class Backward:
    """Migrate the database back to the previous schema. Add the migration functions here."""
