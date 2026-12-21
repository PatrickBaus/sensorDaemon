"""
Checks of every migration shipped with Kraken, like a linter. The migrations are not tested one by one: they are checked
with a dry run against the real database before they are enabled, see `migrate.py forward --dry-run`.
"""

import ast
from pathlib import Path

import pytest

from database.migrations import MIGRATIONS_PATH, load_migration, load_migrations, migration_names

# The modules a migration must not import, because they change with the schema, while a migration converts the documents
# of the schema it was written for, forever
FORBIDDEN_IMPORTS = {"database.models", "databases", "kraken_config_models"}


def imported_modules(path: Path) -> set[str]:
    """Return the names of the modules, that a module imports."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            names.add(node.module)
    return names


def test_the_migrations_can_be_loaded_in_order():
    """
    The names are valid, each module defines its functions and a valid ENABLED, and no enabled migration follows a
    disabled one.
    """
    load_migrations(MIGRATIONS_PATH)


@pytest.mark.parametrize("name", [*migration_names(MIGRATIONS_PATH), "_template"])
def test_a_migration_does_not_import_the_models(name):
    """A migration works on the documents as they are stored."""
    load_migration(MIGRATIONS_PATH, name)
    imported = imported_modules(MIGRATIONS_PATH / f"{name}.py")
    assert not {
        module
        for module in imported
        if any(module == forbidden or module.startswith(f"{forbidden}.") for forbidden in FORBIDDEN_IMPORTS)
    }
