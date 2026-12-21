"""
The schema migrations of the configuration database. Kraken applies them, when it connects to the database, see
database/migrations.py.

Each migration is a module named `<YYYY-MM-DDTHHMMSSZ>_<name>.py` after the time it was written in ISO 8601 (UTC),
copied from `_template.py`. The migrations are applied in the order of their names. Modules, whose names start with an
underscore, like this one, are skipped. See `_template.py` for how to write a migration.
"""
