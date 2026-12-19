"""
The schema migrations of the configuration database. Kraken applies them, when it connects to the database, see
database/migrations.py.

Each migration is a module named `<YYYYMMDDHHMMSS>_<name>.py`, copied from `_template.py` or created by
`beanie new-migration --name <name> --path migrations`. The migrations are applied in the order of their names. Modules,
whose names start with an underscore, like this one, are skipped. See the README for how to write a migration.
"""
