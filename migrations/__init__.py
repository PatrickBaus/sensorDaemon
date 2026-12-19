"""
The schema migrations of the configuration database. Kraken applies them, when it connects to the database, see
database/migrations.py.

Each migration is a module named `YYYY-MM-DD-HH_MM_SS_<name>.py` after the time (UTC) it was written, copied from
`_template.py`. The migrations are applied in the order of their names. Modules, whose names start with an underscore,
like this one, are skipped. See the README for how to write a migration.
"""
