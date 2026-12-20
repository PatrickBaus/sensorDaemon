# TODO

## Problems of the migration runner of beanie

Kraken read its configs with beanie at first and used the migration runner of beanie 1.30, then its own
(`database/migrations.py`), because of these problems, which were still present in beanie 2.2.0. Kraken now uses the
asyncio client of pymongo directly. The list is kept, in case beanie is considered again.

- An unknown migration in `migrations_log` re-runs every migration. `MigrationNode.build` treats a name it does not
  know as "nothing applied" and silently re-applies the whole chain.
- The progress is recorded outside the transaction. The log is updated after the commit, by deleting and then inserting
  the entry, which is not atomic. A crash in between applies the migration again.
- `DBHandler` only accepts a bare URI and keeps the client as global class state. Credentials and `uuidRepresentation`
  cannot be passed.
- No locking. Concurrent runs are not prevented, neither by the runner nor by the CLI.
- `run_migrations` calls `init_beanie` on every snapshot model, so the snapshot documents of a migration must not
  declare indexes.
- The existence check of `replace_many` runs outside the session of the migration.
