# TODO

## beanie

- [ ] **Remove beanie.** Kraken pins beanie 1.30, which needs motor. beanie 2 replaces motor by the asynchronous client
  of pymongo (`AsyncMongoClient`). Kraken only uses beanie for the documents of the configs (`database/models.py`)
  and their indexes. Port them to pymongo's `AsyncMongoClient`, and the tests, which use mongomock-motor, to `mongod`.

### Problems of the migration runner of beanie

Kraken used the migration runner of beanie 1.30 at first and now has its own (`database/migrations.py`), because of
these problems. All of them are still present in beanie 2.2.0, the latest release.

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
