# TODO

## beanie (migrations)

Problems found in beanie 1.30 while adding the migrations of the configuration database (`database/migrations.py`).
All of them are still present in beanie 2.2.0, the latest release. They should be fixed in beanie. Remove the
workarounds in Kraken once a fixed release is used.

- [ ] **Upgrade to beanie 2.x.** Kraken pins beanie 1.30. beanie 2 replaces motor by the asynchronous client of pymongo
  (`AsyncMongoClient`), so the database code and the tests, which use mongomock-motor, must be ported.
- [ ] **An unknown migration in `migrations_log` re-runs every migration.** `MigrationNode.build` treats a name it
  does not know as "nothing applied" and silently re-applies the whole chain. Kraken refuses to start against such a
  database, the `beanie migrate` CLI does not.
- [ ] **The progress is recorded outside the transaction.** The log is updated after the commit, by deleting and then
  inserting the entry, which is not atomic. A crash in between applies the migration again, so migrations must be safe
  to apply twice.
- [ ] **`DBHandler` only accepts a bare URI** and keeps the client as global class state. Credentials and
  `uuidRepresentation` cannot be passed, so Kraken sets `DBHandler.client` and `DBHandler.database` directly.
- [ ] **No locking.** Concurrent runs are not prevented, neither by the runner nor by the CLI. Kraken uses its own lease
  in the `migrations_lock` collection.
- [ ] `run_migrations` calls `init_beanie` on every snapshot model, so the snapshot documents of a migration must not
  declare indexes.
- [ ] The existence check of `replace_many` runs outside the session of the migration.
