"""Fixtures shared by the tests."""

import copy
from typing import Any

import mongomock.collection
import pytest

from async_event_bus import event_bus


def _create_indexes(self, indexes, session=None):
    """
    mongomock 4.3 passes only some options of an IndexModel to create_index() and drops the partialFilterExpression,
    which beanie uses to create the partial unique index of the hosts. Pass all options, like MongoDB does.

    Upstream fix: https://github.com/mongomock/mongomock/pull/797 (issue #798). Remove this patch, once a mongomock
    release contains the fix.
    """
    names = []
    for index in indexes:
        options = {key: value for key, value in index.document.items() if key != "key"}
        names.append(self.create_index(index.document["key"].items(), session=session, **options))
    return names


@pytest.fixture(autouse=True)
def mongomock_partial_indexes(monkeypatch):
    """Create the indexes of IndexModels with all their options."""
    monkeypatch.setattr(mongomock.collection.Collection, "create_indexes", _create_indexes)


@pytest.fixture(name="tinkerforge_database")
def tinkerforge_database_fixture():
    """Serve the configs of Tinkerforge bricklets over the event bus, like the database does."""
    configs: dict[Any, Any] = {}

    async def get_config(uid):
        # The database returns a new document for each query. The sensor changes the config it receives.
        return copy.deepcopy(configs.get(uid))

    event_bus.register("db_tinkerforge_sensors/get_config", get_config)
    yield configs
    event_bus.unregister("db_tinkerforge_sensors/get_config")
