"""Fixtures shared by the tests."""

import copy

import pytest

from async_event_bus import event_bus


@pytest.fixture(name="tinkerforge_database")
def tinkerforge_database_fixture():
    """Serve the configs of Tinkerforge bricklets over the event bus, like the database does."""
    configs = {}

    async def get_config(uid):
        # The database returns a new document for each query. The sensor changes the config it receives.
        return copy.deepcopy(configs.get(uid))

    event_bus.register("db_tinkerforge_sensors/get_config", get_config)
    yield configs
    event_bus.unregister("db_tinkerforge_sensors/get_config")
