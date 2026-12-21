"""Fixtures shared by the tests."""

import copy
import os
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import pymongo
import pytest
import pytest_asyncio
from pymongo import AsyncMongoClient

import databases
from async_event_bus import event_bus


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


# ----------------------------------------------------------------------------------------------------------------------
# A real MongoDB replica set for the tests of the configuration database, e.g. of the queries, transactions, change
# streams and indexes. The tests, that use these fixtures, are marked with @pytest.mark.mongodb. See "Running the tests"
# in the README.
# ----------------------------------------------------------------------------------------------------------------------

# The URI of a MongoDB replica set, e.g. mongodb://127.0.0.1:27017/?directConnection=true. The tests, that need it, are
# skipped without it.
MONGODB_URI_VARIABLE = "KRAKEN_TEST_MONGODB_URI"
# Set to 1 by CI, so that the tests fail instead of being skipped, if the URI is missing
MONGODB_REQUIRED_VARIABLE = "KRAKEN_TEST_MONGODB_REQUIRED"


@pytest.fixture(name="mongodb_uri", scope="session")
def mongodb_uri_fixture() -> str:
    """
    The URI of the MongoDB replica set to test against. Skip the test, if none is configured, unless it is required.
    A MongoDB, that is configured, must be reachable and a replica set, otherwise the tests fail.
    """
    uri = os.environ.get(MONGODB_URI_VARIABLE, "")
    if not uri:
        if os.environ.get(MONGODB_REQUIRED_VARIABLE) == "1":
            pytest.fail(f"{MONGODB_REQUIRED_VARIABLE}=1, but {MONGODB_URI_VARIABLE} is not set")
        pytest.skip(f"Needs a MongoDB replica set: set {MONGODB_URI_VARIABLE}")
    client: pymongo.MongoClient[dict[str, Any]] = pymongo.MongoClient(uri, serverSelectionTimeoutMS=10000)
    try:
        hello = client.admin.command("hello")
    except pymongo.errors.PyMongoError as exc:
        pytest.fail(f"Cannot connect to the MongoDB at {MONGODB_URI_VARIABLE}: {exc}")
    finally:
        client.close()
    if "setName" not in hello:
        pytest.fail(f"The MongoDB at {MONGODB_URI_VARIABLE} is not a replica set, which Kraken needs")
    return uri


@pytest_asyncio.fixture(name="mongodb_client")
async def mongodb_client_fixture(mongodb_uri):
    """A client of the MongoDB replica set, configured like the one of the daemon (see databases.py)."""
    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(mongodb_uri, uuidRepresentation="standard")
    yield client
    await client.close()


@pytest_asyncio.fixture(name="mongodb_database")
async def mongodb_database_fixture(mongodb_client):
    """An empty database with a unique name of its own, that is dropped after the test."""
    name = f"kraken_test_{uuid4().hex}"
    yield mongodb_client[name]
    await mongodb_client.drop_database(name)


@pytest.fixture(name="daemon_database")
def daemon_database_fixture(mongodb_uri, mongodb_database, monkeypatch):
    """
    Connect the daemon (databases.MongoDb) to the replica set of the tests, whatever host it is given, with the other
    options of its client. Returns the database of the test, which the daemon uses, if it is given its name.
    """

    def connect(*, host: str, **kwargs: Any) -> AsyncMongoClient[dict[str, Any]]:  # pylint: disable=unused-argument
        return AsyncMongoClient(mongodb_uri, **kwargs)

    monkeypatch.setattr(databases, "AsyncMongoClient", Mock(side_effect=connect))
    return mongodb_database


def pytest_collection_modifyitems(items):
    """Mark the tests, that use the real MongoDB, so that `-m mongodb` or `-m "not mongodb"` selects them."""
    for item in items:
        if "mongodb_uri" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.mongodb)
