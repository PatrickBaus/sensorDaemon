"""Fixtures shared by the tests."""

import copy
import os
from typing import Any
from uuid import uuid4

import mongomock.collection
import motor.motor_asyncio
import pymongo
import pytest
import pytest_asyncio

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


# ----------------------------------------------------------------------------------------------------------------------
# A real MongoDB for the tests, that mongomock cannot run, e.g. of transactions, change streams and indexes. The tests,
# that use these fixtures, are marked with @pytest.mark.mongodb. See "Running the tests" in the README.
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
    """A motor client of the MongoDB replica set, configured like the one of the daemon (see databases.py)."""
    client: motor.motor_asyncio.AsyncIOMotorClient[dict[str, Any]] = motor.motor_asyncio.AsyncIOMotorClient(
        mongodb_uri, uuidRepresentation="standard"
    )
    yield client
    client.close()


@pytest_asyncio.fixture(name="mongodb_database")
async def mongodb_database_fixture(mongodb_client):
    """An empty database with a unique name of its own, that is dropped after the test."""
    name = f"kraken_test_{uuid4().hex}"
    yield mongodb_client[name]
    await mongodb_client.drop_database(name)


def pytest_collection_modifyitems(items):
    """Mark the tests, that use the real MongoDB, so that `-m mongodb` or `-m "not mongodb"` selects them."""
    for item in items:
        if "mongodb_uri" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.mongodb)
