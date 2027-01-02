"""Unit tests for the configuration database."""

# The tests intentionally exercise private helpers.
# pylint: disable=protected-access

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock, call
from uuid import uuid4

import kraken_config_models as config_models
import pymongo
import pytest
from kraken_config_models import (
    Channel,
    FunctionCall,
    GenericSensor,
    LabnodeChannel,
    LabnodeSensor,
    TinkerforgeChannel,
    TinkerforgeSensor,
)
from pydantic import BaseModel
from pymongo import AsyncMongoClient

import databases
from async_event_bus import TopicNotRegisteredError, event_bus
from data_types import ChangeType
from database.models import SensorHostModel


class FakeChangeStream:
    """A change stream that yields the given changes and then raises an error or waits forever."""

    def __init__(self, changes, error=None, end=False):
        self.changes = changes
        self.error = error
        self.end = end
        self.resume_token = None

    async def __aenter__(self):
        """Enter the fake change stream context."""
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        """Leave the fake change stream context."""
        return None

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for change in self.changes:
            self.resume_token = change["_id"]
            yield change
        if self.error is not None:
            raise self.error
        if not self.end:
            await asyncio.Event().wait()  # A change stream does not end, unless it is invalidated


class FakeCollection:  # pylint: disable=too-few-public-methods
    """A collection that serves one fake change stream per call to watch()."""

    def __init__(self, change_streams):
        self.change_streams = list(change_streams)
        self.resume_after = []

    async def watch(self, _pipeline, full_document, resume_after):  # pylint: disable=unused-argument
        """Return the next fake change stream and record the resume token used."""
        self.resume_after.append(resume_after)
        return self.change_streams.pop(0)


def fake_model(model_validate=lambda document: document) -> databases.Documents:
    """Create the documents of the collection Test."""
    return databases.Documents(collection=cast(Any, SimpleNamespace(name="Test")), validate=model_validate)


def monitoring_context(collection) -> databases.Context:
    """Create a context, whose database holds the fake collection Test."""
    return databases.Context(topic="test", database=cast(Any, {"Test": collection}))


def delete_change(token):
    """Create a change stream event for a deleted document."""
    return {"_id": token, "operationType": "delete", "documentKey": {"_id": uuid4()}}


def notify_when_opened(context: databases.Context, monkeypatch) -> asyncio.Event:
    """Return an event, that is set, when the change stream of the context was opened."""
    stream_opened = asyncio.Event()
    log_database_error = context._log_database_error

    def log_and_notify(documents, error_code, previous_error_code):
        log_database_error(documents, error_code, previous_error_code)
        if error_code is None:
            stream_opened.set()

    monkeypatch.setattr(context, "_log_database_error", log_and_notify)
    return stream_opened


async def take(generator, count):
    """Read `count` items from an async generator, then close it."""
    items = []
    try:
        async for item in generator:
            items.append(item)
            if len(items) == count:
                break
    finally:
        await generator.aclose()
    return items


@pytest.mark.asyncio
async def test_monitor_database_resumes_after_connection_loss():
    """After a connection loss, the change stream continues from the last processed change."""
    collection = FakeCollection(
        [
            FakeChangeStream([delete_change("token-1")], error=pymongo.errors.AutoReconnect("connection lost")),
            FakeChangeStream([delete_change("token-2")]),
        ]
    )
    context = monitoring_context(collection)

    changes = await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 2), 1)

    assert [change_type for change_type, _ in changes] == [ChangeType.REMOVE, ChangeType.REMOVE]
    assert collection.resume_after == [None, "token-1"]


@pytest.mark.asyncio
async def test_monitor_database_drops_a_resume_token_that_is_no_longer_valid(caplog):
    """If the change stream cannot be resumed from the token, start from scratch instead of retrying forever."""
    collection = FakeCollection(
        [
            FakeChangeStream([delete_change("token-1")], error=pymongo.errors.AutoReconnect("connection lost")),
            FakeChangeStream([], error=pymongo.errors.OperationFailure("history lost", code=286)),
            FakeChangeStream([delete_change("token-2")]),
        ]
    )
    context = monitoring_context(collection)

    with caplog.at_level("ERROR"):
        await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 2), 1)

    assert collection.resume_after == [None, "token-1", None]
    assert "Changes made while disconnected may have been missed" in caplog.text


@pytest.mark.asyncio
async def test_monitor_database_yields_the_id_of_an_invalid_document(caplog):
    """An invalid document is logged and only its id is known. Monitoring continues with the next change."""
    added, replaced = uuid4(), uuid4()
    invalid = {"fullDocument": {"topic": "missing sid"}}
    collection = FakeCollection(
        [
            FakeChangeStream(
                [
                    {"_id": "token-1", "operationType": "insert", "documentKey": {"_id": added}} | invalid,
                    {"_id": "token-2", "operationType": "replace", "documentKey": {"_id": replaced}} | invalid,
                    {"_id": "token-3", "operationType": "insert", "fullDocument": {"sid": 0, "topic": "sensors/test"}},
                ]
            )
        ]
    )
    context = monitoring_context(collection)
    model = fake_model(model_validate=Channel.model_validate)

    with caplog.at_level("ERROR"):
        *invalid_changes, (change_type, document) = await asyncio.wait_for(
            take(context._monitor_database(model, timeout=0), 3), 1
        )

    assert invalid_changes == [(ChangeType.ADD, added), (ChangeType.UPDATE, replaced)]
    assert change_type is ChangeType.ADD
    assert document.topic == "sensors/test"
    assert collection.resume_after == [None]  # The stream was not restarted
    assert str(added) in caplog.text and str(replaced) in caplog.text


# ----------------------------------------------------------------------------------------------------------------------
# The connection and the contexts that serve the configs. The queries run on the MongoDB replica set of the tests (see
# tests/conftest.py), the handling of the errors on mocks.
# ----------------------------------------------------------------------------------------------------------------------


def unauthorized(command: str = "find") -> pymongo.errors.OperationFailure:
    """The error of an operation, that the server refused, because the client is not logged in."""
    message = f"Command {command} requires authentication"
    details: dict[str, Any] = {
        "ok": 0.0,
        "errmsg": message,
        "code": 13,
        "codeName": "Unauthorized",
        "$clusterTime": {"clusterTime": 1797725001, "signature": {"hash": b"secret-hash", "keyId": 42}},
    }
    return pymongo.errors.OperationFailure(message, code=13, details=details)


def offline_database(monkeypatch, clients: int = 1) -> SimpleNamespace:
    """
    Let databases.MongoDb connect to no database. Its clients do not connect, until they are used, and the migration
    and the creation of the indexes are mocks.

    Returns
    -------
    SimpleNamespace
        The `clients` created in turn, whose `close()` is a mock, and the mocks `migrate` and `create_indexes`
    """
    created: list[AsyncMongoClient[dict[str, Any]]] = []
    for _ in range(clients):
        client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient("mongodb://db.example:27017")
        client.close = AsyncMock(wraps=client.close)  # type: ignore[method-assign]
        created.append(client)
    monkeypatch.setattr(databases, "AsyncMongoClient", Mock(side_effect=created))
    mocks = SimpleNamespace(clients=created, migrate=AsyncMock(), create_indexes=AsyncMock())
    monkeypatch.setattr(databases, "migrate", mocks.migrate)
    monkeypatch.setattr(databases.MongoDb, "_MongoDb__drop_outdated_unique_indexes", AsyncMock())
    monkeypatch.setattr(databases.MongoDb, "_MongoDb__create_indexes", mocks.create_indexes)
    return mocks


async def insert(database, document: BaseModel) -> None:
    """Store a document in its collection, like a program, that edits the configs, does."""
    collection = databases.HOSTS if isinstance(document, SensorHostModel) else databases.SENSORS
    await database[collection.name].insert_one(document.model_dump(by_alias=True))


def host_document():
    """A sensor host"""
    return SensorHostModel(
        hostname="192.0.2.1", port=1234, pad=None, driver="generic_ethernet2", reconnect_interval=1, label="Host"
    )


def tinkerforge_document(**kwargs: Any) -> TinkerforgeSensor[TinkerforgeChannel]:
    """A Tinkerforge bricklet"""
    channel = TinkerforgeChannel(sid=0, interval=1, topic="sensors/t", unit="K")
    return TinkerforgeSensor[TinkerforgeChannel].model_validate(
        {"uid": 12345, "channels": [channel], "label": "Bricklet"} | kwargs
    )


def labnode_document(**kwargs: Any) -> LabnodeSensor[LabnodeChannel]:
    """A LabNode"""
    channel = LabnodeChannel(sid=-25, interval=1, topic="sensors/l", unit="K", timeout=1)
    return LabnodeSensor[LabnodeChannel].model_validate({"uid": 1, "channels": [channel], "label": "LabNode"} | kwargs)


def generic_document(**kwargs: Any) -> GenericSensor[Channel]:
    """A generic sensor of a host"""
    on_read = FunctionCall(function="query_number", args=["MEAS?"], kwargs={}, timeout=1)
    return GenericSensor[Channel].model_validate(
        {
            "host": uuid4(),
            "driver": "generic_scpi2",
            "interval": 1,
            "on_read": on_read,
            "channels": [Channel(sid=0, topic="sensors/g", unit="V"), Channel(sid=1, topic="sensors/g1", unit="W")],
            "label": "Sensor",
        }
        | kwargs
    )


# The contexts, the collection they serve, a document, the key a config is queried with, and the topic of the event bus
CONTEXTS = [
    pytest.param(
        databases.HostContext, databases.HOSTS, host_document, lambda doc: doc.id, "db_autodiscovery_sensors", id="host"
    ),
    pytest.param(
        databases.SensorContext,
        databases.SENSORS,
        tinkerforge_document,
        lambda doc: doc.uid,
        "db_tinkerforge_sensors",
        id="tinkerforge",
    ),
    pytest.param(
        databases.SensorContext,
        databases.SENSORS,
        labnode_document,
        lambda doc: doc.id,
        "db_labnode_sensors",
        id="labnode",
    ),
    pytest.param(
        databases.SensorContext,
        databases.SENSORS,
        generic_document,
        lambda doc: doc.host,
        "db_generic_sensors",
        id="generic",
    ),
]


@pytest.mark.parametrize(
    "host,expected",
    [
        ("mongodb://user:secret@db.example:27017/?replicaSet=rs0", "db.example:27017"),
        ("mongodb://user:secret@db.example:27017", "db.example:27017"),
        ("mongodb://db.example:27017", "db.example:27017"),
        ("mongodb://user:secret@db1.example,db2.example:27018/admin?replicaSet=rs0", "db1.example,db2.example:27018"),
        ("mongodb://user:secret@db.example/admin?tls=true&tlsCertificateKeyFilePassword=hidden", "db.example"),
        ("mongodb://db.example?authMechanismProperties=AWS_SESSION_TOKEN:hidden", "db.example"),
        ("mongodb+srv://user:secret@cluster.example/?appName=me@lab", "cluster.example"),
    ],
)
def test_the_hostname_does_not_contain_the_credentials(host, expected):
    """
    The hostname is used in log messages, which are published to the MQTT broker, so the username, the password, the
    database and the options are removed. The options may contain secrets as well.
    """
    assert databases.MongoDb(database="sensor_config", host=host).hostname == expected


@pytest.mark.asyncio
async def test_the_client_is_configured_like_the_database(daemon_database):
    """The client connects to the host of the settings, stores the uuids in the standard format and is closed again."""
    mongodb = databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017")
    async with mongodb:
        assert mongodb.database.name == daemon_database.name
    kwargs = databases.AsyncMongoClient.call_args.kwargs  # type: ignore[attr-defined]
    assert kwargs["host"] == "mongodb://db.example:27017"
    assert kwargs["uuidRepresentation"] == "standard"
    with pytest.raises(AssertionError, match="Not connected"):
        _ = mongodb.database


@pytest.mark.asyncio
async def test_the_unique_indexes_of_the_collections_are_created(daemon_database):
    """The daemon creates the unique indexes of each collection, that the shared collection metadata describes."""
    async with databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017"):
        pass

    for collection in config_models.COLLECTIONS:
        indexes = await daemon_database[collection.name].index_information()
        unique_indexes = {
            name: (tuple(field for field, _ in index["key"]), index.get("partialFilterExpression"))
            for name, index in indexes.items()
            if index.get("unique")
        }
        assert unique_indexes == {
            databases.index_name(index): (index.fields, index.filter) for index in collection.unique_indexes
        }, collection.name


def test_the_names_of_the_indexes_name_their_filter():
    """MongoDB does not allow two indexes with the same name, so the name of a partial index names its filter."""
    assert [databases.index_name(index) for index in config_models.SENSOR.unique_indexes] == [
        "channels.topic_1_enabled_True_channels.topic_exists_True",
        "uid_1_type_tinkerforge",
        "uid_1_type_labnode",
        "host_1_type_generic",
    ]
    assert databases.index_name(config_models.UniqueIndex(("hostname", "port"))) == "hostname_1_port_1"


@pytest.mark.asyncio
async def test_only_one_enabled_host_may_use_a_hostname_and_port(daemon_database):
    """A hostname may move to another device, so a disabled host may keep it. Two enabled hosts may not share it."""
    async with databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017"):
        pass
    host = host_document().model_dump(exclude={"id", "enabled"})

    await insert(daemon_database, SensorHostModel(**host, enabled=True))
    await insert(daemon_database, SensorHostModel(**host, enabled=False))
    await insert(daemon_database, SensorHostModel(**host, enabled=False))
    await insert(daemon_database, SensorHostModel(**{**host, "port": 1235}, enabled=True))
    with pytest.raises(pymongo.errors.DuplicateKeyError):
        await insert(daemon_database, SensorHostModel(**host, enabled=True))


@pytest.mark.asyncio
async def test_only_one_enabled_host_may_use_a_gpib_address(daemon_database):
    """The devices on the GPIB boards have no hostname, so they are told apart by their board and GPIB address."""
    async with databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017"):
        pass
    host: dict[str, Any] = {
        "driver": "linux-gpib",
        "board": 0,
        "pad": 5,
        "reconnect_interval": 1,
        "label": "Multimeter",
    }

    await insert(daemon_database, SensorHostModel(**host))
    await insert(daemon_database, SensorHostModel(**host, enabled=False))
    await insert(daemon_database, SensorHostModel(**{**host, "pad": 6}))
    await insert(daemon_database, SensorHostModel(**{**host, "board": 1}))
    for sad in (None, 0):  # Both disable the secondary address
        with pytest.raises(pymongo.errors.DuplicateKeyError):
            await insert(daemon_database, SensorHostModel.model_validate(host | {"sad": sad}))


@pytest.mark.asyncio
async def test_an_outdated_unique_index_is_replaced(daemon_database, caplog):
    """
    Older versions created a unique index on (hostname, port) of all hosts. It has the same name as the index of the
    enabled hosts, and MongoDB does not create an index with the name of an existing one, that has other options. It is
    replaced, so that the new one only applies to the enabled hosts. Other indexes are kept.
    """
    hosts = daemon_database.SensorHost
    await hosts.create_index([("hostname", 1), ("port", 1)], unique=True)
    await hosts.create_index([("label", 1)])

    with caplog.at_level("WARNING"):
        for _ in range(2):  # The second time, the index is up to date
            async with databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017"):
                pass

    # The index is replaced, and that is logged, once
    (replaced,) = [message for message in caplog.messages if "Replacing the index" in message]
    assert "hostname_1_port_1 of the SensorHost collection" in replaced
    indexes = await hosts.index_information()
    assert "hostname_1_port_1" not in indexes
    assert indexes["hostname_1_port_1_enabled_True_hostname_type_string"]["unique"] is True
    assert indexes["hostname_1_port_1_enabled_True_hostname_type_string"]["partialFilterExpression"] == {
        "enabled": True,
        "hostname": {"$type": "string"},
    }
    assert "label_1" in indexes
    host = host_document().model_dump(exclude={"id", "enabled"})
    for enabled in (True, False, False):
        await insert(daemon_database, SensorHostModel(**host, enabled=enabled))
    with pytest.raises(pymongo.errors.DuplicateKeyError):
        await insert(daemon_database, SensorHostModel(**host, enabled=True))


@pytest.mark.parametrize(
    "error,message",
    [
        (
            pymongo.errors.OperationFailure("failed", 86, {"errmsg": "Index conflict."}),
            "database: Index conflict. Running",
        ),
        (pymongo.errors.OperationFailure("Not allowed."), "database: Not allowed. Running"),
    ],
)
@pytest.mark.asyncio
async def test_the_configs_are_served_if_the_indexes_cannot_be_created(monkeypatch, caplog, error, message):
    """An error while creating the indexes is logged once. The daemon runs without the indexes instead of retrying."""
    database = offline_database(monkeypatch)
    database.create_indexes.side_effect = error

    with caplog.at_level("INFO"):
        async with databases.MongoDb(database="sensor_config", host="mongodb://db.example:27017"):
            pass

    assert caplog.text.count("Cannot create the indexes of the config database") == 1
    assert message in caplog.text
    assert "Successfully connected to database" in caplog.text
    assert database.create_indexes.await_count == 1


@pytest.mark.asyncio
async def test_existing_duplicates_are_logged_and_the_indexes_skipped(daemon_database, caplog):
    """
    MongoDB refuses to create a unique index over duplicates. Enabled hosts, that share a hostname and port, from before
    the index, are logged and do not stop the daemon. The configs are still served.
    """
    host = host_document().model_dump(exclude={"id", "enabled"})
    for label, enabled in (("Old", True), ("New", True), ("Disabled", False)):
        await insert(daemon_database, SensorHostModel(**{**host, "label": label}, enabled=enabled))

    with caplog.at_level("ERROR"):
        async with databases.MongoDb(database=daemon_database.name, host="mongodb://db.example:27017"):
            pass

    # The error names the index, the enabled duplicates and what they share
    (message,) = caplog.messages
    assert "hostname_1_port_1_enabled_True_hostname_type_string of the SensorHost collection" in message
    assert "'Old', 'New'" in message and "Disabled" not in message
    assert "hostname='192.0.2.1', port=1234" in message
    indexes = await daemon_database.SensorHost.index_information()
    assert not any(name.startswith("hostname_1_port_1") for name in indexes)
    assert await daemon_database.SensorHost.count_documents({}) == 3


@pytest.mark.asyncio
async def test_connecting_retries_until_the_database_is_reachable(monkeypatch, caplog):
    """The connection is retried until the database is reachable. The error is logged once."""
    database = offline_database(monkeypatch, clients=3)
    database.migrate.side_effect = [pymongo.errors.AutoReconnect("down"), pymongo.errors.AutoReconnect("down"), None]
    monkeypatch.setattr(databases, "asyncio", SimpleNamespace(sleep=AsyncMock()))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        async with databases.MongoDb(database="sensor_config", host="mongodb://user:secret@db.example:27017"):
            assert [client.close.await_count for client in database.clients] == [1, 1, 0]

    assert database.migrate.await_count == 3
    assert caplog.text.count("Cannot connect to the config database at db.example:27017") == 1
    assert "Successfully connected to database (db.example:27017)" in caplog.text
    assert "secret" not in caplog.text


@pytest.mark.asyncio
async def test_connecting_retries_while_the_login_is_refused(monkeypatch, caplog):
    """A database, that refuses the login or the queries, is tried again every few seconds. It is logged once."""
    database = offline_database(monkeypatch, clients=3)
    database.create_indexes.side_effect = [unauthorized(), unauthorized(), None]
    sleep = AsyncMock()
    monkeypatch.setattr(databases, "asyncio", SimpleNamespace(sleep=sleep))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        async with databases.MongoDb(database="sensor_config", host="mongodb://db.example:27017"):
            # The clients, that were refused, are closed
            assert [client.close.await_count for client in database.clients] == [1, 1, 0]

    assert database.create_indexes.await_count == 3
    errors = [record for record in caplog.records if record.levelname == "ERROR"]
    assert [record.getMessage() for record in errors] == [
        "Worker (MongoDB): Cannot use the config database at db.example:27017: The config database refused"
        " the operation (error code 13). Check the login (CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD) and the"
        " roles of the user. Retrying every 5 s. (Command find requires authentication)"
    ]
    assert errors[0].exc_info is None
    assert "Running without the indexes" not in caplog.text  # A refused login is not taken for a broken index
    assert sleep.await_args_list == [call(databases.RETRY_INTERVAL)] * 2
    assert [client.close.await_count for client in database.clients] == [1, 1, 1]  # Closed when leaving the context


@pytest.mark.asyncio
async def test_connecting_raises_other_failures(monkeypatch):
    """Other failures of the database, e.g. a broken migration, are not retried here. The client is closed."""
    database = offline_database(monkeypatch)
    database.migrate.side_effect = pymongo.errors.OperationFailure("broken")

    with pytest.raises(pymongo.errors.OperationFailure, match="broken"):
        async with databases.MongoDb(database="sensor_config", host="mongodb://db.example:27017"):
            pass

    assert database.clients[0].close.await_count == 1


@pytest.mark.asyncio
async def test_an_invalid_host_is_raised():
    """A host, that is not a MongoDB URI, is a mistake in the settings. It is not retried."""
    with pytest.raises(ValueError, match="Port contains non-digit characters"):
        async with databases.MongoDb(database="sensor_config", host="db.example:port"):
            pass


class FailingQuery:  # pylint: disable=too-few-public-methods
    """A query, that yields some documents and then fails, like a cursor, that loses the connection."""

    def __init__(self, documents, error=None):
        self.documents = documents
        self.error = error

    async def __aiter__(self):
        for document in self.documents:
            yield document
        if self.error is not None:
            raise self.error


@pytest.mark.asyncio
async def test_the_host_context_retries_listing_the_hosts(monkeypatch, caplog):
    """
    If the hosts cannot be listed, the error is logged once, without a traceback, and the query is repeated, until it
    succeeds. A host is only listed once.
    """
    first, second = {"_id": uuid4()}, {"_id": uuid4()}
    queries = [
        FailingQuery([first], error=unauthorized()),
        FailingQuery([], error=unauthorized()),
        FailingQuery([first, second]),
    ]
    hosts = Mock(find=Mock(side_effect=queries))
    sleep = AsyncMock()
    monkeypatch.setattr(databases, "asyncio", SimpleNamespace(sleep=sleep))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        async with databases.HostContext(cast(Any, {"SensorHost": hosts})):
            found = [uuid async for uuid in await event_bus.call("db_autodiscovery_sensors/get")]

    assert found == [first["_id"], second["_id"]]
    assert hosts.find.call_args_list == [call({}, {"_id": True})] * 3  # Only the ids are read
    errors = [record for record in caplog.records if record.levelname == "ERROR"]
    (error,) = errors
    assert error.exc_info is None
    assert "error code 13" in error.getMessage() and "requires authentication" in error.getMessage()
    assert "clusterTime" not in error.getMessage()
    assert caplog.records[-1].levelname == "INFO"  # The recovery is logged
    assert sleep.await_args_list == [call(databases.RETRY_INTERVAL)] * 2


@pytest.mark.asyncio
async def test_the_base_context_must_be_implemented():
    """The base class of the contexts only defines the interface."""
    database = MagicMock()
    context = databases.Context(topic="test", database=database)
    assert context.topic == "test"
    assert context.database is database
    with pytest.raises(NotImplementedError):
        async with context:
            pass
    with pytest.raises(NotImplementedError):
        await context.__aexit__(None, None, None)
    with pytest.raises(NotImplementedError):
        await context.monitor_changes(timeout=1)


@pytest.mark.parametrize(
    "error_code,message",
    [
        (None, "Successfully connected"),
        (-2, "Failure in name resolution"),
        (104, "Database disconnected"),
        (111, "Connection refused"),
        (211, "Initialising replica set"),
        ("resume_token", "there is no token"),
        ("connection reset", "Error while monitoring the database: connection reset"),
    ],
)
def test_database_errors_are_logged_once(error_code, message, caplog):
    """Each error is logged with a description. A repeated error is not logged again."""
    context = databases.Context(topic="test", database=MagicMock())
    with caplog.at_level("INFO"):
        context._log_database_error(databases.HOSTS, error_code, previous_error_code=0)
        context._log_database_error(databases.HOSTS, error_code, previous_error_code=error_code)
    assert caplog.text.count(message) == 1
    assert "Worker (SensorHost database)" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("context_class,documents,document,key,topic", CONTEXTS)
async def test_the_contexts_serve_the_configs(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    mongodb_database, context_class, documents, document, key, topic
):  # pylint: disable=unused-argument
    """On entering, a context offers the configs on the event bus and announces that it is ready."""
    stored = document()
    await insert(mongodb_database, stored)
    context = context_class(mongodb_database)
    status = event_bus.subscribe(f"{topic}/status_update")
    ready = asyncio.ensure_future(anext(status))
    await asyncio.sleep(0)

    async with context:
        assert await asyncio.wait_for(ready, timeout=1) is True
        config = await event_bus.call(f"{topic}/get_config", key(stored))
        assert config == stored.model_dump(exclude={"id", "date_created", "date_modified"}) | {
            "date_created": config["date_created"],
            "date_modified": config["date_modified"],
            "uuid": stored.id,
        }
        assert "id" not in config and list(config)[-1] == "uuid"
        unknown = -1 if isinstance(key(stored), int) else uuid4()
        assert await event_bus.call(f"{topic}/get_config", unknown) is None

    with pytest.raises(TopicNotRegisteredError):
        await event_bus.call(f"{topic}/get_config", key(stored))
    await status.aclose()


@pytest.mark.asyncio
async def test_the_host_context_lists_all_hosts(mongodb_database):
    """The host context lists the ids of all hosts, so that they can be started."""
    hosts = [host_document(), host_document()]
    hosts[1].port = 4321  # (hostname, port) is unique
    for host in hosts:
        await insert(mongodb_database, host)

    async with databases.HostContext(mongodb_database):
        found = [uuid async for uuid in await event_bus.call("db_autodiscovery_sensors/get")]

    assert sorted(found) == sorted(host.id for host in hosts)


@pytest.mark.asyncio
@pytest.mark.parametrize("context_class,documents,document,key,topic", CONTEXTS)
async def test_an_invalid_config_in_the_database_is_not_served(
    mongodb_database, caplog, context_class, documents, document, key, topic
):  # pylint: disable=too-many-arguments,too-many-positional-arguments
    """A stored config, that is not valid, is logged and not served."""
    stored = document()
    await mongodb_database[documents.name].insert_one(stored.model_dump(by_alias=True) | {"date_created": "not a date"})

    with caplog.at_level("ERROR"):
        async with context_class(mongodb_database):
            assert await event_bus.call(f"{topic}/get_config", key(stored)) is None

    assert "date_created" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("context_class,documents,document,key,topic", CONTEXTS)
@pytest.mark.parametrize(
    "errors,returns_config,log",
    [
        ([ValueError("invalid document")], False, "ERROR"),
        ([pymongo.errors.AutoReconnect("down"), pymongo.errors.AutoReconnect("down")], True, "INFO"),
        ([pymongo.errors.OperationFailure("no keys", code=211)] * 2, True, "INFO"),
        ([unauthorized()], False, "ERROR"),
        ([pymongo.errors.PyMongoError("broken")], False, "ERROR"),
    ],
    ids=["invalid", "reconnect", "replica set starting", "failure", "error"],
)
async def test_errors_while_querying_a_config(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    monkeypatch, caplog, context_class, documents, document, key, topic, errors, returns_config, log
):  # pylint: disable=unused-argument
    """
    A config that cannot be read is None. While the database is not available, the query is repeated. Errors are
    logged.
    """
    stored = document()
    monkeypatch.setattr(databases.Context, "_find_one", AsyncMock(side_effect=[*errors, stored]))
    monkeypatch.setattr(databases, "asyncio", SimpleNamespace(sleep=AsyncMock()))  # Not the one pymongo uses

    with caplog.at_level("INFO"):
        async with context_class(MagicMock()):
            config = await event_bus.call(f"{topic}/get_config", key(stored))

    assert (config is not None) == returns_config
    assert caplog.records and caplog.records[-1].levelname == log
    assert all(record.exc_info is None for record in caplog.records), "no traceback"
    assert "clusterTime" not in caplog.text


@pytest.mark.asyncio
async def test_the_host_context_publishes_the_changes(monkeypatch):
    """
    The changes of the hosts are published on the event bus, so that the transports can be replaced. An invalid host is
    published without a config. It is added as well, so that it is served, once it is fixed.
    """
    changed = host_document()
    removed_uuid, invalid_uuid = uuid4(), uuid4()
    context = databases.HostContext(MagicMock())
    published = []
    monkeypatch.setattr(databases.event_bus, "publish", lambda topic, event: published.append((topic, event)))

    async def changes(*_args):
        yield ChangeType.UPDATE, changed
        yield ChangeType.ADD, changed
        yield ChangeType.REMOVE, removed_uuid
        yield ChangeType.ADD, invalid_uuid
        yield ChangeType.UPDATE, invalid_uuid

    monkeypatch.setattr(context, "_monitor_database", changes)
    await context.monitor_changes(timeout=1)

    config = changed.model_dump(exclude={"id"}) | {"uuid": changed.id}
    assert published == [
        (f"nodes/by_uuid/{changed.id}/update", (ChangeType.UPDATE, config)),
        ("db_autodiscovery_sensors/add_host", changed.id),
        (f"nodes/by_uuid/{removed_uuid}/update", (ChangeType.REMOVE, None)),
        ("db_autodiscovery_sensors/add_host", invalid_uuid),
        (f"nodes/by_uuid/{invalid_uuid}/update", (ChangeType.UPDATE, None)),
    ]


@pytest.mark.asyncio
async def test_monitor_database_converts_the_changes():
    """
    Updates, replacements and inserts yield the new document, deletions the uuid. An update, that only sets the time of
    the last change, and other events are skipped.
    """
    removed = uuid4()

    def update(document: str, updated: list[str], removed_fields: list[str], truncated: list[str]) -> dict[str, Any]:
        description = {
            "updatedFields": dict.fromkeys(updated),
            "removedFields": removed_fields,
            "truncatedArrays": [{"field": field, "newSize": 1} for field in truncated],
        }
        return {"operationType": "update", "fullDocument": document, "updateDescription": description}

    collection = FakeCollection(
        [
            FakeChangeStream(
                [
                    {"_id": "token-1"} | update("updated", ["label", "date_modified"], [], []),
                    {"_id": "token-1.1"} | update("saved", ["date_modified"], [], []),
                    {"_id": "token-1.2"} | update("unset", ["date_modified"], ["label"], []),
                    {"_id": "token-1.3"} | update("truncated", ["date_modified"], [], ["channels"]),
                    {"_id": "token-2", "operationType": "replace", "fullDocument": "replaced"},
                    {"_id": "token-3", "operationType": "insert", "fullDocument": "inserted"},
                    {"_id": "token-4", "operationType": "drop"},  # not a change of a document
                    {"_id": "token-5", "operationType": "delete", "documentKey": {"_id": removed}},
                ]
            )
        ]
    )
    context = monitoring_context(collection)

    changes = await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 6), 1)

    assert changes == [
        (ChangeType.UPDATE, "updated"),
        (ChangeType.UPDATE, "unset"),
        (ChangeType.UPDATE, "truncated"),
        (ChangeType.UPDATE, "replaced"),
        (ChangeType.ADD, "inserted"),
        (ChangeType.REMOVE, removed),
    ]


@pytest.mark.asyncio
async def test_monitor_database_continues_after_the_end_of_a_change_stream():
    """If a change stream ends, e.g. because it was invalidated, a new one is opened where the old one ended."""
    collection = FakeCollection(
        [FakeChangeStream([delete_change("token-1")], end=True), FakeChangeStream([delete_change("token-2")])]
    )
    context = monitoring_context(collection)

    await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 2), 1)

    assert collection.resume_after == [None, "token-1"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,message",
    [
        (pymongo.errors.AutoReconnect("[Errno 111] Connection refused"), "Connection refused. Waiting to start."),
        (pymongo.errors.OperationFailure("no keys", code=211), "Initialising replica set"),
        (unauthorized("aggregate"), "(Command aggregate requires authentication)"),
        (pymongo.errors.OperationFailure("index broken", code=1), "(index broken)"),
        (pymongo.errors.AutoReconnect("db.example:27017: connection closed"), "db.example:27017: connection closed"),
        (pymongo.errors.PyMongoError("cursor failed"), "there is no token"),
    ],
)
async def test_monitor_database_reconnects_after_errors(error, message, caplog):
    """Errors of the change stream are logged and the change stream is opened again."""
    collection = FakeCollection([FakeChangeStream([], error=error), FakeChangeStream([delete_change("token-1")])])
    context = monitoring_context(collection)

    with caplog.at_level("ERROR"):
        await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 1), 1)

    assert message in caplog.text
    assert "clusterTime" not in caplog.text and "secret-hash" not in caplog.text
    assert collection.resume_after == [None, None]


@pytest.mark.asyncio
async def test_monitor_database_drops_the_resume_token_if_resuming_fails(caplog):
    """If the change stream fails after changes were processed, it starts from scratch and warns about lost changes."""
    collection = FakeCollection(
        [
            FakeChangeStream([delete_change("token-1")], error=pymongo.errors.PyMongoError("resume failed")),
            FakeChangeStream([delete_change("token-2")]),
        ]
    )
    context = monitoring_context(collection)

    with caplog.at_level("ERROR"):
        await asyncio.wait_for(take(context._monitor_database(fake_model(), timeout=0), 2), 1)

    assert collection.resume_after == [None, None]
    assert "Changes made while disconnected may have been missed" in caplog.text


@pytest.mark.asyncio
async def test_an_update_of_a_document_deleted_since_is_skipped(mongodb_database, monkeypatch, caplog):
    """
    The database looks up the document of an update, when the event is read. If it was deleted meanwhile, only the
    delete is reported. The update is not an invalid document.
    """
    context = databases.SensorContext(mongodb_database)
    stream_opened = notify_when_opened(context, monkeypatch)
    bricklet = tinkerforge_document()
    sensors = mongodb_database[databases.SENSORS.name]

    changes = context._monitor_database(databases.SENSORS, timeout=0)
    reader = asyncio.ensure_future(anext(changes))
    await asyncio.wait_for(stream_opened.wait(), 10)
    await insert(mongodb_database, bricklet)
    await asyncio.wait_for(reader, 10)
    await sensors.update_one({"_id": bricklet.id}, {"$set": {"label": "Renamed"}})
    await sensors.delete_one({"_id": bricklet.id})  # Before the update is read
    change = await asyncio.wait_for(anext(changes), 10)
    await changes.aclose()

    assert change == (ChangeType.REMOVE, bricklet.id)
    assert not caplog.records


@pytest.mark.asyncio
async def test_monitor_database_watches_the_collection_of_the_model(mongodb_database, monkeypatch):
    """The changes of a collection are read from its change stream and validated with the model of each type."""
    context = databases.SensorContext(mongodb_database)
    stream_opened = notify_when_opened(context, monkeypatch)
    bricklet = tinkerforge_document()
    sensors = mongodb_database[databases.SENSORS.name]

    changes = context._monitor_database(databases.SENSORS, timeout=0)
    reader = asyncio.ensure_future(anext(changes))
    await asyncio.wait_for(stream_opened.wait(), 10)
    await insert(mongodb_database, bricklet)
    added_type, added = await asyncio.wait_for(reader, 10)
    await sensors.update_one({"_id": bricklet.id}, {"$set": {"label": "Renamed"}})
    # The document is looked up, when the event is read, so it must not be deleted before
    updated_type, updated = await asyncio.wait_for(anext(changes), 10)
    await sensors.delete_one({"_id": bricklet.id})
    removed = await asyncio.wait_for(anext(changes), 10)
    await changes.aclose()

    assert (added_type, updated_type) == (ChangeType.ADD, ChangeType.UPDATE)
    assert isinstance(added, TinkerforgeSensor) and isinstance(updated, TinkerforgeSensor)
    assert (added.id, added.label, updated.id, updated.label) == (bricklet.id, "Bricklet", bricklet.id, "Renamed")
    assert added.channels == bricklet.channels
    assert removed == (ChangeType.REMOVE, bricklet.id)


@pytest.mark.asyncio
async def test_monitor_database_resumes_a_change_stream_without_changes(mongodb_database, monkeypatch):
    """
    If the connection is lost, before the first change was read, the change stream continues, where it was opened, so
    the changes made while the connection was down are not missed.
    """
    sensors = mongodb_database[databases.SENSORS.name]
    bricklet = tinkerforge_document()
    watch = sensors.watch

    class LostChangeStream:  # pylint: disable=too-few-public-methods
        """A change stream, that loses its connection. A sensor is added, before it is opened again."""

        def __init__(self, change_stream):
            self.resume_token = change_stream.resume_token

        def __aiter__(self):
            return self

        async def __anext__(self):
            await insert(mongodb_database, bricklet)
            raise pymongo.errors.AutoReconnect("connection lost")

    @asynccontextmanager
    async def lost(change_stream):
        async with change_stream:
            yield LostChangeStream(change_stream)

    async def watch_once(*args, **kwargs):
        monkeypatch.setattr(sensors, "watch", watch)
        return lost(await watch(*args, **kwargs))

    monkeypatch.setattr(sensors, "watch", watch_once)
    context = databases.Context(topic="test", database=cast(Any, {databases.SENSORS.name: sensors}))

    ((change_type, added),) = await asyncio.wait_for(
        take(context._monitor_database(databases.SENSORS, timeout=0), 1), 10
    )

    assert (change_type, added.id) == (ChangeType.ADD, bricklet.id)
