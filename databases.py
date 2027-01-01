"""
The connection to the config database and the contexts, that serve the configs of the hosts and of the sensors on the
event bus.
"""

import asyncio
import logging
import re
import socket
from dataclasses import dataclass
from types import TracebackType
from typing import Any, AsyncGenerator, Callable, Self, Unpack
from uuid import UUID, uuid4

import kraken_config_models as config_models
import pymongo
from kraken_config_models import GenericSensor, LabnodeSensor, Sensor, TinkerforgeSensor
from pydantic import BaseModel, ValidationError
from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase

from async_event_bus import event_bus
from data_types import ChangeType
from database.error_messages import AUTHORIZATION_ERRORS, error_reason, format_error
from database.migrations import migrate, watch_schema
from database.models import BaseDocument, SensorHostModel
from database.parameters import DatabaseParams

# The time in seconds to wait, before a query, that failed, is repeated
RETRY_INTERVAL = 5


@dataclass(frozen=True)
class Documents:
    """
    The documents of a collection, that the daemon reads, and how they are validated.

    Parameters
    ----------
    collection: CollectionMetadata
        The collection
    validate: Callable
        Validates a document as it is stored and returns its model. Raises a pydantic.ValidationError, if the document
        is invalid.
    """

    collection: config_models.CollectionMetadata
    validate: Callable[[Any], BaseModel]

    @property
    def name(self) -> str:
        """The name of the collection"""
        return self.collection.name


HOSTS = Documents(config_models.SENSOR_HOST, SensorHostModel.model_validate)
# The sensors of all types. The type of each document selects its model.
SENSORS = Documents(config_models.SENSOR, config_models.SENSOR_ADAPTER.validate_python)


def index_name(index: config_models.UniqueIndex) -> str:
    """
    Return the name of a unique index. It is the name MongoDB generates from the fields, followed by the filter of a
    partial index, because MongoDB does not allow two indexes with the same name, e.g. on the uids of the Tinkerforge
    sensors and on those of the LabNodes.

    Parameters
    ----------
    index: UniqueIndex
        The index

    Returns
    -------
    str
        The name, e.g. ``uid_1_type_tinkerforge`` or ``channels.topic_1_enabled_True_channels.topic_exists_True``
    """
    terms = [f"{field}_1" for field in index.fields]
    for key, value in (index.filter or {}).items():
        if isinstance(value, dict):
            terms += [f"{key}_{operator.lstrip('$')}_{operand}" for operator, operand in value.items()]
        else:
            terms.append(f"{key}_{value}")
    return "_".join(terms)


def unique_index_model(index: config_models.UniqueIndex) -> pymongo.IndexModel:
    """
    Return the definition of a unique index, as described by the metadata of its collection.

    Parameters
    ----------
    index: UniqueIndex
        The index

    Returns
    -------
    pymongo.IndexModel
        The definition of the index
    """
    keys = [(field, pymongo.ASCENDING) for field in index.fields]
    if index.filter is None:
        return pymongo.IndexModel(keys, name=index_name(index), unique=True)
    return pymongo.IndexModel(keys, name=index_name(index), unique=True, partialFilterExpression=index.filter)


def _is_index(existing: dict[str, Any], index: config_models.UniqueIndex) -> bool:
    """Return whether an existing index, as listed by index_information(), is the unique index `index`."""
    return (
        tuple(field for field, _ in existing["key"]) == index.fields
        and existing.get("unique", False) is True
        and existing.get("partialFilterExpression") == index.filter
    )


class MongoDb:
    """
    The connection to the config database. Entering the context connects to the database, migrates it to the schema of
    this version and creates its unique indexes.
    """

    def __init__(self, *, database: str, **kwargs: Unpack[DatabaseParams]) -> None:
        self.__params = kwargs
        self.__database = database
        self.__client: AsyncMongoClient[dict[str, Any]] | None = None
        self.__logger = logging.getLogger(__name__)
        # The name of this instance for the migration lock
        self.__instance_name = f"{socket.gethostname()}/{uuid4()}"

    @property
    def hostname(self) -> str:
        """
        Return the hosts of the connection string with their ports, for the log: without the login, the database and
        the options, which may contain secrets as well, e.g. the password of a TLS key.
        """
        location = self.__params["host"].partition("://")[2]
        # The login ends at the last @ before the options. The hosts end at the database or the options.
        return location.partition("?")[0].rpartition("@")[2].partition("/")[0]

    @property
    def database(self) -> AsyncDatabase[dict[str, Any]]:
        """
        Returns
        -------
        AsyncDatabase
            The config database. Only available while connected.
        """
        assert self.__client is not None, "Not connected"
        return self.__client[self.__database]

    async def __aenter__(self) -> Self:
        try:
            await self.__connect()
        except BaseException:
            await self.__close()
            raise
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.__close()

    async def __close(self) -> None:
        """Close the connection to the database, if any."""
        if self.__client is not None:
            await self.__client.close()
            self.__client = None

    async def __connect(self):
        """
        Connect to the database and initialize it. Retry, while the database is unreachable or refuses the login.
        """
        connection_attempt = 1
        login_error_logged = False
        timeout = 0.5  # in s TODO: Make configurable
        while "database not connected":
            if connection_attempt == 1:
                self.__logger.info(
                    "Worker (MongoDB): Connecting to database (%s).",
                    self.hostname,
                )
            self.__client = AsyncMongoClient(
                **self.__params, serverSelectionTimeoutMS=timeout * 1000, uuidRepresentation="standard"
            )

            database = self.__client[self.__database]
            try:
                await self.__init_database(self.__client, database)
                self.__logger.info(
                    "Worker (MongoDB): Successfully connected to database (%s).",
                    self.hostname,
                )
            except pymongo.errors.AutoReconnect as exc:
                if connection_attempt == 1:
                    self.__logger.error(
                        "Worker (MongoDB): Cannot connect to the config database at %s: %s",
                        self.hostname,
                        format_error(exc, f"Retrying in {timeout} s."),
                    )
                await self.__close()
                await asyncio.sleep(timeout)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code not in AUTHORIZATION_ERRORS:
                    raise
                # The database is reachable, but refuses the login or the queries. Only log the error once and try again
                # less often: a login, that was refused, needs a change of the database or of the settings.
                if not login_error_logged:
                    self.__logger.error(
                        "Worker (MongoDB): Cannot use the config database at %s: %s",
                        self.hostname,
                        format_error(exc, f"Retrying every {RETRY_INTERVAL} s."),
                    )
                    login_error_logged = True
                await self.__close()
                await asyncio.sleep(RETRY_INTERVAL)
                continue
            finally:
                connection_attempt += 1
            break

    async def watch_schema(self, timeout: float) -> None:
        """
        Watch the schema of the database and raise an error, when another instance of Kraken migrated it to a schema
        other than the one of this version.

        Parameters
        ----------
        timeout: float
            The time in seconds to wait after a connection error

        Raises
        ------
        errors.SchemaChangedError
            If the database was migrated to another schema
        """
        await watch_schema(self.database, timeout=timeout)

    async def __init_database(
        self, client: AsyncMongoClient[dict[str, Any]], database: AsyncDatabase[dict[str, Any]]
    ) -> None:
        """
        Migrate the database to the schema of this version, then create the unique indexes of the collections. If an
        index cannot be created, because existing documents violate it, the daemon logs the documents and runs without
        that index, until they are fixed. If the indexes cannot be created for another reason, the daemon logs it and
        runs without them. The configs are served either way.

        Raises
        ------
        errors.MigrationError
            If the database cannot be migrated. The configs are not served from a database with an unknown schema.
        """
        await migrate(client, database, owner=self.__instance_name)
        try:
            await self.__drop_outdated_unique_indexes(database)
            await self.__create_indexes(database)
        except pymongo.errors.OperationFailure as exc:
            if exc.code in AUTHORIZATION_ERRORS:
                raise  # Without a login, the configs cannot be served either. Connecting is retried.
            self.__logger.error(
                "Worker (MongoDB): Cannot create the indexes of the config database: %s Running without the indexes.",
                exc.details.get("errmsg", exc) if exc.details else exc,
            )

    async def __create_indexes(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        """
        Create the unique indexes of the collections read by the daemon. An index, that exists, is kept. An index, that
        existing documents violate, is skipped and the documents are logged. The other indexes are created.

        Raises
        ------
        pymongo.errors.OperationFailure
            If an index cannot be created for another reason
        """
        for collection in config_models.COLLECTIONS:
            existing = await database[collection.name].index_information()
            for index in collection.unique_indexes:
                if any(_is_index(found, index) for found in existing.values()):
                    continue  # It may have another name, e.g. one generated by MongoDB
                try:
                    await database[collection.name].create_indexes([unique_index_model(index)])
                except pymongo.errors.DuplicateKeyError:
                    await self.__log_duplicates(database, collection, index)

    async def __drop_outdated_unique_indexes(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        """
        Drop the indexes on the fields of a unique index of a collection, that are none of the unique indexes of the
        collection metadata, so that they can be created. MongoDB does not replace an index with the same (generated)
        name, e.g. the unique index on (hostname, port) of all hosts, that older versions created, by the one of the
        enabled hosts. Other indexes are kept.
        """
        for collection in config_models.COLLECTIONS:
            indexes = await database[collection.name].index_information()
            for name, index in indexes.items():
                fields = tuple(field for field, _ in index["key"])
                expected = [unique for unique in collection.unique_indexes if unique.fields == fields]
                if not expected or any(_is_index(index, unique) for unique in expected):
                    continue
                self.__logger.warning(
                    "Worker (MongoDB): Replacing the index %s of the %s collection by the unique %s%s.",
                    name,
                    collection.name,
                    "index" if len(expected) == 1 else "indexes",
                    ", and".join(
                        f" of the documents matching {unique.filter}" if unique.filter else " of all documents"
                        for unique in expected
                    ),
                )
                await database[collection.name].drop_index(name)

    async def __log_duplicates(
        self,
        database: AsyncDatabase[dict[str, Any]],
        collection: config_models.CollectionMetadata,
        index: config_models.UniqueIndex,
    ) -> None:
        """
        Log the documents, that prevent a unique index from being created. A field in an array of documents, e.g. the
        topic of a channel, is compared across documents, like MongoDB does. Two channels of the same document do not
        prevent the index.
        """
        # The names of the fields of the group must not contain dots, so they are numbered
        keys = {f"field{number}": field for number, field in enumerate(index.fields)}
        arrays = sorted({field.split(".")[0] for field in index.fields if "." in field})
        cursor = await database[collection.name].aggregate(
            [
                {"$match": index.filter or {}},
                *({"$unwind": f"${array}"} for array in arrays),
                {
                    "$group": {
                        "_id": {key: f"${field}" for key, field in keys.items()},
                        "documents": {"$push": {"_id": "$_id", "label": "$label"}},
                        "ids": {"$addToSet": "$_id"},
                    }
                },
                {"$match": {"ids.1": {"$exists": True}}},
            ]
        )
        async for duplicate in cursor:
            labels = list(
                {document["_id"]: repr(document.get("label")) for document in duplicate["documents"]}.values()
            )
            self.__logger.error(
                "Worker (MongoDB): Cannot create the unique index %s of the %s collection. The configs %s share %s."
                " Running without the index until the duplicates are fixed.",
                index_name(index),
                collection.name,
                ", ".join(labels),
                ", ".join(f"{keys[key]}={value!r}" for key, value in duplicate["_id"].items()),
            )


class Context:  # pylint: disable=too-few-public-methods
    """
    The base class of the contexts. A context serves the configs of a collection on the event bus while it is entered.
    """

    # MongoDB error codes raised when a change stream cannot be resumed from a resume token:
    # 280 = ChangeStreamFatalError, 286 = ChangeStreamHistoryLost
    RESUME_TOKEN_LOST_ERRORS = (280, 286)

    @property
    def topic(self) -> str:
        """
        Returns
        -------
        str
            The event bus topic of the context
        """
        return self.__topic

    @property
    def database(self) -> AsyncDatabase[dict[str, Any]]:
        """
        Returns
        -------
        AsyncDatabase
            The config database the context reads from.
        """
        return self.__database

    def __init__(self, topic: str, database: AsyncDatabase[dict[str, Any]]) -> None:
        self.__topic = topic
        self.__database = database
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        raise NotImplementedError

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        raise NotImplementedError

    def _log_database_error(
        self,
        documents: Documents,
        error_code: str | int | None,
        previous_error_code: str | int | None,
    ):
        if error_code == previous_error_code:
            return  # Only log an error once

        database_name = documents.name

        if error_code is None:
            self.__logger.info("Worker (%s database): Successfully connected.", database_name)
        elif error_code == -2:
            self.__logger.error("Worker (%s database): Failure in name resolution. Retrying.", database_name)
        elif error_code == 104:
            self.__logger.error("Worker (%s database): Database disconnected. Waiting to restart.", database_name)
        elif error_code == 111:
            self.__logger.error("Worker (%s database): Connection refused. Waiting to start.", database_name)
        elif error_code == 211:
            self.__logger.error("Worker (%s database): Initialising replica set. Waiting to start.", database_name)
        elif error_code == "resume_token":
            self.__logger.error(
                "Worker (%s database): Cannot resume Mongo DB change stream, there is no token. Starting from scratch.",
                database_name,
            )
        elif error_code == "resume_token_lost":
            self.__logger.error(
                "Worker (%s database): Cannot resume Mongo DB change stream from the last known position. Changes made"
                " while disconnected may have been missed. Starting from scratch.",
                database_name,
            )
        else:
            # The reason, what happens next and the details of the error, see database.error_messages
            self.__logger.error(
                "Worker (%s database): Error while monitoring the database: %s", database_name, error_code
            )

    async def monitor_changes(self, timeout: float) -> None:
        """
        Publish the changes of the collection on the event bus. Called by the DatabaseManager.

        Parameters
        ----------
        timeout: float
            The time in seconds to wait after a connection error.
        """
        raise NotImplementedError

    async def _find_one(self, documents: Documents, query: dict[str, Any]) -> BaseModel | None:
        """
        Find a document of a collection.

        Parameters
        ----------
        documents: Documents
            The collection to query
        query: dict
            The query filter

        Returns
        -------
        BaseModel or None
            The document found or None, if there is none

        Raises
        ------
        pydantic.ValidationError
            If the document found is not valid
        pymongo.errors.PyMongoError
            If the database cannot be queried
        """
        document = await self.__database[documents.name].find_one(query)
        return None if document is None else documents.validate(document)

    async def _query(self, documents: Documents, query: dict[str, Any], name: str) -> BaseModel | None:
        """
        Find the config of a device. While the database is not available, the query is repeated. An invalid config and
        the other errors are logged and return None.

        Parameters
        ----------
        documents: Documents
            The collection to query
        query: dict
            The query filter
        name: str
            What is queried, for the log messages, e.g. "Tinkerforge device 42"

        Returns
        -------
        BaseModel or None
            The config or None, if there is none or it cannot be read
        """
        connection_attempt = 0
        while "not connected":
            connection_attempt += 1
            try:
                return await self._find_one(documents, query)
            except ValueError as exc:  # A pydantic.ValidationError
                self.__logger.error("Invalid configuration of %s. Ignoring the configuration. Error: %s", name, exc)
                return None
            except pymongo.errors.AutoReconnect:
                # TODO: Do not query again. Wait for a message from the database
                if connection_attempt == 1:
                    self.__logger.info(
                        "Waiting for the %s database to come back online. Query for %s on hold.", documents.name, name
                    )
                await asyncio.sleep(0.5)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code == 211:  # Cache Reader No keys found for HMAC that is valid for time
                    if connection_attempt == 1:
                        self.__logger.info(
                            "Waiting for the %s database to come back online. Query for %s on hold.",
                            documents.name,
                            name,
                        )
                    await asyncio.sleep(0.5)
                    continue
                self.__logger.error("Error while querying the %s database: %s", documents.name, format_error(exc))
                return None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying the %s database: %s", documents.name, format_error(exc))
                return None
        assert False, "unreachable"

    @staticmethod
    def _config(document: BaseModel) -> dict[str, Any]:
        """
        Return the config of a device, as the drivers use it: the fields of its model, with the id as `uuid`.

        Parameters
        ----------
        document: BaseModel
            The model of the document

        Returns
        -------
        dict
            The config
        """
        config = document.model_dump()
        # The id is called uuid throughout the program, because `id` is a builtin of Python. This moves it to the end
        # of the dict.
        config["uuid"] = config.pop("id")
        return config

    @staticmethod
    def _parse_change(documents: Documents, change: dict[str, Any]) -> tuple[ChangeType, UUID | BaseModel] | None:
        """
        Convert a change stream event to a change type and either the new document or the uuid of the deleted
        document.

        Parameters
        ----------
        documents: Documents
            The collection monitored
        change: dict
            The change stream event

        Returns
        -------
        tuple of ChangeType and UUID or BaseModel or None
            The change or None if the event type is not relevant

        Raises
        ------
        pydantic.ValidationError
            If the changed document is not valid
        """
        if change["operationType"] == "delete":
            return ChangeType.REMOVE, change["documentKey"]["_id"]
        if change["operationType"] in ("update", "replace"):
            return ChangeType.UPDATE, documents.validate(change["fullDocument"])
        if change["operationType"] == "insert":
            return ChangeType.ADD, documents.validate(change["fullDocument"])
        return None

    async def _monitor_database(
        self, documents: Documents, timeout: float
    ) -> AsyncGenerator[tuple[ChangeType, UUID | BaseModel], None]:
        """
        Monitor all changes made to a collection.

        Parameters
        ----------
        documents: Documents
            The collection to be monitored
        timeout: float
            The timeout in seconds to wait after a connection error.

        Yields
        -------
        tuple of ChangeType and UUID or BaseModel
            The type of change and either the new document or the UUID of the deleted document
        """
        resume_token = None
        previous_error_code: str | int | None = None
        # MongoDB does not allow changing the _id of a document. It can only be removed and created again, so a config
        # is safely identified by it.
        pipeline: list[dict[str, dict[str, str]]] = []
        collection = self.__database[documents.name]
        while "loop not cancelled":
            try:
                async with await collection.watch(
                    pipeline, full_document="updateLookup", resume_after=resume_token
                ) as change_stream:
                    # The position, at which the change stream was opened. Without it, the changes made after a
                    # connection loss, that happens before the first change, would be missed.
                    resume_token = change_stream.resume_token
                    previous_error_code = None
                    self._log_database_error(documents, previous_error_code, 0)
                    async for change in change_stream:
                        try:
                            parsed_change = self._parse_change(documents, change)
                        except ValidationError as exc:
                            # An invalid document must not stop the monitoring of the whole database. Skip it.
                            self.__logger.error(
                                "Worker (%s database): Ignoring invalid document %s. Error: %s",
                                documents.name,
                                change.get("documentKey", {}).get("_id"),
                                exc,
                            )
                        else:
                            if parsed_change is not None:
                                yield parsed_change
                        # Remember the position in the change stream after each processed change, so that the changes
                        # made while the connection is down are replayed after reconnecting.
                        resume_token = change_stream.resume_token

                    resume_token = change_stream.resume_token
            except pymongo.errors.AutoReconnect as exc:
                error = re.search(r"\[Errno ([+-]?\d+)\]", str(exc))
                error_code: str | int = (
                    format_error(exc, f"Reconnecting in {timeout:.2f} s.") if error is None else int(error.group(1))
                )
                self._log_database_error(documents, error_code, previous_error_code)
                previous_error_code = error_code
                await asyncio.sleep(timeout)
            except pymongo.errors.OperationFailure as exc:
                if exc.code in self.RESUME_TOKEN_LOST_ERRORS:
                    # The change stream cannot be resumed from the token, because the oplog no longer contains it.
                    # Start from scratch instead of retrying with the same token forever.
                    resume_token = None
                    error_code = "resume_token_lost"
                else:
                    error_code = exc.code if exc.code == 211 else format_error(exc, f"Reconnecting in {timeout:.2f} s.")
                self._log_database_error(documents, error_code, previous_error_code)
                previous_error_code = error_code
                await asyncio.sleep(timeout)
            except pymongo.errors.PyMongoError:
                # The change stream failed with an error, that it cannot recover from, or it could not be resumed
                if resume_token is None:
                    # The change stream failed before it had a resume token
                    error_code = "resume_token"
                else:
                    # The resume attempt failed. Do not retry with the same token forever.
                    resume_token = None
                    error_code = "resume_token_lost"
                self._log_database_error(documents, error_code, previous_error_code)
                previous_error_code = error_code

                await asyncio.sleep(timeout)


class HostContext(Context):
    """
    The context of the host configs. It lists the hosts and serves their configs over the event bus, monitors the
    changes of the collection and publishes them onto the event bus.
    """

    def __init__(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        super().__init__(topic="db_autodiscovery_sensors", database=database)
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        event_bus.register(self.topic + "/get", self.__get_sensors)
        event_bus.register(self.topic + "/get_config", self.__get_sensor_config)
        event_bus.publish(self.topic + "/status_update", True)  # TODO: use a proper event
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        event_bus.unregister(self.topic + "/get")
        event_bus.unregister(self.topic + "/get_config")

    async def __get_sensors(self) -> AsyncGenerator[UUID, None]:
        """
        Get the ids of all hosts from the database. If the database cannot be read, the error is logged once and the
        query is repeated, until it succeeds. A host is only listed once.

        Yields
        -------
        UUID
            The unique id of the host
        """
        listed: set[UUID] = set()
        previous_error: str | None = None
        while "hosts not listed":
            try:
                async for document in self.database[HOSTS.name].find({}, {"_id": True}):
                    host = BaseDocument.model_validate(document)
                    if host.id not in listed:
                        listed.add(host.id)
                        yield host.id
            except pymongo.errors.PyMongoError as exc:
                # Only log the error, when its reason changes
                if error_reason(exc) != previous_error:
                    self.__logger.error(
                        "Error while listing the hosts of the database: %s",
                        format_error(exc, f"Retrying every {RETRY_INTERVAL} s."),
                    )
                    previous_error = error_reason(exc)
                await asyncio.sleep(RETRY_INTERVAL)
                continue
            if previous_error is not None:
                self.__logger.info("Listed the hosts of the database.")
            return

    async def __get_sensor_config(self, uuid: UUID) -> dict[str, Any] | None:
        """
        Get the config of a host from the database.

        Parameters
        ----------
        uuid: UUID
            The id of the host

        Returns
        -------
        dict or None
            A dictionary that contains the configuration of the host. None, if there is none or it is invalid.
        """
        host = await self._query(HOSTS, {"_id": uuid}, f"host {uuid}")
        return None if host is None else self._config(host)

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(HOSTS, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.UPDATE:
                assert isinstance(change, SensorHostModel)
                change_dict = self._config(change)
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/update", change_dict)
            elif change_type == ChangeType.ADD:
                assert isinstance(change, SensorHostModel)
                event_bus.publish(f"{self.topic}/add_host", change.id)
            else:  # ChangeType.REMOVE
                # A deleted document only carries its id
                assert isinstance(change, UUID)
                event_bus.publish(f"nodes/by_uuid/{change}/update", None)


class SensorContext(Context):
    """
    The context manager of the shared sensor collection. It serves the configs of the sensors of each type over the
    event bus, monitors the changes of the collection and publishes them onto the event bus, in the form the drivers of
    the type of the sensor expect.

    A sensor, whose type changes, is removed and added again with its new type. So is a generic sensor, whose host or
    driver changes, and one, that no driver listens for, e.g. because its config was invalid: the transport of its host
    creates its driver. A change, that leaves the config of a sensor unchanged, e.g. of the fields of another program,
    which the models of the daemon do not know, is not published, so that the sensor is not reconfigured.
    """

    # The topics of the event bus, that serve the configs of the sensors of each type
    TOPICS = {
        "tinkerforge": "db_tinkerforge_sensors",
        "labnode": "db_labnode_sensors",
        "generic": "db_generic_sensors",
    }

    def __init__(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        super().__init__(topic="db_sensors", database=database)
        # The config of each sensor, that was served or published last, by the id of the sensor, without the time of
        # the last change. It is compared to the config of a change.
        self.__configs: dict[UUID, dict[str, Any]] = {}

    async def __aenter__(self) -> Self:
        event_bus.register(self.TOPICS["tinkerforge"] + "/get_config", self.__get_tinkerforge_config)
        event_bus.register(self.TOPICS["labnode"] + "/get_config", self.__get_labnode_config)
        event_bus.register(self.TOPICS["generic"] + "/get_config", self.__get_generic_config)
        for topic in self.TOPICS.values():
            event_bus.publish(topic + "/status_update", True)  # TODO: use a proper event
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        for topic in self.TOPICS.values():
            event_bus.unregister(topic + "/get_config")

    @staticmethod
    def _compared(sensor: Sensor) -> dict[str, Any]:
        """The fields of a sensor, that its drivers use. The time of the last change is left out."""
        return sensor.model_dump(exclude={"date_modified"})

    async def __get_config(self, query: dict[str, Any], name: str) -> dict[str, Any] | None:
        """
        Get the config of a sensor from the database.

        Parameters
        ----------
        query: dict
            The query filter, including the type of the sensor
        name: str
            What is queried, for the log messages

        Returns
        -------
        dict or None
            The config of the sensor. None, if there is none or it is invalid.
        """
        sensor = await self._query(SENSORS, query, name)
        if sensor is None:
            return None
        assert isinstance(sensor, (TinkerforgeSensor, LabnodeSensor, GenericSensor))
        self.__configs[sensor.id] = self._compared(sensor)
        return self._config(sensor)

    async def __get_tinkerforge_config(self, uid: int) -> dict[str, Any] | None:
        """
        Get the config of a Tinkerforge brick or bricklet.

        Parameters
        ----------
        uid: int
            The Tinkerforge uid of the brick/bricklet

        Returns
        -------
        dict or None
            The config of the sensor. None, if there is none or it is invalid.
        """
        return await self.__get_config({"type": "tinkerforge", "uid": uid}, f"Tinkerforge device {uid}")

    async def __get_labnode_config(self, uuid: UUID) -> dict[str, Any] | None:
        """
        Get the config of a LabNode. A LabNode uses its own uuid as the id of its config.

        Parameters
        ----------
        uuid: UUID
            The uuid of the LabNode

        Returns
        -------
        dict or None
            The config of the sensor. None, if there is none or it is invalid.
        """
        return await self.__get_config({"_id": uuid, "type": "labnode"}, f"LabNode device {uuid}")

    async def __get_generic_config(self, host: UUID) -> dict[str, Any] | None:
        """
        Get the config of the generic sensor of a host.

        Parameters
        ----------
        host: UUID
            The id of the host

        Returns
        -------
        dict or None
            The config of the sensor. None, if there is none or it is invalid.
        """
        return await self.__get_config({"type": "generic", "host": host}, f"the generic device of host {host}")

    @staticmethod
    def _publish_remove(uuid: UUID) -> None:
        """
        Remove the config of a sensor from its drivers. A deleted document only carries its id, so the removal is
        published in the form of each type: the Tinkerforge sensors listen to `remove`, the others get None as their new
        config. Nothing else listens to the topics of the id of a sensor.
        """
        event_bus.publish(f"nodes/by_uuid/{uuid}/remove", None)
        event_bus.publish(f"nodes/by_uuid/{uuid}/update", None)

    def _publish(self, change_type: ChangeType, sensor: Sensor) -> None:
        """Publish a new or changed config in the form, that the drivers of the type of the sensor expect."""
        config = self._config(sensor)
        if isinstance(sensor, TinkerforgeSensor):
            # The uid may have changed: the bricklet with the old uid drops the config, the one with the new uid,
            # if any, takes it
            event_bus.publish(f"nodes/by_uuid/{sensor.id}/remove", None)
            event_bus.publish(f"nodes/tinkerforge/{sensor.uid}/update", config)
        elif isinstance(sensor, LabnodeSensor):
            event_bus.publish(
                f"nodes/by_uuid/{sensor.id}/{'add' if change_type == ChangeType.ADD else 'update'}", config
            )
        elif change_type == ChangeType.ADD:
            # A new generic sensor is created by the transport of its host
            event_bus.publish(f"nodes/by_uuid/{sensor.host}/add", config)
        else:
            event_bus.publish(f"nodes/by_uuid/{sensor.id}/update", config)

    @staticmethod
    def _is_replaced(previous: dict[str, Any] | None, sensor: Sensor) -> bool:
        """
        Return whether a changed sensor needs new drivers: its type changed, or it is a generic sensor, that cannot take
        the change in place. The driver of a generic sensor is created by the transport of its host, when the sensor is
        added, and listens to the updates of the sensor from then on. So the sensor is added again, if its host or
        driver changed, if they are not known, or if no driver listens, e.g. because the config of the sensor was
        invalid, when its host was connected.

        Parameters
        ----------
        previous: dict or None
            The config of the sensor, that was served or published last. None, if there is none.
        sensor: Sensor
            The changed sensor
        """
        if previous is not None and previous["type"] != sensor.type:
            return True
        if not isinstance(sensor, GenericSensor):
            return False
        return (
            previous is None
            or (previous["host"], previous["driver"]) != (sensor.host, sensor.driver)
            or not event_bus.has_subscribers(f"nodes/by_uuid/{sensor.id}/update")
        )

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(SENSORS, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.REMOVE:
                # A deleted document only carries its id
                assert isinstance(change, UUID)
                self.__configs.pop(change, None)
                self._publish_remove(change)
                continue
            assert isinstance(change, (TinkerforgeSensor, LabnodeSensor, GenericSensor))
            previous = self.__configs.get(change.id)
            compared = self._compared(change)
            replaced = change_type == ChangeType.UPDATE and self._is_replaced(previous, change)
            if change_type == ChangeType.UPDATE and compared == previous and not replaced:
                continue  # Nothing the daemon uses has changed
            self.__configs[change.id] = compared
            if replaced:
                # The drivers of the sensor drop the config, then the sensor is added like a new one
                self._publish_remove(change.id)
                change_type = ChangeType.ADD
            self._publish(change_type, change)


CONTEXTS = {
    HostContext,
    SensorContext,
}
