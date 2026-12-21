"""
The database abstraction layer that handles all application-specific tasks of
the databases.
"""

import asyncio
import logging
import re
import socket
from types import TracebackType
from typing import Any, AsyncGenerator, Self, Unpack
from uuid import UUID, uuid4

import kraken_config_models as config_models
import pymongo
from pydantic import ValidationError
from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase

from async_event_bus import event_bus
from data_types import ChangeType
from database.error_messages import AUTHORIZATION_ERRORS, error_reason, format_error
from database.migrations import migrate, watch_schema
from database.models import (
    BaseDocument,
    DeviceDocument,
    GenericSensorModel,
    LabnodeSensorModel,
    SensorHostModel,
    TinkerforgeSensorModel,
)
from database.parameters import DatabaseParams

# The documents of the collections read by the daemon
DOCUMENT_MODELS: list[type[DeviceDocument]] = [
    SensorHostModel,
    TinkerforgeSensorModel,
    LabnodeSensorModel,
    GenericSensorModel,
]


# The time in seconds to wait, before a query, that failed, is repeated
RETRY_INTERVAL = 5


def unique_indexes(collection: config_models.CollectionMetadata) -> list[pymongo.IndexModel]:
    """
    Return the unique index of a collection, as described by its metadata.

    Parameters
    ----------
    collection: CollectionMetadata
        The collection

    Returns
    -------
    list of pymongo.IndexModel
        The unique index
    """
    keys = [(field, pymongo.ASCENDING) for field in collection.unique_fields]
    if collection.unique_filter is None:
        return [pymongo.IndexModel(keys, unique=True)]
    return [pymongo.IndexModel(keys, unique=True, partialFilterExpression=collection.unique_filter)]


class MongoDb:
    """
    The Mongo DB abstraction for the settings database.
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
        """Return the hostname including the port. Strips usernames and passwords."""
        # strip usernames and passwords
        last_occurance = self.__params["host"].rfind("/?")
        return self.__params["host"][
            self.__params["host"].find("@") + 1 : last_occurance if last_occurance >= 0 else len(self.__params["host"])
        ]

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
        Connect to the database. Retries if not successful.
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
                    # Only log the error once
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
        Migrate the database to the schema of this version, then create the unique indexes of the collections. If the
        indexes cannot be created, e.g. because existing documents violate a unique index, the daemon logs the reason
        and runs without creating the indexes, until it is fixed. The configs are served either way.

        Raises
        ------
        errors.MigrationError
            If the database cannot be migrated. The configs are not served from a database with an unknown schema.
        """
        await migrate(client, database, owner=self.__instance_name)
        try:
            await self.__drop_outdated_unique_indexes(database)
            await self.__create_indexes(database)
        except pymongo.errors.DuplicateKeyError:
            await self.__log_duplicates(database)
        except pymongo.errors.OperationFailure as exc:
            if exc.code in AUTHORIZATION_ERRORS:
                raise  # Without a login, the configs cannot be served either. Connecting is retried.
            self.__logger.error(
                "Worker (MongoDB): Cannot create the indexes of the config database: %s Running without the indexes.",
                exc.details.get("errmsg", exc) if exc.details else exc,
            )

    @staticmethod
    async def __create_indexes(database: AsyncDatabase[dict[str, Any]]) -> None:
        """
        Create the unique indexes of the collections read by the daemon. An index, that exists, is kept.

        Raises
        ------
        pymongo.errors.DuplicateKeyError
            If existing documents violate a unique index
        pymongo.errors.OperationFailure
            If an index cannot be created for another reason
        """
        for document_model in DOCUMENT_MODELS:
            collection = document_model.collection
            await database[collection.name].create_indexes(unique_indexes(collection))

    async def __drop_outdated_unique_indexes(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        """
        Drop the indexes on the unique fields of a collection, that differ from the unique index of the collection
        metadata, so that it can be created. MongoDB does not replace an index with the same (generated) name, e.g.
        the unique index on (hostname, port) of all hosts, that older versions created, by the one of the enabled hosts.
        Other indexes are kept.
        """
        for collection in config_models.COLLECTIONS:
            indexes = await database[collection.name].index_information()
            for name, index in indexes.items():
                if tuple(field for field, _ in index["key"]) != collection.unique_fields:
                    continue
                if (index.get("unique", False), index.get("partialFilterExpression")) == (
                    True,
                    collection.unique_filter,
                ):
                    continue
                self.__logger.warning(
                    "Worker (MongoDB): Replacing the index %s of the %s collection by the unique index%s.",
                    name,
                    collection.name,
                    f" of the documents matching {collection.unique_filter}" if collection.unique_filter else "",
                )
                await database[collection.name].drop_index(name)

    async def __log_duplicates(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        """Log the documents, that prevent the unique indexes from being created."""
        for collection in config_models.COLLECTIONS:
            cursor = await database[collection.name].aggregate(
                [
                    {"$match": collection.unique_filter or {}},
                    {
                        "$group": {
                            "_id": {field: f"${field}" for field in collection.unique_fields},
                            "labels": {"$push": "$label"},
                            "count": {"$sum": 1},
                        }
                    },
                    {"$match": {"count": {"$gt": 1}}},
                ]
            )
            duplicates = await cursor.to_list(None)
            for duplicate in duplicates:
                self.__logger.error(
                    "Worker (MongoDB): Cannot create the unique index of the %s collection. The configs %s share %s."
                    " Running without the indexes until the duplicates are fixed.",
                    collection.name,
                    ", ".join(repr(label) for label in duplicate["labels"]),
                    ", ".join(f"{field}={value!r}" for field, value in duplicate["_id"].items()),
                )


class Context:  # pylint: disable=too-few-public-methods
    """
    The database context used by all config databases.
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
            The event_bus topic the context is registered to.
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
        database_model: type[DeviceDocument],
        error_code: str | int | None,
        previous_error_code: str | int | None,
    ):
        if error_code == previous_error_code:
            return  # Only log an error once

        database_name = self._database_name(database_model)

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
        Will be called by the DatabaseManager context manager to produce a stream of database changes
        """
        raise NotImplementedError

    @staticmethod
    def _database_name(database_model: type[DeviceDocument]) -> str:
        """Return the name of the database 'table' for log messages."""
        return database_model.collection.name

    async def _find_one(self, database_model: type[DeviceDocument], query: dict[str, Any]) -> DeviceDocument | None:
        """
        Find a document of a database table.

        Parameters
        ----------
        database_model: type[DeviceDocument]
            The database model of the table to query
        query: dict
            The query filter

        Returns
        -------
        DeviceDocument or None
            The document found or None, if there is none

        Raises
        ------
        pydantic.ValidationError
            If the document found is not a valid `database_model`
        pymongo.errors.PyMongoError
            If the database cannot be queried
        """
        document = await self.__database[database_model.collection.name].find_one(query)
        return None if document is None else database_model.model_validate(document)

    @staticmethod
    def _parse_change(
        database_model: type[DeviceDocument], change: dict[str, Any]
    ) -> tuple[ChangeType, UUID | DeviceDocument] | None:
        """
        Convert a change stream event to a change type and either the new document or the uuid of the deleted
        document.

        Parameters
        ----------
        database_model: type[DeviceDocument]
            The database model of the table monitored
        change: dict
            The change stream event

        Returns
        -------
        tuple of ChangeType and UUID or DeviceDocument or None
            The change or None if the event type is not relevant

        Raises
        ------
        pydantic.ValidationError
            If the changed document is not a valid `database_model`
        """
        if change["operationType"] == "delete":
            return ChangeType.REMOVE, change["documentKey"]["_id"]
        if change["operationType"] in ("update", "replace"):
            return ChangeType.UPDATE, database_model.model_validate(change["fullDocument"])
        if change["operationType"] == "insert":
            return ChangeType.ADD, database_model.model_validate(change["fullDocument"])
        return None

    async def _monitor_database(
        self, database_model: type[DeviceDocument], timeout: float
    ) -> AsyncGenerator[tuple[ChangeType, UUID | DeviceDocument], None]:
        """
        Monitor all changes made to a certain database table.

        Parameters
        ----------
        database_model: type[DeviceDocument]
            The database model of the table to be monitored
        timeout: float
            The timeout in seconds to wait after a connection error.

        Yields
        -------
        tuple of ChangeType and UUID or DeviceDocument
            An iterator that yields the type of change and either the new DeviceDocument or the UUID of the deleted
            device
        """
        resume_token = None
        previous_error_code: str | int | None = None
        # To watch only for certain events, use:
        # pipeline = [{'$match': {'operationType': {'$in': ["insert", "update", "delete"]}}}]
        # In a Mongo DB the __id cannot be updated. It can only be removed and recreated. It is therefore safe to link
        # all configs to this uuid.
        pipeline: list[dict[str, dict[str, str]]] = []
        collection = self.__database[database_model.collection.name]
        while "loop not cancelled":
            try:
                async with await collection.watch(
                    pipeline, full_document="updateLookup", resume_after=resume_token
                ) as change_stream:
                    previous_error_code = None
                    self._log_database_error(database_model, previous_error_code, 0)
                    async for change in change_stream:
                        try:
                            parsed_change = self._parse_change(database_model, change)
                        except ValidationError as exc:
                            # An invalid document must not stop the monitoring of the whole database. Skip it.
                            self.__logger.error(
                                "Worker (%s database): Ignoring invalid document %s. Error: %s",
                                self._database_name(database_model),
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
                self._log_database_error(database_model, error_code, previous_error_code)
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
                self._log_database_error(database_model, error_code, previous_error_code)
                previous_error_code = error_code
                await asyncio.sleep(timeout)
            except pymongo.errors.PyMongoError:
                # The ChangeStream encountered an unrecoverable error or the
                # resume attempt failed to recreate the cursor.
                if resume_token is None:
                    # There is no usable resume token because there was a
                    # failure during ChangeStream initialization.
                    error_code = "resume_token"
                else:
                    # The resume attempt failed. Do not retry with the same token forever.
                    resume_token = None
                    error_code = "resume_token_lost"
                self._log_database_error(database_model, error_code, previous_error_code)
                previous_error_code = error_code

                await asyncio.sleep(timeout)


class LabnodeContext(Context):
    """
    The Labnode configuration database context manager. It monitors changes
    to the database and publishes them onto the event bus. It also provides an
    endpoint to query for sensor configs via the event bus.
    """

    def __init__(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        super().__init__(topic="db_labnode_sensors", database=database)
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        event_bus.register(self.topic + "/get_config", self.__get_sensor_config)
        event_bus.publish(self.topic + "/status_update", True)  # TODO: use a proper event
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        event_bus.unregister(self.topic + "/get_config")

    async def __get_sensor_config(self, uuid: UUID) -> dict[str, Any] | None:
        """
        Get all host configs from the database.

        Parameters
        ----------
        uuid: UUID
            The device uuid

        Returns
        -------
        dict
            A dictionary that contains the configuration of the sensor.
        """
        connection_attempt = 0
        while "not connected":
            connection_attempt += 1
            try:
                device = await self._find_one(LabnodeSensorModel, {"_id": uuid})
            except ValueError as exc:
                # If the pydantic validation fails, we get a ValueError
                self.__logger.error("Error while getting configuration for LabNode device %s: %s", uuid, exc)
                device = None
            except pymongo.errors.AutoReconnect:
                # TODO: Do not query again. Wait for a message from the database
                if connection_attempt == 1:
                    self.__logger.info(
                        "Waiting for LabNode database to come back online. Query for device %s on hold.", uuid
                    )
                await asyncio.sleep(0.5)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code == 211:  # Cache Reader No keys found for HMAC that is valid for time
                    if connection_attempt == 1:
                        self.__logger.info(
                            "Waiting for LabNode database to come back online. Query for device %s on hold.", uuid
                        )
                    await asyncio.sleep(0.5)
                    continue
                self.__logger.error("Error while querying LabNode database: %s", format_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying LabNode database: %s", format_error(exc))
                device = None

            if device is None:
                return device

            device_config = device.model_dump()
            # Rename the id key, because the id is called uuid throughout the program. Note: This moves the uuid field
            # to the back of the dict
            device_config["uuid"] = device_config.pop("id")

            return device_config
        assert False, "unreachable"

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(LabnodeSensorModel, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.UPDATE:
                assert isinstance(change, LabnodeSensorModel)
                change_dict = change.model_dump()
                # Rename the id key, because we use the parameter uuid throughout the program, because `id` is already
                # used in Python
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/update", change_dict)
            elif change_type == ChangeType.ADD:
                assert isinstance(change, LabnodeSensorModel)
                change_dict = change.model_dump()
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/add", change_dict)
            else:  # ChangeType.REMOVE
                # When removing sensors, the DB only returns the uuid
                assert isinstance(change, UUID)
                event_bus.publish(f"nodes/by_uuid/{change}/update", None)


class GenericSensorContext(Context):
    """
    The ethernet configuration database context manager. It monitors changes
    to the database and publishes them onto the event bus. It also provides an
    endpoint to query for sensor configs via the event bus.
    """

    def __init__(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        super().__init__(topic="db_generic_sensors", database=database)
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        event_bus.register(self.topic + "/get_config", self.__get_sensor_config)
        event_bus.publish(self.topic + "/status_update", True)  # TODO: use a proper event
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        event_bus.unregister(self.topic + "/get_config")

    async def __get_sensor_config(self, uuid: UUID) -> dict[str, Any] | None:
        """
        Get all host configs from the database.

        Parameters
        ----------
        uuid: UUID
            The device uuid

        Returns
        -------
        dict
            A dictionary that contains the configuration of the sensor.
        """
        connection_attempt = 0
        while "not connected":
            connection_attempt += 1
            try:
                device = await self._find_one(GenericSensorModel, {"host": uuid})
            except ValueError as exc:
                # If the pydantic validation fails, we get a ValueError
                self.__logger.error(
                    "Invalid configuration for generic device %s. Ignoring configuration. Error: %s", uuid, exc
                )
                device = None
            except pymongo.errors.AutoReconnect:
                # TODO: Do not query again. Wait for a message from the database
                if connection_attempt == 1:
                    self.__logger.info(
                        "Waiting for generic device database to come back online. Query for host %s on hold.", uuid
                    )
                await asyncio.sleep(0.5)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code == 211:  # Cache Reader No keys found for HMAC that is valid for time
                    if connection_attempt == 1:
                        self.__logger.info(
                            "Waiting for generic device database to come back online. Query for device %s on hold.",
                            uuid,
                        )
                    await asyncio.sleep(0.5)
                    continue
                self.__logger.error("Error while querying generic device database: %s", format_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying generic device database: %s", format_error(exc))
                device = None

            if device is None:
                return device

            device_config = device.model_dump()
            # Rename the id key, because the id is called uuid throughout the program. Note: This moves the uuid field
            # to the back of the dict
            device_config["uuid"] = device_config.pop("id")

            return device_config
        assert False, "unreachable"

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(GenericSensorModel, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.UPDATE:
                assert isinstance(change, GenericSensorModel)
                change_dict = change.model_dump()
                # Rename the id key, because we use the parameter uuid throughout the program, because `id` is already
                # used in Python
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/update", change_dict)
            elif change_type == ChangeType.ADD:
                assert isinstance(change, GenericSensorModel)
                change_dict = change.model_dump()
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['host']}/add", change_dict)
            else:  # ChangeType.REMOVE
                assert isinstance(change, UUID)
                # When removing sensors, the DB only returns the uuid
                event_bus.publish(f"nodes/by_uuid/{change}/update", None)


class HostContext(Context):
    """
    The ethernet configuration database context manager. It monitors changes
    to the database and publishes them onto the event bus. It also provides an
    endpoint to query for sensor configs via the event bus.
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
                async for document in self.database[SensorHostModel.collection.name].find({}, {"_id": True}):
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
        Get all host configs from the database.

        Parameters
        ----------
        uuid: UUID
            The device uuid

        Returns
        -------
        dict
            A dictionary that contains the configuration of the sensor.
        """
        connection_attempt = 0
        while "not connected":
            connection_attempt += 1
            try:
                device = await self._find_one(SensorHostModel, {"_id": uuid})
            except ValueError as exc:
                # If the pydantic validation fails, we get a ValueError
                self.__logger.error("Error while getting configuration for host %s: %s", uuid, exc)
                device = None
            except pymongo.errors.AutoReconnect:
                # TODO: Do not query again. Wait for a message from the database
                if connection_attempt == 1:
                    self.__logger.info(
                        "Waiting for the host database to come back online. Query for host %s on hold.", uuid
                    )
                await asyncio.sleep(0.5)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code == 211:  # Cache Reader No keys found for HMAC that is valid for time
                    if connection_attempt == 1:
                        self.__logger.info(
                            "Waiting for host database to come back online. Query for host %s on hold.", uuid
                        )
                    await asyncio.sleep(0.5)
                    continue
                self.__logger.error("Error while querying host database: %s", format_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying host database: %s", format_error(exc))
                device = None

            if device is None:
                return device

            device_config = device.model_dump()
            # Rename the id key, because the id is called uuid throughout the program. Note: This moves the uuid field
            # to the back of the dict
            device_config["uuid"] = device_config.pop("id")

            return device_config
        assert False, "unreachable"

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(SensorHostModel, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.UPDATE:
                # Rename the id key, because we use the parameter uuid throughout the program, because `id` is already
                # used in Python
                assert isinstance(change, SensorHostModel)
                change_dict = change.model_dump()
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/update", change_dict)
            elif change_type == ChangeType.ADD:
                assert isinstance(change, SensorHostModel)
                change_dict = change.model_dump()
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"{self.topic}/add_host", change_dict["uuid"])
            else:  # ChangeType.REMOVE
                # When removing sensors, the DB only returns the uuid
                assert isinstance(change, UUID)
                event_bus.publish(f"nodes/by_uuid/{change}/update", None)


class TinkerforgeContext(Context):
    """
    The tinkerforge configuration database context manager. It monitors changes
    to the database and publishes them onto the event bus. It also provides an
    endpoint to query for sensor configs via the event bus.
    """

    def __init__(self, database: AsyncDatabase[dict[str, Any]]) -> None:
        super().__init__(topic="db_tinkerforge_sensors", database=database)
        self.__logger = logging.getLogger(__name__)

    async def __aenter__(self) -> Self:
        event_bus.register(self.topic + "/get_config", self.__get_sensor_config)
        event_bus.publish(self.topic + "/status_update", True)  # TODO: use a proper event
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        event_bus.unregister(self.topic + "/get_config")

    async def __get_sensor_config(self, uid: int) -> dict[str, Any] | None:
        """
        Get all host configs from the database.

        Parameters
        ----------
        uid: int
            The Tinkerforge uid of the brick/bricklet

        Returns
        -------
        dict
            A dictionary that contains the configuration of the sensor.
        """
        connection_attempt = 0
        while "not connected":
            connection_attempt += 1
            try:
                device = await self._find_one(TinkerforgeSensorModel, {"uid": uid})
            except ValueError as exc:
                # TODO: Handle the timeout and retry getting the config, otherwise a sensor might end up unconfigured...
                # If the pydantic validation fails, we get a ValueError
                self.__logger.error("Error while getting configuration for Tinkerforge device %s: %s", uid, exc)
                device = None
            except pymongo.errors.AutoReconnect:
                # TODO: Do not query again. Wait for a message from the database
                if connection_attempt == 1:
                    self.__logger.info(
                        "Waiting for Tinkerforge database to come back online. Query for device %s on hold.", uid
                    )
                await asyncio.sleep(0.5)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code == 211:  # Cache Reader No keys found for HMAC that is valid for time
                    if connection_attempt == 1:
                        self.__logger.info(
                            "Waiting for Tinkerforge database to come back online. Query for device %s on hold.", uid
                        )
                    await asyncio.sleep(0.5)
                    continue
                self.__logger.error("Error while querying Tinkerforge database: %s", format_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying Tinkerforge database: %s", format_error(exc))
                device = None

            if device is None:
                return device

            device_config = device.model_dump()
            # Rename the id key, because the id is called uuid throughout the program. Note: This moves the uuid field
            # to the back of the dict
            device_config["uuid"] = device_config.pop("id")

            return device_config
        assert False, "unreachable"

    async def monitor_changes(self, timeout: float) -> None:
        """
        Push changes from the database onto the event_bus.

        Parameters
        ----------
        timeout: float
            The timeout in seconds to wait after a connection error.
        """
        async for change_type, change in self._monitor_database(TinkerforgeSensorModel, timeout):
            # Remember: Do not await in the iterator, as this stops the stream of updates
            if change_type == ChangeType.UPDATE:
                assert isinstance(change, TinkerforgeSensorModel)
                change_dict = change.model_dump()
                # Rename the id key, because we use the parameter uuid throughout the program, because `id` is already
                # used in Python
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/remove", None)
                event_bus.publish(f"nodes/tinkerforge/{change_dict['uid']}/update", change_dict)
            elif change_type == ChangeType.ADD:
                assert isinstance(change, TinkerforgeSensorModel)
                change_dict = change.model_dump()
                change_dict["uuid"] = change_dict.pop("id")  # Note uuid will be moved to the end of the dict.
                event_bus.publish(f"nodes/by_uuid/{change_dict['uuid']}/remove", None)
                event_bus.publish(f"nodes/tinkerforge/{change_dict['uid']}/update", change_dict)
            else:  # ChangeType.REMOVE
                # When removing sensors, the DB only returns the uuid
                assert isinstance(change, UUID)
                event_bus.publish(f"nodes/by_uuid/{change}/remove", None)


CONTEXTS = {
    GenericSensorContext,
    HostContext,
    LabnodeContext,
    TinkerforgeContext,
}
