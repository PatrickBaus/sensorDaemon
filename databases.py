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
import motor.motor_asyncio
import pymongo  # to access the error classes
from beanie import Document, init_beanie
from pydantic import ValidationError

from async_event_bus import event_bus
from data_types import ChangeType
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

DOCUMENT_MODELS: list[type[Document]] = [
    BaseDocument,
    SensorHostModel,
    TinkerforgeSensorModel,
    LabnodeSensorModel,
    GenericSensorModel,
]


# MongoDB error codes of an operation, that was refused, because the client is not logged in, or not allowed to run
# it: 13 = Unauthorized, 18 = AuthenticationFailed
AUTHORIZATION_ERRORS = (13, 18)
# The time in seconds to wait, before a query, that failed, is repeated
RETRY_INTERVAL = 5


def database_error(exc: pymongo.errors.PyMongoError) -> str:
    """
    Return a message for the log about an error of the database. It contains the message of the server, but not its
    whole response (str(exc)), which also contains e.g. the cluster time and its signature.

    Parameters
    ----------
    exc: pymongo.errors.PyMongoError
        The error

    Returns
    -------
    str
        The message
    """
    if not isinstance(exc, pymongo.errors.OperationFailure):
        return str(exc)
    message = (exc.details or {}).get("errmsg") or str(exc)
    if exc.code in AUTHORIZATION_ERRORS:
        return (
            f"{message}. Check the login (CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD) and the roles of the user."
        )
    return message


class MongoDb:
    """
    The Mongo DB abstraction for the settings database.
    """

    def __init__(self, **kwargs: Unpack[DatabaseParams]) -> None:
        self.__params = kwargs
        self.__client: motor.motor_asyncio.AsyncIOMotorClient | None = None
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

    async def __aenter__(self) -> Self:
        await self.__connect()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        pass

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
            self.__client = motor.motor_asyncio.AsyncIOMotorClient(
                **self.__params, serverSelectionTimeoutMS=timeout * 1000, uuidRepresentation="standard"
            )

            database = self.__client.sensor_config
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
                        "Worker (MongoDB): Cannot connect to config database at %s. Error: %s. Retrying in %f s.",
                        self.hostname,
                        exc,
                        timeout,
                    )
                await asyncio.sleep(timeout)
                continue
            except pymongo.errors.OperationFailure as exc:
                if exc.code not in AUTHORIZATION_ERRORS:
                    raise
                # The database is reachable, but refuses the login or the queries. Only log the error once and try again
                # less often: a login, that was refused, needs a change of the database or of the settings.
                if not login_error_logged:
                    self.__logger.error(
                        "Worker (MongoDB): Cannot use the config database at %s: %s Retrying every %d s.",
                        self.hostname,
                        database_error(exc),
                        RETRY_INTERVAL,
                    )
                    login_error_logged = True
                self.__client.close()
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
        assert self.__client is not None, "Not connected"
        await watch_schema(self.__client.sensor_config, timeout=timeout)

    async def __init_database(
        self, client: motor.motor_asyncio.AsyncIOMotorClient, database: motor.motor_asyncio.AsyncIOMotorDatabase
    ) -> None:
        """
        Migrate the database to the schema of this version, then initialise beanie and create the indexes. If the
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
            await init_beanie(database=database, document_models=DOCUMENT_MODELS)
            return
        except pymongo.errors.DuplicateKeyError:
            await self.__log_duplicates(database)
        except pymongo.errors.OperationFailure as exc:
            if exc.code in AUTHORIZATION_ERRORS:
                raise  # Without a login, the configs cannot be served either. Connecting is retried.
            self.__logger.error(
                "Worker (MongoDB): Cannot create the indexes of the config database: %s Running without the indexes.",
                exc.details.get("errmsg", exc) if exc.details else exc,
            )
        await init_beanie(database=database, document_models=DOCUMENT_MODELS, skip_indexes=True)

    async def __drop_outdated_unique_indexes(self, database: motor.motor_asyncio.AsyncIOMotorDatabase) -> None:
        """
        Drop the indexes on the unique fields of a collection, that differ from the unique index of the collection
        metadata, so that beanie can create it. MongoDB does not replace an index with the same (generated) name, e.g.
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

    async def __log_duplicates(self, database: motor.motor_asyncio.AsyncIOMotorDatabase) -> None:
        """Log the documents, that prevent the unique indexes from being created."""
        for collection in config_models.COLLECTIONS:
            duplicates = (
                await database[collection.name]
                .aggregate(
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
                .to_list(None)
            )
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

    def __init__(self, topic: str) -> None:
        self.__topic = topic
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
        timeout: float,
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
            self.__logger.error(
                "Worker (%s database): Connection error while monitoring database. Error: %s. Reconnecting in %.2f s.",
                database_name,
                error_code,
                timeout,
            )

    async def monitor_changes(self, timeout: float) -> None:
        """
        Will be called by the DatabaseManager context manager to produce a stream of database changes
        """
        raise NotImplementedError

    @staticmethod
    def _database_name(database_model: type[DeviceDocument]) -> str:
        """Return the name of the database 'table' for log messages."""
        settings = database_model.get_settings()
        database_name = None if settings is None else settings.name
        return str(database_model) if database_name is None else database_name

    @staticmethod
    def _parse_change(
        database_model: type[DeviceDocument], change: dict[str, Any]
    ) -> tuple[ChangeType, UUID | Document] | None:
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
        tuple of ChangeType and UUID or Document or None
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
    ) -> AsyncGenerator[tuple[ChangeType, UUID | Document], None]:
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
        tuple of ChangeType and UUID or Document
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
        while "loop not cancelled":
            try:
                async with database_model.get_motor_collection().watch(
                    pipeline, full_document="updateLookup", resume_after=resume_token
                ) as change_stream:
                    previous_error_code = None
                    self._log_database_error(database_model, previous_error_code, 0, timeout=0)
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
                error_code: str | int = str(exc) if error is None else int(error.group(1))
                self._log_database_error(database_model, error_code, previous_error_code, timeout)
                previous_error_code = error_code
                await asyncio.sleep(timeout)
            except pymongo.errors.OperationFailure as exc:
                if exc.code in self.RESUME_TOKEN_LOST_ERRORS:
                    # The change stream cannot be resumed from the token, because the oplog no longer contains it.
                    # Start from scratch instead of retrying with the same token forever.
                    resume_token = None
                    error_code = "resume_token_lost"
                else:
                    error_code = exc.code if exc.code == 211 else database_error(exc)
                self._log_database_error(database_model, error_code, previous_error_code, timeout)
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
                self._log_database_error(database_model, error_code, previous_error_code, timeout)
                previous_error_code = error_code

                await asyncio.sleep(timeout)


class LabnodeContext(Context):
    """
    The Labnode configuration database context manager. It monitors changes
    to the database and publishes them onto the event bus. It also provides an
    endpoint to query for sensor configs via the event bus.
    """

    def __init__(self):
        super().__init__(topic="db_labnode_sensors")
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
                device = await LabnodeSensorModel.find_one(LabnodeSensorModel.id == uuid)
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
                self.__logger.error("Error while querying LabNode database: %s", database_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying LabNode database: %s", database_error(exc))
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

    def __init__(self):
        super().__init__(topic="db_generic_sensors")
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
                device = await GenericSensorModel.find_one(GenericSensorModel.host == uuid)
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
                self.__logger.error("Error while querying generic device database: %s", database_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying generic device database: %s", database_error(exc))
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

    def __init__(self):
        super().__init__(topic="db_autodiscovery_sensors")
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
                async for host in SensorHostModel.find_all(  # pylint: disable=not-an-iterable
                    projection_model=BaseDocument
                ):
                    if host.id not in listed:
                        listed.add(host.id)
                        yield host.id
            except pymongo.errors.PyMongoError as exc:
                error = database_error(exc)
                if error != previous_error:
                    self.__logger.error(
                        "Error while listing the hosts of the database: %s Retrying every %d s.", error, RETRY_INTERVAL
                    )
                    previous_error = error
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
                device = await SensorHostModel.find_one(SensorHostModel.id == uuid)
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
                self.__logger.error("Error while querying host database: %s", database_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying host database: %s", database_error(exc))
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

    def __init__(self):
        super().__init__(topic="db_tinkerforge_sensors")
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
                device = await TinkerforgeSensorModel.find_one(TinkerforgeSensorModel.uid == uid)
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
                self.__logger.error("Error while querying Tinkerforge database: %s", database_error(exc))
                device = None
            except pymongo.errors.PyMongoError as exc:
                self.__logger.error("Error while querying Tinkerforge database: %s", database_error(exc))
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
