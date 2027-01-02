"""
The managers of the daemon. The DatabaseManager serves the configs of the database on the event bus, the HostManager
runs the transports of the hosts and puts their data on the event bus, and the MqttManager publishes the data and the
status of the node via MQTT.
"""

import asyncio
import itertools
import logging
from contextlib import AsyncExitStack
from typing import Any, AsyncGenerator, Unpack
from uuid import UUID

import simplejson as json
from aiostream import operator, pipe, stream, streamcontext

from async_event_bus import TopicNotRegisteredError, event_bus
from data_types import ChangeType, DataEvent
from databases import CONTEXTS as DATABASE_CONTEXTS
from databases import DatabaseParams, MongoDb
from datagram_statistics import DatagramStatistics
from errors import MigrationError, SchemaChangedError, UnknownDriverError
from helper_functions import cancel_all_tasks, catch, iterate_safely, retry
from mqtt_broker import (
    MQTT_ERROR_MESSAGES,
    Broker,
    MQTTParams,
    extract_error_code,
    mqtt_client_id,
    reconnect_delay,
)
from node_status import NodeStatus
from sensor_registry import HostEntry, tracked_host
from sensors.transports.transport_factory import transport_factory

# A host config without a node id is served by all nodes. The database model uses the nil UUID as the default node id.
UNASSIGNED_NODE_IDS = (None, UUID(int=0))


class MqttManager:
    """Publishes the sensor data from the event bus and the status of this node to the MQTT brokers."""

    def __init__(
        self,
        node_id: UUID | None,
        broker_params: MQTTParams,
        number_of_workers: int = 5,
        node_status: NodeStatus | None = None,
        statistics: DatagramStatistics | None = None,
    ) -> None:
        self.__client_id = mqtt_client_id(node_id)
        self.__logger = logging.getLogger(__name__)
        self.__broker = broker_params
        self.__number_of_workers = number_of_workers
        self.__node_status = node_status
        self.__statistics = statistics if statistics is not None else DatagramStatistics()

    async def producer(self, output_queue: asyncio.Queue[tuple[str, dict[str, str | float | int]]]) -> None:
        """
        Move the data from the event bus to the queue shared by the workers, that publish it via MQTT.

        Parameters
        ----------
        output_queue: asyncio.Queue
            The queue of the workers
        """
        event: DataEvent
        async for event in event_bus.subscribe("wamp/publish"):
            self.__statistics.received += 1
            try:
                topic = event.topic
                payload = {
                    "timestamp": event.timestamp,
                    "uuid": str(event.sender),
                    "sid": event.sid,
                    "value": event.value,
                    "unit": event.unit,
                }
            except Exception:  # pylint: disable=broad-except
                self.__logger.exception("Malformed data received. Dropping data: %s", event)
                self.__statistics.dropped += 1
            else:
                output_queue.put_nowait((topic, payload))

    def _log_mqtt_error_code(
        self,
        worker_name: str,
        host: Broker,
        error_code: str | int | None,
        previous_error_code: str | int | None,
    ) -> None:
        """
        Log an MQTT error in plain words, or with its traceback, if the code is unknown. An error, that repeats the
        previous one, is not logged.

        Parameters
        ----------
        worker_name: str
            The name of the worker, prepended to the message
        host: Broker
            The broker
        error_code: str or int or None
            The current error code. None if the MQTT client raised an error without a return code.
        previous_error_code: str or int or None
            The code of the previous error. 0 after a successful connection.
        """
        if error_code == previous_error_code:
            return
        message = MQTT_ERROR_MESSAGES.get(error_code) if error_code is not None else None
        if isinstance(error_code, str) and error_code.startswith("[SSL"):  # E.g. the certificate is not trusted
            self.__logger.error(
                "Worker (%s): No encrypted connection to MQTT broker (%s): %s. Retrying.", worker_name, host, error_code
            )
        elif message is None:
            self.__logger.exception("Worker (%s): MQTT connection error (code: %s). Retrying.", worker_name, error_code)
        else:
            self.__logger.error("Worker (%s): %s", worker_name, message % str(host))

    async def consumer(  # pylint: disable=too-many-branches,too-many-locals
        self,
        input_queue: asyncio.Queue[tuple[str, dict[str, str | float | int]]],
        worker_name,
        reconnect_interval: int = 5,
    ) -> None:
        """
        Publish the data of the input queue to the MQTT brokers. An event is kept until it is published or dropped, so
        no data is lost if the broker disconnects.

        Parameters
        ----------
        input_queue: asyncio.Queue
            The queue that supplies the worker with data
        worker_name: str
            A human-readable label used for logging
        reconnect_interval: int, default=5
            The time in seconds to wait between connection attempts.
        """
        # The return code of an aiomqtt.MqttCodeError can be None
        error_code: str | int | None = 0  # 0 = success
        event: tuple[str, dict[str, str | float | int]] | None = None
        previous_reconnect_attempt = asyncio.get_running_loop().time() - reconnect_interval
        for host in itertools.cycle(self.__broker.hosts):
            timeout = reconnect_delay(previous_reconnect_attempt, reconnect_interval)
            if round(timeout) > 0:  # Do not log a wait of '0 s'
                self.__logger.info(
                    "Worker (%s): Connecting to MQTT broker (%s) in %.0f s due to rate limiting.",
                    worker_name,
                    host,
                    timeout,
                )
            else:
                self.__logger.info("Worker (%s): Connecting to MQTT broker (%s).", worker_name, host)
            await asyncio.sleep(timeout)
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            try:
                async with self.__broker.client(
                    host, f"Labkraken-{self.__client_id}_worker-{worker_name}"
                ) as mqtt_client:
                    self.__logger.info("Worker (%s): Successfully connected to MQTT broker (%s).", worker_name, host)
                    while "loop not cancelled":
                        if event is None:  # Else the previous event still has to be published
                            event = await input_queue.get()
                        try:
                            topic, payload = event
                            # Sensors return decimals or ints to preserve the precision. Instruments report overloads
                            # as NaN or +-Infinity. They are encoded as the non-standard JSON tokens NaN, Infinity
                            # and -Infinity instead of dropping the measurement. simplejson refuses them by default.
                            encoded_payload = json.dumps(payload, use_decimal=True, allow_nan=True)
                        except (TypeError, ValueError) as exc:
                            self.__logger.error(
                                "Worker (%s): Error while serializing DataEvent: %s. Dropping event. Error: %s",
                                worker_name,
                                event,
                                exc,
                            )
                            self.__statistics.dropped += 1
                        else:
                            # self.__logger.info("Going to publish: %s to %s", payload, topic)
                            await mqtt_client.publish(topic, payload=encoded_payload, qos=2)
                            self.__statistics.published += 1

                        # The event was either dropped or published
                        event = None
                        input_queue.task_done()
                        error_code = 0  # 0 = success
            except Exception as exc:  # pylint: disable=broad-except
                # The worker must never stop. It connects to the next broker.
                mqtt_error_code = extract_error_code(exc)
                if mqtt_error_code is None:
                    self.__logger.exception(
                        "Worker (%s): Error while publishing data to MQTT broker (%s). Reconnecting.",
                        worker_name,
                        host,
                    )
                else:
                    self._log_mqtt_error_code(
                        worker_name, host=host, error_code=mqtt_error_code, previous_error_code=error_code
                    )
                    error_code = mqtt_error_code

    async def status_worker(self, node_status: NodeStatus, reconnect_interval: float = 5) -> None:
        """
        Publish the status of this node to the MQTT brokers. The worker uses its own connection, because the broker
        publishes the last will of a connection, when it is lost. The last will tells the clients, that this node is
        offline.

        Parameters
        ----------
        node_status: NodeStatus
            The status of this node
        reconnect_interval: float, default=5
            The time in seconds to wait between connection attempts.
        """
        worker_name = "node status"
        error_code: str | int = 0  # 0 = success
        previous_reconnect_attempt = asyncio.get_running_loop().time() - reconnect_interval
        for host in itertools.cycle(self.__broker.hosts):
            await asyncio.sleep(reconnect_delay(previous_reconnect_attempt, reconnect_interval))
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            address = await node_status.address(host.hostname, host.port)
            try:
                async with self.__broker.client(
                    host, f"Labkraken-{self.__client_id}_status", will=node_status.last_will()
                ) as mqtt_client:
                    self.__logger.info(
                        "Worker (%s): Publishing the status of node '%s' to MQTT broker (%s).",
                        worker_name,
                        node_status.info.label,
                        host,
                    )
                    error_code = 0
                    await node_status.run_session(mqtt_client, address)
            except Exception as exc:  # pylint: disable=broad-except
                mqtt_error_code = extract_error_code(exc)
                if mqtt_error_code is None:
                    self.__logger.exception(
                        "Worker (%s): Error while publishing the node status to MQTT broker (%s). Reconnecting.",
                        worker_name,
                        host,
                    )
                else:
                    self._log_mqtt_error_code(
                        worker_name, host=host, error_code=mqtt_error_code, previous_error_code=error_code
                    )
                    error_code = mqtt_error_code

    async def cancel_tasks(self, tasks: set[asyncio.Task]) -> None:
        """
        Cancel all tasks and log any exceptions raised.

        Parameters
        ----------
        tasks: set[asyncio.Task]
            The tasks to cancel
        """
        try:
            await cancel_all_tasks(tasks)
        except Exception:  # pylint: disable=broad-except
            self.__logger.exception("Error during shutdown of the MQTT manager")

    async def run(self) -> None:
        """
        Run the workers until they are cancelled.
        """
        async with AsyncExitStack() as stack:
            tasks: set[asyncio.Task] = set()
            stack.push_async_callback(self.cancel_tasks, tasks)
            # Unlimited on purpose: if the broker is down, no reading is dropped to save memory.
            event_queue: asyncio.Queue[tuple[str, dict]] = asyncio.Queue()

            # The workers may publish readings out of order, e.g. after an outage. This is fine, they have timestamps.
            consumers = {
                asyncio.create_task(self.consumer(event_queue, worker_name=f"MQTT consumer {i}"))
                for i in range(self.__number_of_workers)
            }
            tasks.update(consumers)

            if self.__node_status is not None:
                tasks.add(asyncio.create_task(self.status_worker(self.__node_status), name="MQTT node status"))

            task = asyncio.create_task(self.producer(event_queue))
            tasks.add(task)

            await asyncio.gather(*tasks)


class DatabaseManager:
    """Connects to the database and serves its configs on the event bus."""

    def __init__(self, *, database: str, **kwargs: Unpack[DatabaseParams]) -> None:
        self.__logger = logging.getLogger(__name__)
        self.__database_driver = MongoDb(database=database, **kwargs)

    async def cancel_tasks(self, tasks: set[asyncio.Task]) -> None:
        """
        Cancel all tasks and log any exceptions raised.

        Parameters
        ----------
        tasks: set[asyncio.Task]
            The tasks to cancel
        """
        try:
            await cancel_all_tasks(tasks)
        except Exception:  # pylint: disable=broad-except
            self.__logger.exception("Error during shutdown of the %s", type(self).__name__)

    async def run(self) -> None:
        """
        Run the database workers. After an error, reconnect to the database and start them again.
        """
        while "loop not cancelled":
            # TODO: Notify all hosts/sensors, when the database is connected
            try:
                async with AsyncExitStack() as stack:
                    tasks: set[asyncio.Task] = set()
                    mongodb = await stack.enter_async_context(self.__database_driver)
                    # Stop the workers before the connection to the database is closed
                    stack.push_async_callback(self.cancel_tasks, tasks)

                    tasks.add(asyncio.create_task(mongodb.watch_schema(timeout=5), name="Schema watcher"))
                    context_managers = await asyncio.gather(
                        *[stack.enter_async_context(context(mongodb.database)) for context in DATABASE_CONTEXTS]
                    )
                    for context_manager in context_managers:
                        task = asyncio.create_task(
                            context_manager.monitor_changes(timeout=5), name="Host config database worker"
                        )
                        tasks.add(task)

                    await asyncio.gather(*tasks)
            except (MigrationError, SchemaChangedError):
                # This version cannot read the configs. Stop Kraken, including the sensors, that are running with the
                # old configs. A migration, that failed, would fail again.
                raise
            except Exception:  # pylint: disable=broad-except
                self.__logger.exception("Error while processing database.")
                await asyncio.sleep(5)


@operator
async def _transport_data(transport: Any) -> AsyncGenerator[Any, None]:
    """
    Stream the data of a transport. Each iteration calls `transport.stream_data()` again, so that the stream can be
    restarted after an error.

    Parameters
    ----------
    transport: Any
        The transport to stream data from

    Yields
    -------
    Any
        The data produced by the transport
    """
    async with streamcontext(transport.stream_data()) as streamer:
        async for item in streamer:
            yield item


class HostManager:  # pylint: disable=too-few-public-methods
    """Creates the transports of the hosts served by this node and puts their data on the event bus."""

    def __init__(self, node_id: UUID | None) -> None:
        self.__node_id = node_id
        self.__topic = "db_autodiscovery_sensors"

    @staticmethod
    def _create_transport(config: dict[str, Any] | None):
        if config is None:
            return None
        try:
            return transport_factory.get(**config)
        except UnknownDriverError:
            logging.getLogger(__name__).warning("No driver available for transport '%s'.", config["driver"])
        except Exception:  # pylint: disable=broad-except
            # A faulty driver must not bring down the daemon
            logging.getLogger(__name__).exception("Error while creating transport '%s'.", config["driver"])
        return None

    @staticmethod
    def _stream_transport(transport: Any, restart_interval: float = 5):
        """
        Stream the data of a single transport. Any unexpected error is logged and the transport is restarted, so that a
        single faulty host or device cannot stop the data streams of all other hosts.

        Parameters
        ----------
        transport: Any
            The transport to stream data from
        restart_interval: float, default=5
            The minimum time in seconds between two restarts of the transport.

        Returns
        -------
        Stream
            The data stream of the transport
        """
        return (
            _transport_data(transport)
            | retry.pipe(
                Exception,
                restart_interval,
                action=lambda exc: logging.getLogger(__name__).error(
                    "Unexpected error while streaming data from %s. Restarting the transport.",
                    getattr(transport, "label", transport),
                    exc_info=exc,
                ),
            )
            # The host is served by this node until its config changes
            | tracked_host.pipe(HostEntry.from_transport(transport))
        )

    @classmethod
    def _serve_host(cls, transport: Any, enabled: bool):
        """
        Serve a host assigned to this node. The transport of an enabled host streams its data. A disabled host is only
        registered, so that its state is published, until its config changes.

        Parameters
        ----------
        transport: Any
            The transport of the host
        enabled: bool
            True if the host config is enabled

        Returns
        -------
        Stream
            The data stream of the transport, or a stream without data for a disabled host
        """
        if enabled:
            return cls._stream_transport(transport)
        return stream.never() | tracked_host.pipe(HostEntry.from_transport(transport, enabled=False))

    @staticmethod
    def _is_served(node_id: UUID | None, config: dict[str, Any] | None) -> bool:
        """
        Return whether a host is served by this node: this node has no id, the config has no node id (served by all
        nodes) or the config has the id of this node. A disabled host is served, but not connected.

        Parameters
        ----------
        node_id: UUID or None
            The id of this node
        config: dict or None
            The host config

        Returns
        -------
        bool
            True if the host is served by this node.
        """
        return config is not None and (
            config["node_id"] in UNASSIGNED_NODE_IDS or node_id is None or config["node_id"] == node_id
        )

    def _served_config(self, config: dict[str, Any] | None) -> dict[str, Any] | None:
        """
        Filter out the configs, that are not served by this node.

        Parameters
        ----------
        config: dict or None
            The host config

        Returns
        -------
        dict or None
            The config if it is served by this node, else None.
        """
        return config if self._is_served(self.__node_id, config) else None

    async def run(self) -> None:
        """
        The main task that reads data from the sensors and pushes it onto the event_bus.
        """
        # Generate the UUIDs of new sensors
        sensor_stream = stream.chain(
            stream.iterate(iterate_safely(f"{self.__topic}/get", f"{self.__topic}/status_update")),
            stream.iterate(event_bus.subscribe(f"{self.__topic}/add_host")),
        ) | pipe.flatmap(
            lambda item: stream.chain(
                (stream.call(event_bus.call, f"{self.__topic}/get_config", item) | catch.pipe(TopicNotRegisteredError)),
                # Listen until the host is deleted. An invalid config is not served, but it may be fixed.
                stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{item}/update"))
                | pipe.until(lambda change: change == (ChangeType.REMOVE, None))
                | pipe.map(lambda change: change[1]),
            )
            # A disabled host is still served, so that its state is published
            | pipe.map(self._served_config)
            | pipe.map(lambda config: (self._create_transport(config), config is not None and config["enabled"]))
            | pipe.switchmap(lambda item: stream.empty() if item[0] is None else self._serve_host(*item))
            | pipe.action(lambda data: event_bus.publish("wamp/publish", data))
        )

        await sensor_stream
