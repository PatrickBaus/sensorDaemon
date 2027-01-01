#!/usr/bin/env python3
# ##### BEGIN GPL LICENSE BLOCK #####
#
# Copyright (C) 2022  Patrick Baus
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.

# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
#
# ##### END GPL LICENSE BLOCK #####
"""
Kraken is a sensor data aggregation tool for distributed sensor arrays. It uses
AsyncIO instead of threads to scale and outputs data to an MQTT broker.
"""

import asyncio
import logging
import signal
import socket
import sys

# noinspection PyPackageRequirements
import uuid
from typing import Any, Iterable, Mapping

from _version import __version__
from datagram_statistics import DatagramStatistics
from errors import MigrationError, SchemaChangedError
from kraken_settings import DatabaseSettings, LogSettings, MqttSettings, NodeSettings
from managers import DatabaseManager, HostManager, MqttManager, MQTTParams, PresenceManager
from node_load import LoadMonitor
from node_logs import NOT_PUBLISHED, NodeLogHandler, not_published_below_info
from node_status import (
    AnnounceHandler,
    DetailProvider,
    MessageHandler,
    NodeInfo,
    NodeStatus,
    Publisher,
    running_in_container,
)
from sensor_registry import sensor_registry
from settings_sources import SettingsError, load_settings

# The logger of the MQTT client (aiomqtt and paho)
MQTT_LOGGER = "mqtt"


class Kraken:
    """
    Main daemon that runs in the background and monitors all sensors. It will
    configure them according to options set in the database and then place the
    returned data in the database as well.
    """

    def __init__(self):
        """
        Creates a sensorDaemon object.
        """
        self.__logger = logging.getLogger(__name__)
        self.__shutdown_event = asyncio.Event()

    @staticmethod
    def load_node_status(
        settings: NodeSettings,
        publishers: Iterable[Publisher] = (),
        message_handlers: Iterable[MessageHandler] = (),
        details: Mapping[str, DetailProvider] | None = None,
        announce_handlers: Iterable[AnnounceHandler] = (),
    ) -> NodeStatus | None:
        """
        Loads the details of this node, that are published as its status, from env variables.

        Parameters
        ----------
        settings: NodeSettings
            The settings of this node
        publishers: Iterable of Publisher
            Publishers that run while the node is connected, e.g. to publish the logs of the node
        message_handlers: Iterable of MessageHandler
            Functions that are called with every message received by the status connection
        details: Mapping of str and DetailProvider
            Additional details published periodically to ``nodes/<node_id>/<name>``, e.g. the datagram statistics
        announce_handlers: Iterable of AnnounceHandler
            Functions that are called, when a client asks the node to publish its status again, e.g. to publish the logs
            of the node again

        Returns
        -------
        NodeStatus or None
            The status of this node. None if the node has no id, because the status is published per node id.
        """
        if settings.id is None:
            return None
        configured_hostname = settings.hostname
        hostname = configured_hostname or socket.gethostname()
        address = settings.address
        in_container = running_in_container()
        if in_container and address is None and configured_hostname is None:
            logging.getLogger(__name__).warning(
                "Kraken is running in a container, so its IP address cannot be detected. "
                "Set 'NODE_HOSTNAME' or 'NODE_ADDRESS' to publish it."
            )
        info = NodeInfo(
            node_id=settings.id,
            label=settings.label or hostname,
            hostname=hostname,
            address=address,
            version=__version__,
            resolve_hostname=configured_hostname is not None,
            in_container=in_container,
        )
        return NodeStatus(
            info,
            publishers=publishers,
            message_handlers=message_handlers,
            details={"statistics/load": LoadMonitor(), "statistics/sensors": sensor_registry.status, **(details or {})},
            interval=settings.status_interval,
            announce_handlers=announce_handlers,
        )

    def _create_node_status(
        self, settings: NodeSettings, statistics: DatagramStatistics
    ) -> tuple[NodeStatus | None, NodeLogHandler | None]:
        """
        Create the status of this node and the log handler, that publishes its last warnings and errors along with it.

        Parameters
        ----------
        settings: NodeSettings
            The settings of this node
        statistics: DatagramStatistics
            The statistics of the datagrams sent by this node

        Returns
        -------
        tuple of NodeStatus and NodeLogHandler
            The status and the log handler. Both are None if the node has no id.
        """
        if settings.id is None:
            self.__logger.warning("The status of this node is not published, because it has no node id.")
            return None, None
        log_handler = NodeLogHandler(settings.id)
        node_status = self.load_node_status(
            settings,
            publishers=(log_handler.publish,),
            message_handlers=(log_handler.handle_message,),
            details={"statistics/datagrams": statistics.status},
            announce_handlers=(log_handler.republish,),
        )
        assert node_status is not None
        self.__logger.info(
            "Publishing the status of this node as '%s' to '%s'.", node_status.info.label, node_status.info_topic
        )
        return node_status, log_handler

    @staticmethod
    def _start_presence_manager(node_status: NodeStatus | None, mqtt_params: MQTTParams) -> list[asyncio.Task]:
        """
        Start publishing the devices found by the hosts of this node. They are published per node id, so a node without
        an id does not publish them.

        Parameters
        ----------
        node_status: NodeStatus or None
            The status of this node. None, if the node has no id.
        mqtt_params: MQTTParams
            The MQTT brokers

        Returns
        -------
        list of asyncio.Task
            The task of the presence manager, if it was started
        """
        if node_status is None:
            return []
        manager = PresenceManager(node_status=node_status, broker_params=mqtt_params)
        return [asyncio.create_task(manager.run(), name="MQTT presence manager")]

    @staticmethod
    def _attach_node_log(log_handler: NodeLogHandler | None) -> None:
        """
        Publish the log of this node using the log handler, if any.

        Parameters
        ----------
        log_handler: NodeLogHandler or None
            The log handler of this node. None if the node has no id.
        """
        if log_handler is not None:
            logging.getLogger().addHandler(log_handler)
            # The MQTT client logs every packet it sends at the debug level. aiomqtt sets its logger to WARNING, but if
            # it is lowered, e.g. to debug a connection, publishing these records would never end.
            logging.getLogger(MQTT_LOGGER).addFilter(not_published_below_info)

    @staticmethod
    def _detach_node_log(log_handler: NodeLogHandler | None) -> None:
        """
        Stop publishing the log of this node, see `_attach_node_log()`.

        Parameters
        ----------
        log_handler: NodeLogHandler or None
            The log handler of this node. None if the node has no id.
        """
        if log_handler is not None:
            logging.getLogger().removeHandler(log_handler)
            logging.getLogger(MQTT_LOGGER).removeFilter(not_published_below_info)

    async def run(self) -> int:  # pylint: disable=too-many-locals
        """
        Start the daemon and keep it running through the while (True)
        loop. Execute shutdown() to kill it.

        Returns
        -------
        int
            The exit code. 0 if Kraken was shut down on request, 1 if a setting is missing or invalid, or if a worker
            stopped unexpectedly.
        """
        exit_code = 0
        self.__logger.warning("#################################################", extra=NOT_PUBLISHED)
        self.__logger.warning("Starting Kraken v%s...", __version__, extra=NOT_PUBLISHED)
        self.__logger.warning("#################################################", extra=NOT_PUBLISHED)

        # Catch signals and shut down
        signals = (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
        for sig in signals:
            asyncio.get_running_loop().add_signal_handler(sig, lambda: asyncio.create_task(self.__shutdown()))

        try:
            # The log is already configured, its settings are only checked
            database_settings, mqtt_settings, node_settings, _ = load_settings(
                DatabaseSettings, MqttSettings, NodeSettings, LogSettings
            )
        except SettingsError as exc:
            # Missing or invalid settings, all of them at once: there is nothing to retry
            self.__logger.critical("Cannot start Kraken. %s", exc, extra=NOT_PUBLISHED)
            return 1
        database_params = database_settings.parameters()
        mqtt_params = mqtt_settings.parameters()
        node_id = node_settings.id

        if mqtt_params.tls_insecure and any(broker.tls for broker in mqtt_params.hosts):
            self.__logger.warning(
                "MQTT_TLS_INSECURE is set: the certificates of the MQTT brokers are not checked. Use it for testing"
                " only."
            )

        if node_id is None:
            self.__logger.warning(
                "No node is set. How about setting 'NODE_ID=%s'? I won't use a node id for now.", uuid.uuid4()
            )
        else:
            self.__logger.warning("This is the node with id: %s.", node_id, extra=NOT_PUBLISHED)

        statistics = DatagramStatistics()
        node_status, log_handler = self._create_node_status(node_settings, statistics)
        mqtt_manager = MqttManager(
            node_id=node_id, broker_params=mqtt_params, node_status=node_status, statistics=statistics
        )
        database_manager = DatabaseManager(database=database_settings.name, **database_params)
        host_manager = HostManager(node_id=node_id)

        self._attach_node_log(log_handler)

        tasks: set[asyncio.Task[Any]] = set()
        mqtt_task = asyncio.create_task(mqtt_manager.run(), name="MQTT manager")
        tasks.add(mqtt_task)
        # Start the presence manager before the host manager, so that it is subscribed to the event bus before the
        # transports report the first devices.
        tasks.update(self._start_presence_manager(node_status, mqtt_params))
        shutdown_event_task = asyncio.create_task(self.__shutdown_event.wait())
        tasks.add(shutdown_event_task)
        database_task = asyncio.create_task(database_manager.run(), name="database manager")
        tasks.add(database_task)
        host_manager_task = asyncio.create_task(host_manager.run(), name="host manager")
        tasks.add(host_manager_task)

        try:
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task is shutdown_event_task:
                    self.__logger.warning("Received shutdown request. Stopping workers.", extra=NOT_PUBLISHED)
                    for pending_task in pending:
                        pending_task.cancel()
                    try:
                        await asyncio.gather(*pending)
                    except asyncio.CancelledError:
                        pass
                else:
                    # A worker must never stop on its own. Log why it did, then shut down with an error, so that
                    # the container is restarted by its restart policy.
                    exit_code = 1
                    self._log_worker_failure(task)
        finally:
            await self.shutdown()
            self._detach_node_log(log_handler)

        return exit_code

        # @component.register("com.kraken.database.tinkerforge.get", options=RegisterOptions(details_arg='details'))
        # async def get_sensor(uid, *args, **kwargs):
        #     sensor_config = dict(await TinkerforgeSensor.find_one(TinkerforgeSensor.uid ==   ))
        #     print(sensor_config)
        #     sensor_config['id'] = str(sensor_config['id'])
        #     return sensor_config

    def _log_worker_failure(self, task: asyncio.Task) -> None:
        """
        Log why a worker task stopped. Workers must never stop on their own, so this is always an error.

        Parameters
        ----------
        task: asyncio.Task
            The worker task that has stopped
        """
        if task.cancelled():
            self.__logger.error("Worker %s was cancelled unexpectedly.", task.get_name())
        elif isinstance(task.exception(), (MigrationError, SchemaChangedError)):
            # Not a fault of the worker. The message says what happened and what to do, a traceback does not help.
            self.__logger.critical("%s", task.exception())
        elif task.exception() is not None:
            self.__logger.error("Worker %s stopped with an error.", task.get_name(), exc_info=task.exception())
        else:
            self.__logger.error("Worker %s stopped unexpectedly.", task.get_name())

    async def __shutdown(self):
        self.__shutdown_event.set()

    async def shutdown(self):
        """
        Stops the daemon and gracefully disconnects from all clients.
        """
        self.__logger.warning("#################################################", extra=NOT_PUBLISHED)
        self.__logger.warning("Stopping Kraken...", extra=NOT_PUBLISHED)
        self.__logger.warning("#################################################", extra=NOT_PUBLISHED)

        # We should never have to do anything here, because if the __shutdown_event is set, the main loop shuts down and
        # cleans up.
        # In case the shutdown hangs, we will kill it now.
        # Get all running tasks
        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        # and stop them
        [task.cancel() for task in tasks]  # pylint: disable=expression-not-assigned
        # finally, wait for them to terminate
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass
        except Exception:  # pylint: disable=broad-except
            # We want to catch all exceptions on shutdown, except the asyncio.CancelledError
            # The exception will then be printed using the logger
            self.__logger.exception("Error while reaping tasks during shutdown")


async def main() -> int:
    """
    The main (infinite) loop that runs until Kraken has shut down.

    Returns
    -------
    int
        The exit code of the daemon
    """
    daemon = Kraken()
    try:
        return await daemon.run()
    except asyncio.CancelledError:
        # Silently swallow the error to suppress the noise, then terminate.
        return 0


def configure_logging() -> None:
    """
    Configure the log with the level of the settings, or with INFO and a warning, if the level is unknown. If the
    settings are invalid, use INFO: `Kraken.run()` reports it.
    """
    try:
        (settings,) = load_settings(LogSettings)
        level = settings.log_level
    except SettingsError:
        level = logging.INFO
    logging.basicConfig(
        format="%(asctime)s.%(msecs)03d %(levelname)-8s %(message)s",
        level=logging.INFO if level is None else level,
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    if level is None:
        logging.getLogger(__name__).warning("LOG_LEVEL is neither the name nor the number of a level. Using INFO.")


if __name__ == "__main__":
    # Report all mistakes managing asynchronous resources.
    # import warnings
    # warnings.simplefilter('always', ResourceWarning)
    configure_logging()

    sys.exit(asyncio.run(main()))
