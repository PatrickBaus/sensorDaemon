"""
This file contains the implementation of the managers for the sensor hosts. All
hosts of a certain type are managed by their managers. The managers configure the
hosts and extract the data stream from them.
"""

# pylint: disable=too-many-lines  # The managers share the MQTT connection helpers. Splitting them is a separate change.

import asyncio
import dataclasses
import ipaddress
import itertools
import logging
import re
import ssl
from contextlib import AsyncExitStack
from typing import Any, AsyncGenerator, NamedTuple, Unpack
from uuid import UUID, uuid4

import aiomqtt
import simplejson as json
from aiostream import operator, pipe, stream, streamcontext
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import BaseModel, field_validator

from async_event_bus import TopicNotRegisteredError, event_bus
from data_types import (
    PRESENCE_EVENT_TOPIC,
    DataEvent,
    DeviceFoundEvent,
    DeviceLostEvent,
    HostReleasedEvent,
    HostStateEvent,
)
from databases import CONTEXTS as DATABASE_CONTEXTS
from databases import DatabaseParams, MongoDb
from datagram_statistics import DatagramStatistics
from errors import SchemaChangedError, UnknownDriverError
from helper_functions import cancel_all_tasks, catch, iterate_safely, retry
from mqtt_client import MqttClient
from node_status import ANNOUNCE_INTERVAL, ANNOUNCE_TOPIC, NodeStatus, RequestThrottle
from sensor_registry import HostEntry, tracked_host
from sensors.transports.transport_factory import transport_factory

EVENT_BUS_DATA = "sensor_data/all"
# A host config without a node id is served by all nodes. The database model uses the nil UUID as the default node id.
UNASSIGNED_NODE_IDS = (None, UUID(int=0))
MQTT_DATA_TOPIC = "sensors/{driver}/{uid}/{sid}"
# The info and the online state ("kind") of the hosts and of the devices they found
MQTT_HOST_TOPIC = "nodes/{node_id}/hosts/{host_uuid}/{kind}"
MQTT_DEVICE_TOPIC = "nodes/{node_id}/hosts/{host_uuid}/devices/{device_uuid}/{kind}"


# A host with an optional port: Either "[IPv6 address]:port" or "hostname:port". The port is optional.
HOST_PORT_REGEX = re.compile(r"^(?:\[(?P<ipv6>[^\]]+)\]|(?P<hostname>[^:\[\]]+))(?::(?P<port>[0-9]{1,5}))?$")
# A label of a hostname (RFC 1123, https://www.rfc-editor.org/rfc/rfc1123): letters, digits and hyphens, not at the
# start or the end, at most 63 characters. Internationalized names in their ASCII form (xn--...) are such labels, too.
HOSTNAME_LABEL_REGEX = re.compile(r"^[0-9A-Za-z](?:[0-9A-Za-z-]{0,61}[0-9A-Za-z])?$")
DEFAULT_MQTT_PORT = 1883
DEFAULT_MQTTS_PORT = 8883
# The schemes of the brokers and whether the connection is encrypted
MQTT_SCHEMES = {"mqtt": False, "mqtts": True}


class Broker(NamedTuple):
    """An MQTT broker. As a string, it is "host:port" or, if the connection is encrypted, "mqtts://host:port"."""

    hostname: str
    port: int
    tls: bool = False

    def __str__(self) -> str:
        hostname = f"[{self.hostname}]" if ":" in self.hostname else self.hostname
        return f"{'mqtts://' if self.tls else ''}{hostname}:{self.port}"

    def tls_context(self, insecure: bool = False) -> ssl.SSLContext | None:
        """
        Return the TLS settings of the connection, None if it is not encrypted. The certificate of the broker must be
        valid for the hostname and signed by an authority, that the system trusts. The environment variable
        SSL_CERT_FILE replaces the file with the trusted authorities.

        Parameters
        ----------
        insecure: bool, default=False
            For testing only: accept any certificate, so anyone can pose as the broker.
        """
        if not self.tls:
            return None
        context = ssl.create_default_context()
        if insecure:
            context.check_hostname = False  # It must be off, before the check of the certificate can be turned off
            context.verify_mode = ssl.CERT_NONE
        return context


def parse_host(host: str) -> Broker:
    """
    Parse a hostname, IPv4 or IPv6 address with an optional port. IPv6 addresses must be enclosed in brackets.

    Parameters
    ----------
    host: str
        The host to parse, e.g. "example.com:1883", "mqtt-broker", "192.168.1.2:1883" or "[::1]:1883". With the
        scheme mqtts://, e.g. "mqtts://example.com", the connection is encrypted, with mqtt:// or no scheme it is not.

    Returns
    -------
    Broker
        The hostname or address, the port and whether to use TLS. If no port or port 0 is given, the port is 1883, with
        TLS 8883.

    Raises
    ------
    ValueError
        If the host is not a valid hostname, address or port.
    """
    scheme, separator, location = host.rpartition("://")
    if separator and scheme.lower() not in MQTT_SCHEMES:
        raise ValueError(f"'{scheme}://' is not supported. Use mqtts:// (TLS) or mqtt:// (no encryption).")
    tls = MQTT_SCHEMES.get(scheme.lower(), False)
    match = HOST_PORT_REGEX.match(location)
    if match is None:
        raise ValueError(f"'{host}' is not a valid hostname.")
    port = int(match.group("port")) if match.group("port") else 0
    if port > 65535:
        raise ValueError(f"'{host}' has an invalid port number.")
    port = port or (DEFAULT_MQTTS_PORT if tls else DEFAULT_MQTT_PORT)

    if match.group("ipv6") is not None:
        address = ip_address(match.group("ipv6"))
        if address is None or ":" not in address:
            raise ValueError(f"'{host}' is not a valid IPv6 address.")
        return Broker(address, port, tls)

    hostname = match.group("hostname")
    address = ip_address(hostname)
    if address is not None:
        return Broker(address, port, tls)
    if not is_hostname(hostname):
        raise ValueError(f"'{host}' is not a valid hostname.")
    return Broker(hostname, port, tls)


def ip_address(text: str) -> str | None:
    """
    Return the IP address in `text` in its normal form, None if `text` is no IP address.

    Parameters
    ----------
    text: str
        An IPv4 or IPv6 address (without brackets), or anything else.

    Returns
    -------
    str or None
        The address, or None.

    Raises
    ------
    ValueError
        If `text` is the unspecified address (0.0.0.0 or ::), which is no host to connect to.
    """
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    if address.is_unspecified:
        raise ValueError(f"'{text}' is the unspecified address, not a host.")
    return str(address)


def is_hostname(hostname: str) -> bool:
    """
    Return whether `hostname` is a valid hostname: labels of letters, digits and hyphens (see HOSTNAME_LABEL_REGEX),
    at most 253 characters, a trailing dot allowed. The last label is not all digits, so that an invalid IPv4 address
    like 999.1.1.1 is no hostname either.

    Parameters
    ----------
    hostname: str
        The name to check.

    Returns
    -------
    bool
        True if it is a valid hostname.
    """
    name = hostname[:-1] if hostname.endswith(".") else hostname
    labels = name.split(".")
    return len(name) <= 253 and all(HOSTNAME_LABEL_REGEX.match(label) for label in labels) and not labels[-1].isdigit()


class MQTTParams(BaseModel):
    """
    Parameters used to connect to the MQTT broker.

    Parameters
    ----------
    hosts: List of Broker
        The servers of a cluster. If no port or port number 0 is provided, it defaults to 1883, with TLS to 8883.
    username: str or None
        The username used for authentication. Set to None if no username is required
    password: str or None
        The password used for authentication. Set to None if no username is required
    tls_insecure: bool, default=False
        For testing only: do not check the certificates of the brokers
    """

    hosts: list[Broker]
    username: str | None
    password: str | None
    tls_insecure: bool = False

    @field_validator("hosts", mode="before")
    @classmethod
    def ensure_list_of_hosts(cls, value: str) -> list[Broker]:
        """
        Parse a list of MQTT broker hosts.

        Parameters
        ----------
        value: str
            Either a single hostname:port string or a comma-separated list of hostname:port strings.

        Returns
        -------
        list of Broker
            The brokers.
        """
        if "@" in value:  # It might contain a password, so it is not shown
            raise ValueError(
                "The hosts must not contain a login. It belongs in MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD."
            )
        try:
            return [parse_host(host.strip()) for host in value.split(",")]
        except ValueError as exc:
            raise ValueError(f"'{value}' is not a valid hostname or list of hostnames. {exc}") from None


def mqtt_client_id(node_id: UUID | None) -> str:
    """
    The MQTT client id must be unique per broker. Otherwise, the broker disconnects the existing client when another
    client connects with the same id. Without a node id, use a random id for this instance.

    Parameters
    ----------
    node_id: UUID or None
        The id of this node

    Returns
    -------
    str
        The client id
    """
    return str(node_id) if node_id is not None else f"no-node-id-{uuid4()}"


# The messages of the known errors of the connection to an MQTT broker, by their reason code, errno or message, see
# MqttManager._mqtt_error_code(). They are formatted with the broker.
MQTT_ERROR_MESSAGES: dict[str | int, str] = {
    4: "The client is currently not connected to the MQTT broker (%s). Retrying.",
    7: "The connection to MQTT broker (%s) was lost. Retrying.",
    104: "MQTT broker (%s) reset the connection. Retrying.",
    111: "Connection refused by MQTT broker (%s). Retrying.",
    113: "MQTT broker (%s) is unreachable. Retrying.",
    128: "MQTT broker (%s) raised an unspecified error (128). Retrying.",
    134: "Invalid username or password for MQTT broker (%s). Retrying.",
    -2: "Failure in name resolution of MQTT broker (%s). Retrying.",
    -3: "Temporary failure in name resolution of MQTT broker (%s). Retrying.",
    -5: "Unknown host name of MQTT broker (%s). Retrying.",
    "timed out": "The connection to MQTT broker (%s) timed out. Retrying.",
    # aiomqtt did not get the confirmation of a message in time. The message is published again after reconnecting.
    "Operation timed out": "MQTT broker (%s) did not confirm a message in time. Reconnecting.",
}


def _is_refused_by_brokers(code_point: int) -> bool:
    """
    Return whether a broker may close the connection, when a topic contains the character: the null character, which
    MQTT forbids, the control characters (U+0001 to U+001F and U+007F to U+009F) and the Unicode noncharacters (U+FDD0
    to U+FDEF and the last two code points of each plane), which it advises against.
    """
    return (
        code_point < 0x20
        or 0x7F <= code_point <= 0x9F
        or 0xFDD0 <= code_point <= 0xFDEF
        or code_point & 0xFFFE == 0xFFFE
    )


class MqttManager:
    """This manager will take the sensor data from the event_bus backend and publish them onto the MQTT network"""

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
        Grabs the output data from the event bus and pushes it to a worker queue,
        so that multiple workers can then publish it via MQTT.

        Parameters
        ----------
        output_queue: asyncio.Queue
            The output queue to aggregate the data to.
        """
        event: DataEvent
        async for event in event_bus.subscribe("wamp/publish"):
            self.__statistics.received += 1
            try:
                # Events are DataEvents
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

    @staticmethod
    def _calculate_timeout(last_reconnect_attempt: float, reconnect_interval: float) -> float:
        """
        Calculates the time to wait between reconnect attempts.
        Parameters
        ----------
        last_reconnect_attempt: A timestamp in seconds
        reconnect_interval: The reconnect interval in seconds

        Returns
        -------
        float
            The number of seconds to wait. This is a number greater than 0.
        """
        return max(0.0, reconnect_interval - (asyncio.get_running_loop().time() - last_reconnect_attempt))

    @staticmethod
    def _mqtt_error_code(exc: Exception) -> str | int | None:
        """
        Extract the error code of an MQTT connection error.

        Parameters
        ----------
        exc: Exception
            The error raised while connected to the broker

        Returns
        -------
        str or int or None
            The MQTT reason code, the errno or the error message. None if the error is not an MQTT connection error.
        """
        if isinstance(exc, aiomqtt.MqttCodeError):
            return exc.rc.value if isinstance(exc.rc, ReasonCode) else exc.rc
        if isinstance(exc, ConnectionRefusedError):
            return 111  # Connection refused is code 111
        if isinstance(exc, aiomqtt.MqttError) and str(exc) == "Disconnected during message iteration":
            return 7  # The connection was lost while waiting for messages, like MQTT_ERR_CONN_LOST
        if isinstance(exc, aiomqtt.MqttError):
            error = re.search(r"\[Errno ([+-]?\d+)]", str(exc))
            return int(error.group(1)) if error is not None else str(exc)
        return None

    def _log_mqtt_error_code(
        self,
        worker_name: str,
        host: Broker,
        error_code: str | int | None,
        previous_error_code: str | int | None,
    ) -> None:
        """
        Log the MQTT error codes as human-readable errors to the logger (error log level). If the code is unknown, log
        it as an exception for debugging. Suppresses errors if they are repeated.
        Parameters
        ----------
        worker_name: str
            The name of the worker, prepended to the message
        host: Broker
            The broker
        error_code: str or int or None
            The current error code. It is None if the MQTT client raised an error without a return code.
        previous_error_code: str or int or None
            The error code of the previous error or None if there was none.
        """
        if error_code == previous_error_code:
            return  # Only log an error once
        message = MQTT_ERROR_MESSAGES.get(error_code) if error_code is not None else None
        if isinstance(error_code, str) and error_code.startswith("[SSL"):  # E.g. the certificate is not trusted
            self.__logger.error(
                "Worker (%s): No encrypted connection to MQTT broker (%s): %s. Retrying.", worker_name, host, error_code
            )
        elif message is None:
            self.__logger.exception("Worker (%s): MQTT connection error (code: %s). Retrying.", worker_name, error_code)
        else:
            self.__logger.error("Worker (%s): %s", worker_name, message % str(host))

    @staticmethod
    async def _publish(mqtt_client: aiomqtt.Client, topic: str, payload: str) -> None:
        """
        Publish a sensor reading.

        Parameters
        ----------
        mqtt_client: aiomqtt.Client
            The client connected to the broker
        topic: str
            The topic from the sensor config
        payload: str
            The JSON encoded reading

        Raises
        ------
        ValueError
            If the topic is not valid. The client refuses an empty topic, wildcards and more than 65535 bytes. It sends
            the characters, that MQTT does not allow or advises against, and brokers answer by closing the connection.
        """
        if any(_is_refused_by_brokers(ord(character)) for character in topic):
            raise ValueError("The topic contains a control character or a Unicode noncharacter.")
        await mqtt_client.publish(topic, payload=payload, qos=2)

    async def consumer(  # pylint: disable=too-many-branches,too-many-locals
        self,
        input_queue: asyncio.Queue[tuple[str, dict[str, str | float | int]]],
        worker_name,
        reconnect_interval: int = 5,
    ) -> None:
        """
        Pushes the data from the input queue to the MQTT broker. It will make sure
        that no data is lost if the MQTT broker disconnects.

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
        for host in itertools.cycle(self.__broker.hosts):  # iterate over the list of hostnames until the end of time
            # Wait for at least reconnect_interval before connecting again
            timeout = self._calculate_timeout(previous_reconnect_attempt, reconnect_interval)
            if round(timeout) > 0:
                # Do not print '0 s' as this is confusing.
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
                async with MqttClient(
                    identifier=f"Labkraken-{self.__client_id}_worker-{worker_name}",
                    hostname=host.hostname,
                    port=host.port,
                    tls_context=host.tls_context(self.__broker.tls_insecure),
                    **self.__broker.model_dump(exclude={"hosts", "tls_insecure"}),
                ) as mqtt_client:
                    self.__logger.info("Worker (%s): Successfully connected to MQTT broker (%s).", worker_name, host)
                    while "loop not cancelled":
                        if event is None:
                            # only get new data if we have pushed everything to the broker
                            event = await input_queue.get()
                        try:
                            topic, payload = event
                            # convert payload to JSON
                            # Typically sensors return data as decimals or ints to preserve the precision.
                            # Instruments report overloads as NaN or +-Infinity. Encode them as the (non-standard)
                            # JSON tokens NaN, Infinity and -Infinity like simplejson did before v4.2 instead of
                            # dropping the measurement.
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
                            try:
                                await self._publish(mqtt_client, topic, encoded_payload)
                            except ValueError as exc:
                                # Publishing it again would fail again and keep this worker from all other events
                                self.__logger.error(
                                    "Worker (%s): Cannot publish to the topic %r: %s Dropping event. Change the topic"
                                    " in the sensor config.",
                                    worker_name,
                                    topic,
                                    exc,
                                )
                                self.__statistics.dropped += 1
                            else:
                                self.__statistics.published += 1

                        # The event was either dropped or published
                        event = None  # Get a new event to publish
                        input_queue.task_done()
                        error_code = 0  # 0 = success
            except Exception as exc:  # pylint: disable=broad-except
                # Catch all exceptions, log them, then try to restart the worker.
                mqtt_error_code = self._mqtt_error_code(exc)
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
        Publishes the status of this node to the MQTT broker. The worker uses its own connection, because the broker
        publishes the last will of a connection when it is lost. The last will tells the clients, that this node is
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
        for host in itertools.cycle(self.__broker.hosts):  # iterate over the list of hostnames until the end of time
            await asyncio.sleep(self._calculate_timeout(previous_reconnect_attempt, reconnect_interval))
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            # The last will is sent when connecting, so the address must be known before.
            address = await node_status.address(host.hostname, host.port)
            try:
                async with MqttClient(
                    identifier=f"Labkraken-{self.__client_id}_status",
                    hostname=host.hostname,
                    port=host.port,
                    tls_context=host.tls_context(self.__broker.tls_insecure),
                    will=node_status.last_will(),
                    **self.__broker.model_dump(exclude={"hosts", "tls_insecure"}),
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
                mqtt_error_code = self._mqtt_error_code(exc)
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
        The main task that spawns all workers.
        """
        async with AsyncExitStack() as stack:
            tasks: set[asyncio.Task] = set()
            stack.push_async_callback(self.cancel_tasks, tasks)
            event_queue: asyncio.Queue[tuple[str, dict]] = asyncio.Queue()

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


class PresenceManager:  # pylint: disable=too-many-instance-attributes
    """
    Publishes the hosts served by this node and the devices discovered by them, e.g. Tinkerforge bricklets, as retained
    MQTT messages. Each host and each device has two topics: ``info`` describes it, ``online`` is ``true`` or
    ``false``::

        nodes/<node_id>/hosts/<host_uuid>/info
        nodes/<node_id>/hosts/<host_uuid>/online
        nodes/<node_id>/hosts/<host_uuid>/devices/<device_uuid>/info
        nodes/<node_id>/hosts/<host_uuid>/devices/<device_uuid>/online

    The host uuid is the id of the host config, the device uuid is the id of the sensor config of the device, because
    its uid can be changed. A Tinkerforge device without a config is published as well, by the uuid derived from its uid
    (see device_presence.unconfigured_device_uuid()), with ``"configured": false``. The device info also carries the
    ``uid`` of a Tinkerforge device or the serial number of a LabNode (null for generic sensors), so that a config can
    be created for it, and the numeric ``device_type``, the device identifier of a Tinkerforge device or a LabNode in
    tinkerforge-async or labnode-async (null for generic sensors). Unlike the human-readable ``driver``, it is stable,
    so clients can look up the device, e.g. the names of its sids, in these libraries. A host is online while its
    transport is connected. The ``started`` of a host is the time, when this node started to serve it. It does not
    change, when the host connects or disconnects. A device is online while its host sees it. A device, that is lost
    ungracefully, e.g. after an error, is kept as offline. Its messages are deleted by publishing empty retained
    messages, when it went away gracefully (see DeviceLostEvent), when its sensor config is removed, when it is found by
    another host of this node, or when its host is released. The messages of a host are deleted, when it is released,
    i.e. no longer served by this node. Every time the connection to the broker is (re)established, all hosts and
    devices are published again. Changes made while the broker is unreachable are published after reconnecting. All
    hosts and devices are also published again, when a client asks for it via ``nodes/announce``, because some brokers,
    e.g. RabbitMQ, do not deliver retained messages to subscriptions with wildcards. These requests are answered at most
    once per `announce_interval`.

    The info payloads carry ``node_started``, the ``started`` of the node status. A message is only current while the
    node is online and its ``node_started`` matches the ``started`` of the node info, so clients can ignore the
    leftovers of an earlier run, e.g. of a node that crashed.

    Parameters
    ----------
    node_status: NodeStatus
        The status of this node. It provides the node id and the start time.
    broker_params: MQTTParams
        The MQTT brokers
    reconnect_interval: float, default=5
        The time in seconds to wait between connection attempts.
    announce_interval: float, default=ANNOUNCE_INTERVAL
        The minimum time in seconds between two answers to the requests of clients to publish the hosts and devices
        again
    """

    def __init__(
        self,
        node_status: NodeStatus,
        broker_params: MQTTParams,
        reconnect_interval: float = 5,
        announce_interval: float = ANNOUNCE_INTERVAL,
    ) -> None:
        node_id = node_status.info.node_id
        self.__client_id = mqtt_client_id(node_id)
        self.__node_status = node_status
        self.__broker = broker_params
        self.__reconnect_interval = reconnect_interval
        self.__announce_interval = announce_interval
        self.__logger = logging.getLogger(__name__)
        self.__devices: dict[tuple[UUID, UUID], DeviceFoundEvent] = {}
        self.__online: dict[tuple[UUID, UUID], bool] = {}
        self.__hosts: dict[UUID, HostStateEvent] = {}
        # The latest message of each topic, that is not published yet. An empty payload deletes the retained message.
        self.__pending: dict[str, str] = {}
        self.__changed = asyncio.Event()

    @property
    def devices(self) -> dict[tuple[UUID, UUID], DeviceFoundEvent]:
        """
        Returns
        -------
        dict of tuple of (UUID, UUID) and DeviceFoundEvent
            The known devices, online or offline, by host uuid and device uuid
        """
        return dict(self.__devices)

    @property
    def online(self) -> dict[tuple[UUID, UUID], bool]:
        """
        Returns
        -------
        dict of tuple of (UUID, UUID) and bool
            Whether the known devices are online by host uuid and device uuid
        """
        return dict(self.__online)

    @property
    def hosts(self) -> dict[UUID, HostStateEvent]:
        """
        Returns
        -------
        dict of UUID and HostStateEvent
            The state of the hosts served by this node by host uuid
        """
        return dict(self.__hosts)

    @property
    def pending(self) -> dict[str, str]:
        """
        Returns
        -------
        dict of str and str
            The messages not published yet by topic
        """
        return dict(self.__pending)

    def host_topic(self, host_uuid: UUID, kind: str) -> str:
        """
        Parameters
        ----------
        host_uuid: UUID
            The uuid of the host config
        kind: str
            Either "info" or "online"

        Returns
        -------
        str
            The MQTT topic of the info or the online state of the host
        """
        return MQTT_HOST_TOPIC.format(node_id=self.__node_status.info.node_id, host_uuid=host_uuid, kind=kind)

    def host_info(self, event: HostStateEvent) -> str:
        """
        Parameters
        ----------
        event: HostStateEvent
            The state of the host

        Returns
        -------
        str
            The JSON encoded info of a host
        """
        return json.dumps(
            {
                "label": event.label,
                "driver": event.driver,
                "address": event.address,
                "enabled": event.enabled,
                "started": event.started,
                "node_started": self.__node_status.started,
            }
        )

    def device_topic(self, host_uuid: UUID, device_uuid: UUID, kind: str) -> str:
        """
        Parameters
        ----------
        host_uuid: UUID
            The uuid of the host config, that found the device
        device_uuid: UUID
            The uuid of the device
        kind: str
            Either "info" or "online"

        Returns
        -------
        str
            The MQTT topic of the info or the online state of the device
        """
        return MQTT_DEVICE_TOPIC.format(
            node_id=self.__node_status.info.node_id, host_uuid=host_uuid, device_uuid=device_uuid, kind=kind
        )

    def device_info(self, event: DeviceFoundEvent) -> str:
        """
        Parameters
        ----------
        event: DeviceFoundEvent
            The device

        Returns
        -------
        str
            The JSON encoded info of a device
        """
        return json.dumps(
            {
                "label": event.label,
                "driver": event.driver,
                "enabled": event.enabled,
                "uid": event.uid,
                "device_type": event.device_type,
                "configured": event.configured,
                "started": event.timestamp,
                "node_started": self.__node_status.started,
            }
        )

    def _queue_host(self, event: HostStateEvent, info: bool = True, online: bool = True) -> None:
        """Queue the info, unless `info` is False, and the online state, unless `online` is False, of a host."""
        if info:
            self.__pending[self.host_topic(event.host_uuid, "info")] = self.host_info(event)
        if online:
            self.__pending[self.host_topic(event.host_uuid, "online")] = json.dumps(event.connected)

    def _queue_device(self, key: tuple[UUID, UUID], online: bool = True) -> None:
        """Queue the info and, unless `online` is False, the online state of a device."""
        self.__pending[self.device_topic(*key, "info")] = self.device_info(self.__devices[key])
        if online:
            self.__pending[self.device_topic(*key, "online")] = json.dumps(self.__online[key])

    def _remove_device(self, key: tuple[UUID, UUID]) -> None:
        """Forget a device and queue the deletion of its messages."""
        del self.__devices[key]
        del self.__online[key]
        for kind in ("info", "online"):
            self.__pending[self.device_topic(*key, kind)] = ""

    def _found(self, event: DeviceFoundEvent) -> None:
        """
        A host found a device or the config of the device changed. The device is online. The same device on another host
        of this node is removed, because it has moved.
        """
        key = (event.host_uuid, event.device_uuid)
        for other in [other for other in self.__devices if other[1] == event.device_uuid and other != key]:
            self._remove_device(other)
        previous = self.__devices.get(key)
        was_online = previous is not None and self.__online[key]
        if previous is not None and was_online:
            # The device was enumerated again or its config changed. Keep the time it was found.
            event = dataclasses.replace(event, timestamp=previous.timestamp)
            if event == previous:
                return
        self.__devices[key] = event
        self.__online[key] = True
        self._queue_device(key, online=not was_online)

    def _lost(self, event: DeviceLostEvent) -> None:
        """
        A device is gone. It is offline, unless it is removed, i.e. it went away gracefully or its config was removed.
        Then its messages are deleted. A device, that is not known (anymore), is ignored, so a device, that is lost
        after it was removed, stays removed.
        """
        for key in [key for key in self.__devices if key[0] == event.host_uuid and event.device_uuid in (None, key[1])]:
            if event.removed:
                self._remove_device(key)
            elif self.__online[key]:
                self.__online[key] = False
                self.__pending[self.device_topic(*key, "online")] = json.dumps(False)

    def _released(self, event: HostReleasedEvent) -> None:
        """The host is no longer served by this node. Its messages and the messages of its devices are deleted."""
        for key in [key for key in self.__devices if key[0] == event.host_uuid]:
            self._remove_device(key)
        if self.__hosts.pop(event.host_uuid, None) is not None:
            for kind in ("info", "online"):
                self.__pending[self.host_topic(event.host_uuid, kind)] = ""

    def handle_event(self, event: Any) -> None:
        """
        Update the registry of hosts and devices and queue the messages to publish.

        Parameters
        ----------
        event: DeviceFoundEvent or DeviceLostEvent or HostStateEvent or HostReleasedEvent
            The event sent by a transport, a sensor or the sensor registry
        """
        if isinstance(event, DeviceFoundEvent):
            self._found(event)
        elif isinstance(event, DeviceLostEvent):
            self._lost(event)
        elif isinstance(event, HostReleasedEvent):
            self._released(event)
        elif isinstance(event, HostStateEvent):
            previous = self.__hosts.get(event.host_uuid)
            self.__hosts[event.host_uuid] = event
            # The info does not contain the connected state, so it is only published again, if it changed
            self._queue_host(
                event,
                info=previous is None or self.host_info(previous) != self.host_info(event),
                online=previous is None or previous.connected != event.connected,
            )
        else:
            self.__logger.error("Dropping malformed presence event: %s", event)
            return
        self.__changed.set()

    def _queue_all(self) -> None:
        """Queue all hosts and devices to be published again."""
        for host in self.__hosts.values():
            self._queue_host(host)
        for key in self.__devices:
            self._queue_device(key)

    async def _announce(self) -> None:
        """Publish all hosts and devices again."""
        self._queue_all()
        self.__changed.set()

    @staticmethod
    async def _receive_requests(mqtt_client: aiomqtt.Client, throttle: RequestThrottle) -> None:
        """
        Pass the requests of clients to publish the hosts and devices again to the throttle. Return or raise, when the
        connection is lost.

        Parameters
        ----------
        mqtt_client: aiomqtt.Client
            The client connected to the broker
        throttle: RequestThrottle
            The throttle, that publishes the hosts and devices again
        """
        # Iterating the messages raises an MqttError, when the connection is lost.
        async for message in mqtt_client.messages:
            if message.topic.matches(ANNOUNCE_TOPIC):
                throttle.request()

    async def _session(self, mqtt_client: aiomqtt.Client) -> None:
        """Publish all hosts and devices, then every change, until the connection fails."""
        self._queue_all()
        await mqtt_client.subscribe(ANNOUNCE_TOPIC, qos=1)
        throttle = RequestThrottle(self.__announce_interval)
        announcer = asyncio.create_task(throttle.run(self._announce))
        # Watch the connection while waiting for changes. Otherwise, a lost connection would only be noticed by the
        # next publish and the hosts and devices would not be published again after a broker restart without
        # persistence.
        watcher = asyncio.create_task(self._receive_requests(mqtt_client, throttle))
        try:
            while "connected":
                self.__changed.clear()
                while self.__pending:
                    topic, payload = next(iter(self.__pending.items()))
                    await mqtt_client.publish(topic, payload=payload or None, qos=1, retain=True)
                    if self.__pending.get(topic) == payload:  # Unless it was changed while publishing
                        del self.__pending[topic]
                changed = asyncio.create_task(self.__changed.wait())
                try:
                    await asyncio.wait((changed, watcher), return_when=asyncio.FIRST_COMPLETED)
                finally:
                    changed.cancel()
                if watcher.done():
                    watcher.result()  # Raises the error of the lost connection
                    raise aiomqtt.MqttError("Disconnected during message iteration")
        finally:
            watcher.cancel()
            announcer.cancel()

    async def _publisher(self) -> None:
        """Connect to the brokers in turn and publish the hosts and devices. Reconnect, if the connection fails."""
        worker_name = "presence"
        error_code: str | int = 0  # 0 = success
        previous_reconnect_attempt = asyncio.get_running_loop().time() - self.__reconnect_interval
        for host in itertools.cycle(self.__broker.hosts):  # iterate over the list of hostnames until the end of time
            # pylint: disable=protected-access  # Share the connection helpers of the MqttManager
            await asyncio.sleep(MqttManager._calculate_timeout(previous_reconnect_attempt, self.__reconnect_interval))
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            try:
                async with MqttClient(
                    identifier=f"Labkraken-{self.__client_id}_presence",
                    hostname=host.hostname,
                    port=host.port,
                    tls_context=host.tls_context(self.__broker.tls_insecure),
                    **self.__broker.model_dump(exclude={"hosts", "tls_insecure"}),
                ) as mqtt_client:
                    self.__logger.info(
                        "Worker (%s): Publishing the hosts and devices of this node to MQTT broker (%s).",
                        worker_name,
                        host,
                    )
                    error_code = 0
                    await self._session(mqtt_client)
            except Exception as exc:  # pylint: disable=broad-except
                mqtt_error_code = MqttManager._mqtt_error_code(exc)
                if mqtt_error_code is None:
                    self.__logger.exception(
                        "Worker (%s): Error while publishing the hosts and devices to MQTT broker (%s). "
                        "Reconnecting.",
                        worker_name,
                        host,
                    )
                elif mqtt_error_code != error_code:  # Only log an error once
                    self.__logger.error(
                        "Worker (%s): Error %s of MQTT broker (%s). Retrying.",
                        worker_name,
                        mqtt_error_code,
                        host,
                    )
                    error_code = mqtt_error_code

    async def run(self) -> None:
        """
        The main task. It collects the presence events of the transports and publishes them.
        """
        publisher = asyncio.create_task(self._publisher(), name="MQTT presence publisher")
        try:
            async for event in event_bus.subscribe(PRESENCE_EVENT_TOPIC):
                self.handle_event(event)
        finally:
            publisher.cancel()
            await asyncio.gather(publisher, return_exceptions=True)


class DatabaseManager:
    """This manager reads the configuration data from the database and publishes it on the event_bus network."""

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
        The main task that spawns all workers.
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
            except SchemaChangedError:
                # This version cannot read the configs of the new schema. Stop Kraken, including the sensors, that are
                # running with the old configs.
                raise
            except Exception:  # pylint: disable=broad-except
                # Catch all exceptions, log them, then try to restart the worker.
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
    """This manager creates the sensor objects and reads data from them to publish it onto the event_bus."""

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
            # catch all exceptions here, because a faulty driver should not bring down the daemon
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
        A host is served by this node, if it is assigned to this logger node, whether it is enabled or not. This is the
        case if either this node has no uuid, the config has no node id (served by all nodes) or the config matches this
        node id. A disabled host is served, but not connected.

        Parameters
        ----------
        node_id: UUID
            The uuid of this logger node
        config: dict
            The configuration dictionary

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
            The configuration dictionary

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
                stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{item}/update")),
            )
            | pipe.until(lambda config: config is None)
            # A disabled host is still served, so that its state is published
            | pipe.map(self._served_config)
            | pipe.map(lambda config: (self._create_transport(config), config is not None and config["enabled"]))
            | pipe.switchmap(lambda item: stream.empty() if item[0] is None else self._serve_host(*item))
            | pipe.action(lambda data: event_bus.publish("wamp/publish", data))
        )

        await sensor_stream
