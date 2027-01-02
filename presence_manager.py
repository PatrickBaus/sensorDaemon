"""
The PresenceManager publishes the hosts of this node and their devices via MQTT.
"""

import asyncio
import dataclasses
import itertools
import logging
from typing import Any
from uuid import UUID

import aiomqtt
import simplejson as json

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceFoundEvent, DeviceLostEvent, HostReleasedEvent, HostStateEvent
from mqtt_broker import MQTT_ERROR_MESSAGES, MQTTParams, extract_error_code, mqtt_client_id, reconnect_delay
from node_status import ANNOUNCE_INTERVAL, ANNOUNCE_TOPIC, NodeStatus, RequestThrottle

# The info and the online state ("kind") of the hosts and of the devices they found
MQTT_HOST_TOPIC = "nodes/{node_id}/hosts/{host_uuid}/{kind}"
MQTT_DEVICE_TOPIC = "nodes/{node_id}/hosts/{host_uuid}/devices/{device_uuid}/{kind}"


class PresenceManager:  # pylint: disable=too-many-instance-attributes
    """
    Publishes the hosts served by this node and the devices they found, e.g. Tinkerforge bricklets, as retained MQTT
    messages. Each host and each device has two topics: ``info`` describes it, ``online`` is ``true`` or ``false``::

        nodes/<node_id>/hosts/<host_uuid>/info
        nodes/<node_id>/hosts/<host_uuid>/online
        nodes/<node_id>/hosts/<host_uuid>/devices/<device_uuid>/info
        nodes/<node_id>/hosts/<host_uuid>/devices/<device_uuid>/online

    The host uuid is the id of the host config, the device uuid is the id of the sensor config of the device, because
    its uid can be changed. A Tinkerforge device without a config is published with ``"configured": false`` by the uuid
    derived from its uid, see device_presence.unconfigured_device_uuid(). The fields of the infos are described by
    HostStateEvent and DeviceFoundEvent.

    A host is online while its transport is connected, a device while its host sees it. A device, that is lost
    ungracefully, e.g. after an error, is kept as offline. The messages of a device are deleted by empty retained
    messages, when it went away gracefully (see DeviceLostEvent), when its sensor config is removed, when it is found
    by another host of this node, or when its host is released. The messages of a host are deleted, when it is
    released, i.e. no longer served by this node.

    All hosts and devices are published again every time the connection to the broker is established, and when a client
    asks for it via ``nodes/announce``, because some brokers, e.g. RabbitMQ, do not deliver retained messages to
    subscriptions with wildcards. These requests are answered at most once per `announce_interval`. Changes made while
    the broker is unreachable are published after reconnecting.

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
        for host in itertools.cycle(self.__broker.hosts):
            await asyncio.sleep(reconnect_delay(previous_reconnect_attempt, self.__reconnect_interval))
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            try:
                async with self.__broker.client(host, f"Labkraken-{self.__client_id}_presence") as mqtt_client:
                    self.__logger.info(
                        "Worker (%s): Publishing the hosts and devices of this node to MQTT broker (%s).",
                        worker_name,
                        host,
                    )
                    error_code = 0
                    await self._session(mqtt_client)
            except Exception as exc:  # pylint: disable=broad-except
                mqtt_error_code = extract_error_code(exc)
                if mqtt_error_code is None:
                    self.__logger.exception(
                        "Worker (%s): Error while publishing the hosts and devices to MQTT broker (%s). "
                        "Reconnecting.",
                        worker_name,
                        host,
                    )
                elif mqtt_error_code != error_code:  # Only log an error once
                    message = MQTT_ERROR_MESSAGES.get(
                        mqtt_error_code, f"Error {mqtt_error_code} of MQTT broker (%s). Retrying."
                    )
                    self.__logger.error("Worker (%s): %s", worker_name, message % str(host))
                    error_code = mqtt_error_code

    async def run(self) -> None:
        """
        Collect the presence events from the event bus and publish them.
        """
        publisher = asyncio.create_task(self._publisher(), name="MQTT presence publisher")
        try:
            async for event in event_bus.subscribe(PRESENCE_EVENT_TOPIC):
                self.handle_event(event)
        finally:
            publisher.cancel()
            await asyncio.gather(publisher, return_exceptions=True)
