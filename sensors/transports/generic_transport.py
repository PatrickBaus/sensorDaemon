"""
This is a generic transport driver implementing the basic streams used by transports that cannot enumerate their
devices.
"""

import logging
from abc import ABC, abstractmethod
from typing import Any
from uuid import UUID

from aiostream import Stream, pipe, stream

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, DeviceLostEvent
from device_presence import DevicePresence
from errors import UnknownDriverError
from helper_functions import call_safely, context, describe_exit, retry
from sensor_registry import sensor_registry
from sensors.factories.sensor_factory import sensor_factory


class GenericTransport(ABC):
    """
    The transport base class for a generic connection.
    """

    @property
    def reconnect_interval(self) -> float:
        """
        Returns
        -------
        float
            The reconnect interval in seconds
        """
        return self.__reconnect_interval

    @property
    def uuid(self) -> UUID:
        """
        Returns
        -------
        UUID
            The unique identifier of the transport
        """
        return self.__uuid

    @property
    def name(self) -> str:
        """
        Returns
        -------
        str
            The name of the transport. Like Ethernet, GPIB, etc.
        """
        return self.__name

    @property
    @abstractmethod
    def uri(self) -> str:
        """
        Returns
        -------
        str
            The address of the transport. Must be implemented by the transport.
        """

    @property
    def label(self) -> str:
        """
        Returns
        -------
        str
            A label as a human-readable descriptor of the transport.
        """
        return self.__label

    def __init__(
        self,
        uuid: UUID,
        database_topic: str,
        transport_name: str,
        reconnect_interval: float | None,
        label: str,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """
        Parameters
        ----------
        uuid: UUID
            The id of the host config of the transport
        database_topic: str
            The event bus topic, that serves the sensor configs of the transport, e.g. "db_generic_sensors"
        transport_name: str
            The name or type of the transport for the log
        reconnect_interval: float or None
            The time in seconds between two attempts to connect. None is 1 second.
        label: str
            The label of the host config
        *args: Any
            Passed to the next class in the method resolution order, i.e. the connection
        **kwargs: Any
            Passed to the next class in the method resolution order, i.e. the connection
        """
        super().__init__(*args, **kwargs)
        self.__uuid = uuid
        self.__database_topic = database_topic
        self.__name = transport_name
        self.__reconnect_interval = reconnect_interval if reconnect_interval is not None else 1
        self.__label = label
        # The presences of the devices of this host. They are kept between connections, so that a device is announced
        # with the *IDN? reply read last, e.g. after a reconnect, instead of the name of its driver.
        self.__presences: dict[tuple[UUID, str], DevicePresence] = {}

    @staticmethod
    def _create_device(transport: Any, config: dict[str, Any] | None) -> tuple[dict[str, Any] | None, Any]:
        if config is None:
            return None, None
        try:
            return config, sensor_factory.get(connection=transport, **config)
        except UnknownDriverError:
            logging.getLogger(__name__).warning("No driver available for device '%s'", config["driver"])
        except Exception:  # pylint: disable=broad-except
            # A faulty driver or a wrong setting must not stop the transport. It keeps listening for new configs.
            logging.getLogger(__name__).exception("Error while creating device '%s'", config["driver"])
        return None, None

    def _stream_device(self, config: dict[str, Any] | None, device: Any) -> Stream:
        """
        Stream the data of a device. A config without a device, because it was removed or has no driver, streams
        nothing.

        Parameters
        ----------
        config: dict or None
            The sensor config of the device
        device: Any
            The sensor driver of the device or None

        Returns
        -------
        Stream of DataEvent
            The data of the device
        """
        if config is None or device is None:
            return stream.empty()
        return device.stream_data(config, self._presence(config, device))

    def _presence(self, config: dict[str, Any], device: Any) -> DevicePresence:
        """
        The presence of a device. It is created once per sensor config and driver, and kept between connections.

        Parameters
        ----------
        config: dict
            The sensor config of the device
        device: Any
            The sensor driver of the device. A generic device is announced with the name of its sensor driver, e.g.
            "generic_scpi2" or "hp3478a2", until a generic SCPI device has read its *IDN? reply, e.g.
            "HEWLETT-PACKARD,34401A,0,11-5-2". The reply read last is kept, so a device, that reconnects, is announced
            with it right away.

        Returns
        -------
        DevicePresence
            Announces the sensor as found by this host
        """
        key = (UUID(str(config["uuid"])), device.driver())
        presence = self.__presences.get(key)
        if presence is None:
            presence = self.__presences[key] = DevicePresence(host_uuid=self.uuid, driver=device.driver())
        return presence

    @staticmethod
    def _on_connect(transport: Any) -> None:
        """
        Called when the connection to the host is established.

        Parameters
        ----------
        transport: GenericTransport
            The connected transport
        """
        logging.getLogger(__name__).info("Connected to %s at %s (%s).", transport.name, transport.uri, transport.label)
        sensor_registry.set_host_connected(transport.uuid, True)

    @staticmethod
    def _on_disconnect(transport: Any, exit_code: BaseException | None) -> None:
        """
        Called when the connection to the host is closed for whatever reason, after the sensors have shut down and
        announced themselves as offline. If the connection was closed without an error, e.g. because the host is no
        longer served, all devices of the host are removed. After an error, e.g. a timeout or a connection reset, they
        stay offline.

        Parameters
        ----------
        transport: GenericTransport
            The transport
        exit_code: Exception or None
            The error, that closed the connection, or None if it was closed on purpose
        """
        logging.getLogger(__name__).log(
            logging.INFO if exit_code is None else logging.WARNING,
            "Disconnected from %s at %s (%s). Reason: %s.",
            transport.name,
            transport.uri,
            transport.label,
            describe_exit(exit_code),
        )
        sensor_registry.set_host_connected(transport.uuid, False)
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=transport.uuid, removed=exit_code is None))

    @staticmethod
    def _on_connection_error(transport: Any, exc: Exception) -> None:
        """
        Called when the connection to the host cannot be established.

        Parameters
        ----------
        transport: GenericTransport
            The transport
        exc: Exception
            The reason
        """
        logging.getLogger(__name__).warning(
            "Failed to connect to %s at %s (%s). Retrying in %.0f s. Reason: %s",
            transport.name,
            transport.uri,
            transport.label,
            transport.reconnect_interval,
            describe_exit(exc),
        )

    def _stream_with_reconnect(self, connection_error: type[Exception]) -> Stream:
        """
        Connect to the host and stream the data of its devices. The connection is restarted after a connection error or
        a timeout.

        Parameters
        ----------
        connection_error: Exception type
            The error, that the transport raises, if the connection fails or is lost

        Returns
        -------
        Stream of DataEvent
            The data of the devices
        """
        # A TimeoutError restarts the transport as well: most protocols, like SCPI, cannot tell, which request a reply
        # belongs to, so a late reply would be taken for the reply to the next request.
        return (
            stream.just(self)
            | pipe.action(
                lambda _: logging.getLogger(__name__).info(
                    "Connecting to %s at %s (%s).", self.name, self.uri, self.label
                )
            )
            | pipe.switchmap(self._stream_data)
            | retry.pipe((connection_error, TimeoutError), self.reconnect_interval)
        )

    def _stream_data(self, transport):
        config_stream = (
            stream.chain(
                stream.call(
                    call_safely,
                    f"{self.__database_topic}/get_config",
                    f"{self.__database_topic}/status_update",
                    transport.uuid,
                ),
                stream.iterate(event_bus.subscribe(f"nodes/by_uuid/{transport.uuid}/add")),
            )
            | pipe.map(lambda config: self._create_device(transport, config))
            | pipe.map(lambda item: self._stream_device(*item))
            | pipe.switch()
            | context.pipe(
                transport,
                on_enter=lambda: self._on_connect(transport),
                on_exit=lambda exit_code: self._on_disconnect(transport, exit_code),
                on_error=lambda exc: self._on_connection_error(transport, exc),
            )
        )
        return config_stream
