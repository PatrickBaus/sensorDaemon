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
from helper_functions import call_safely, context, describe_exit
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

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments  # The parameters are coming from a (relational) database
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
            The globally unique id of the transport as used by the database
        database_topic: str
            The database topic as used by the database driver to serve database queries
        transport_name: str
            The name or type of transport
        reconnect_interval: float or None
            The time in seconds between reconnection attempts. Use None if you want to use the default of 1 second.
        label: str
            A user defined label to distinguish the transport
        *args: Any
            Will be ignored
        **kwargs: Any
            Will be ignored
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
            # This is the catch-all in case there is a problem with the driver. We catch it here, because we do not want
            # the whole driver instance to blow up, because it may just be a wrong setting, so we keep listening to
            # database updates.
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
            "generic_scpi2" or "hp3478a2", until a generic SCPI device has read its model, e.g. "34401A". The model
            read last is kept, so a device, that reconnects, is announced with its model right away.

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
        logging.getLogger(__name__).info(
            "Disconnected from %s at %s (%s). Reason: %s.",
            transport.name,
            transport.uri,
            transport.label,
            describe_exit(exit_code),
        )
        sensor_registry.set_host_connected(transport.uuid, False)
        event_bus.publish(PRESENCE_EVENT_TOPIC, DeviceLostEvent(host_uuid=transport.uuid, removed=exit_code is None))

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
                on_error=lambda exc: logging.getLogger(__name__).warning(
                    "Failed to connect to %s at %s (%s). Retrying in %.0f s. Reason: %s",
                    transport.name,
                    transport.uri,
                    transport.label,
                    self.reconnect_interval,
                    describe_exit(exc),
                ),
            )
        )
        return config_stream
