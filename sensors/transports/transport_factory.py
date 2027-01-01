"""
The factory, that creates the transport of a sensor host from its config.
"""

from typing import Any

from errors import UnknownDriverError

from .ethernet import EthernetTransport, HislipTransport, Vxi11Transport
from .labnode import LabnodeTransport
from .linux_gpib import LinuxGpibTransport
from .prologix_ethernet import PrologixEthernetTransport
from .tinkerforge import TinkerforgeTransport


class TransportFactory:
    """
    Creates the transport of a host config by the name of its driver.
    """

    def __init__(self):
        self.__available_drivers: dict[str, type[Any]] = {}

    def register(self, transport: Any) -> None:
        """
        Register a driver with the factory. Should only be called in this file.

        Parameters
        ----------
        transport: Any
            The transport driver to register.
        """
        self.__available_drivers[transport.driver()] = transport

    def get(self, driver: str, **kwargs: Any):
        """
        Create the transport of a host config.

        Parameters
        ----------
        driver: str
            The name of the driver of the transport
        **kwargs: Any
            The other fields of the host config. They are passed to the constructor of the transport.

        Returns
        -------
        Any
            The transport

        Raises
        ------
        UnknownDriverError
            If the driver is not registered
        """
        host = self.__available_drivers.get(driver)
        if host is None:
            raise UnknownDriverError(f"No driver available for transport '{driver}'")
        return host(**kwargs)


transport_factory = TransportFactory()
transport_factory.register(TinkerforgeTransport)
transport_factory.register(PrologixEthernetTransport)
transport_factory.register(LabnodeTransport)
transport_factory.register(EthernetTransport)
transport_factory.register(HislipTransport)
transport_factory.register(Vxi11Transport)
transport_factory.register(LinuxGpibTransport)
