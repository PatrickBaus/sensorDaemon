"""
This file contains the sensor factory that produces the drivers of the devices connected to generic transports, e.g.
SCPI devices via Ethernet or GPIB.
"""

from typing import Any

from errors import UnknownDriverError
from sensors.drivers.generic_scpi_driver import GenericScpiDriver
from sensors.drivers.hp3478a_driver import Hp3478ADriver


class SensorFactory:
    """
    Creates the driver of a generic sensor by the name of the driver in its config.
    """

    def __init__(self):
        self.__available_drivers = {}

    def register(self, cls: Any) -> None:
        """
        Register a driver with the factory. Should only be called in this file.

        Parameters
        ----------
        cls: Any
            The driver class to register.
        """
        self.__available_drivers[cls.driver()] = cls

    def has(self, driver: str):
        """
        Parameters
        ----------
        driver: str
            The name of the driver

        Returns
        -------
        bool
            True if the driver is registered
        """
        return driver in self.__available_drivers

    def get(self, driver: str, connection: Any, **kwargs: Any) -> Any:
        """
        Create the driver of a sensor config.

        Parameters
        ----------
        driver: str
            The name of the driver
        connection: Any
            The transport of the host of the sensor
        **kwargs: Any
            The other fields of the sensor config. They are passed to the constructor of the driver.

        Returns
        -------
        Any
            The driver of the sensor

        Raises
        ------
        UnknownDriverError
            If the driver is not registered
        """
        try:
            device = self.__available_drivers[driver]
        except KeyError:
            raise UnknownDriverError(f"No driver available for {driver}") from None
        return device(connection=connection, **kwargs)


sensor_factory = SensorFactory()
sensor_factory.register(cls=GenericScpiDriver)
sensor_factory.register(cls=Hp3478ADriver)
