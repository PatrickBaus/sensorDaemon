"""
This is an asyncIO driver for a generic SCPI compatible device.
"""

from __future__ import annotations

import asyncio
import logging
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Iterable, Never, cast

from aiostream import Stream, async_, pipe, stream
from lxi_client import DeviceError

from data_types import DataEvent
from device_presence import DevicePresence
from helper_functions import finally_action, timeout_with_reason
from sensors.drivers.generic_driver import GenericDriverMixin

if TYPE_CHECKING:
    from sensors.transports.ethernet import LxiTransport
    from sensors.transports.linux_gpib import LinuxGpibTransport
    from sensors.transports.prologix_ethernet import PrologixEthernetTransport


class ScpiIoError(ValueError):
    """Raised if the device sends invalid data or refuses a command"""


class GenericScpiMixin:
    """A mixin to add basic SCPI commands and capabilities to a driver."""

    @property
    def device_name(self) -> str:
        """
        Returns
        -------
        str
            The device name as defined by the manufacturer, obtained through the *IDN? command.
        """
        return "Generic SCPI device" if self.__device_name is None else self.__device_name

    @device_name.setter
    def device_name(self, name: str):
        self.__device_name: str | None = name

    def __init__(
        self, connection: LxiTransport | LinuxGpibTransport | PrologixEthernetTransport, *args: Any, **kwargs: Any
    ) -> None:
        self._conn = connection
        self.__device_name = None

        self.__logger = logging.getLogger(__name__)
        # A mixin comes before the base class in the method resolution order, so the base class gets the other arguments
        super().__init__(*args, **kwargs)

    def __str__(self) -> str:
        return f"{self.device_name} at {str(self._conn)}"

    async def wait_for_opc(self, timeout: float | None = None) -> None:
        """
        Wait for the device to signal completion of all currently queued commands.

        Parameters
        ----------
        timeout: float or None
            The timeout in seconds. Use None for an infinite timeout.
        """
        async with asyncio.timeout(timeout):
            await self.query("*OPC?")

    async def get_id(self) -> tuple[str, str, str, str]:
        """
        Query the identification of the device with *IDN?.

        Returns
        -------
        tuple of str
            The manufacturer, the model, the serial number and the revision

        Raises
        ------
        ValueError
            If the reply does not have these four fields
        """
        idn = await self.query("*IDN?")
        try:
            company_name, model, serial, firmware = idn
        except ValueError:
            raise ValueError(f"{idn!r} is not a valid SCPI *IDN reply") from None
        return company_name, model, serial, firmware

    async def write(self, cmd: str) -> None:
        """
        Write a command to the device.

        Parameters
        ----------
        cmd: str
            The command to be written, without a terminator
        """
        try:
            await self._conn.scpi.write(cmd)
        except DeviceError as exc:
            raise ScpiIoError(f"{self} refused the command {cmd!r}: {exc}") from None

    async def query(self, cmd: str) -> list[str]:
        """
        Send a command and read back the response.

        Parameters
        ----------
        cmd: str
            The command to be sent, without a terminator

        Returns
        -------
        list of str
            The result of the query. The result returned by the device is split at commas.
        """
        try:
            data = await self._conn.scpi.query_bytes(cmd)
        except DeviceError as exc:
            raise ScpiIoError(f"{self} refused the query {cmd!r}: {exc}") from None
        return self._split_reply(data)

    async def read(self) -> list[str]:
        """
        Read a reply without sending a command. This is used for devices, that send data on their own, or for the reply
        to an earlier command.

        Returns
        -------
        list of str
            The data from the device. The data is split at commas.
        """
        try:
            data = await self._conn.scpi.read_bytes()
        except DeviceError as exc:
            raise ScpiIoError(f"{self} refused to send data: {exc}") from None
        return self._split_reply(data)

    def _split_reply(self, data: bytes) -> list[str]:
        try:
            return data.decode("utf-8").split(",")
        except UnicodeDecodeError:
            self.__logger.error("Invalid data read '%r'. This driver requires ASCII or UTF-8 data", data)
            raise ScpiIoError(f"Received invalid data from device {self}") from None

    @staticmethod
    def _map_scpi_number_to_decimal(value: str) -> Decimal:
        try:
            result = Decimal(value)
        except InvalidOperation:
            raise ValueError(
                f"Device returned invalid data: {value!r} is not a number",
            ) from None
        # SCPI has no NaN or infinity. It sends 9.91e37 for NaN and +-9.9e37 for +-infinity.
        if result == Decimal("9.91e37"):
            return Decimal("NaN")
        if result == Decimal("9.9e37"):
            return Decimal("Infinity")
        if result == Decimal("-9.9e37"):
            return Decimal("-Infinity")
        return result

    async def query_number(self, cmd: str) -> Iterable[Decimal]:
        """
        Send a command and read back one or more numbers.

        Parameters
        ----------
        cmd: str
            The command to be sent, without a terminator

        Returns
        -------
        iterable of Decimal
            The number(s) read from the device. This might also be NaN, Infinity, or -Infinity.
        """
        return map(self._map_scpi_number_to_decimal, await self.query(cmd))

    async def read_number(self) -> Iterable[Decimal]:
        """
        Read one or more numbers without sending a command, see `read()`.

        Returns
        -------
        iterable of Decimal
            The number(s) read from the device. This might also be NaN, Infinity, or -Infinity.
        """
        return map(self._map_scpi_number_to_decimal, await self.read())


class GenericScpiDriver(GenericDriverMixin, GenericScpiMixin):
    """This is a basic generic SCPI driver that implements the streaming interface and SCPI functionality."""

    @classmethod
    def driver(cls) -> str:
        """
        Returns
        -------
        str
            The driver name that identifies it to the sensor factory
        """
        return "generic_scpi2"

    def __init__(
        self,
        uuid,
        connection: LxiTransport | LinuxGpibTransport | PrologixEthernetTransport,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        super().__init__(uuid, connection)
        self.__identification: str | None = None

    @property
    def identification(self) -> str | None:
        """
        Returns
        -------
        str or None
            The full reply of the device to *IDN?, its manufacturer, model, serial number and revision separated by
            commas, each without surrounding whitespace, e.g. "HEWLETT-PACKARD,34401A,0,11-5-2". None, if it was not
            read (yet) or all fields are empty.
        """
        return self.__identification

    async def enumerate(self) -> None:
        """Query the identification of the device with *IDN?. An invalid reply is queried once more."""
        maximum_tries = 2
        manufacturer = None
        while maximum_tries:
            try:
                device_id = await self.get_id()
                (
                    manufacturer,
                    model_number,
                    serial_number,
                    revision,  # pylint: disable=unused-variable  # For documentation purposes
                ) = device_id
                self.device_name = f"{manufacturer} {model_number} ({serial_number})"
                fields = [field.strip() for field in device_id]
                self.__identification = ",".join(fields) if any(fields) else None
            except ValueError as e:
                logging.getLogger(__name__).warning("Error while enumerating device %s: '%s'. Retrying.", self, e)
                continue
            else:
                break
            finally:
                maximum_tries -= 1

        if manufacturer is None:
            logging.getLogger(__name__).warning("Could not query '*IDN?' of device: %s", self)

    def stream_data(self, initial_config: dict[str, Any], presence: DevicePresence | None = None) -> Stream[DataEvent]:
        """
        Announce the device, enumerate it, then read data from it. The device is announced with the driver of its
        presence first, i.e. the name of this driver or the model read last. Once its model was read via *IDN?, the
        model is announced as its driver.

        The device must answer *IDN? within the timeout of `on_read`. Otherwise, a TimeoutError is raised, which
        restarts the transport, because a late reply would be read as the reply to the next query.

        Parameters
        ----------
        initial_config: dict
            A dict containing the configuration for the device
        presence: DevicePresence or None
            Announces the device as found by its host

        Returns
        -------
        Stream of DataEvent
            The data from the device
        """
        # A device, that does not answer *IDN?, must not block its sensor forever. It gets as long as for a read.
        timeout = initial_config["on_read"]["timeout"]
        return stream.chain(
            # The type hints of filter() cannot express that dropping all items results in an empty stream
            cast(
                Stream[Never],
                stream.just(initial_config)
                | pipe.action(lambda config: self._announce(presence, config))
                | pipe.action(async_(lambda _: self.enumerate()))
                | pipe.action(lambda _: self._announce_identification(presence))
                | pipe.filter(lambda x: False)
                | timeout_with_reason.pipe(
                    timeout, lambda: f"{self}: *IDN? got no reply within the timeout of {timeout} s"
                ),
            ),
            super().stream_data(initial_config, presence),
        ) | finally_action.pipe(lambda: self._lost(presence))

    def _announce_identification(self, presence: DevicePresence | None) -> None:
        """
        Announce the full *IDN? reply of the device as its driver, if it is known. Otherwise, the driver of the presence
        is kept.

        Parameters
        ----------
        presence: DevicePresence or None
            The presence of the device. None, if it is not announced.
        """
        if presence is not None and self.__identification is not None:
            presence.driver = self.__identification
