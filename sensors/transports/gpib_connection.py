"""
Gives a GPIB device the interface of the connections of the lxi-client library, so that the SCPI driver does not depend
on how an instrument is connected.
"""

import asyncio
from typing import Protocol

from lxi_client import Connection


class GpibDevice(Protocol):
    """What the GPIB libraries have in common."""

    async def read(self) -> bytes:
        """Read a reply"""

    async def write(self, data: bytes) -> None:
        """Write a command"""


class GpibConnection(Connection):
    """
    Sends SCPI commands to a GPIB device.

    Parameters
    ----------
    device: GpibDevice
        The GPIB device. It must be connected, before a command is sent.
    """

    def __init__(self, device: GpibDevice) -> None:
        self.__device = device
        self.__lock = asyncio.Lock()

    async def write(self, message: str | bytes) -> None:
        async with self.__lock:
            await self._send(message)

    async def query_bytes(self, message: str | bytes) -> bytes:
        async with self.__lock:
            await self._send(message)
            return (await self.__device.read()).removesuffix(b"\n")

    async def _send(self, message: str | bytes) -> None:
        data = message.encode("latin-1") if isinstance(message, str) else message
        await self.__device.write(data + b"\n")
