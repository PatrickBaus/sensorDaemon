"""
Statistics of the datagrams (data events) this Kraken node sends to the MQTT broker. They are published periodically to
``nodes/<node_id>/statistics/datagrams`` as::

    {"rate": 12.5, "received": 104523, "published": 104520, "dropped": 0, "queued": 3}

``rate`` is the number of datagrams published per second since the last status update. ``received`` counts the
datagrams received from the sensors, ``published`` those sent to the broker and ``dropped`` those that could not be
sent, e.g. because they could not be serialized, all since the start of the node. ``queued`` is the number of datagrams
waiting to be sent. It grows while the broker is unreachable.
"""

from __future__ import annotations

import time
from typing import Any


class DatagramStatistics:
    """Counts the datagrams of this node."""

    def __init__(self) -> None:
        self.received = 0
        self.published = 0
        self.dropped = 0
        self.__last_time = time.monotonic()
        self.__last_published = 0

    @property
    def queued(self) -> int:
        """
        Returns
        -------
        int
            The number of datagrams received, that are neither published nor dropped yet
        """
        return self.received - self.published - self.dropped

    def _rate(self) -> float | None:
        """
        Returns
        -------
        float or None
            The number of datagrams published per second since the last call. None, if no time has passed.
        """
        now, published = time.monotonic(), self.published
        elapsed = now - self.__last_time
        count = published - self.__last_published
        self.__last_time, self.__last_published = now, published
        if elapsed <= 0:
            return None
        return round(count / elapsed, 2)

    async def status(self) -> dict[str, Any]:
        """
        A detail provider, that reports the statistics.

        Returns
        -------
        dict
            The statistics, see the module documentation
        """
        return {
            "rate": self._rate(),
            "received": self.received,
            "published": self.published,
            "dropped": self.dropped,
            "queued": self.queued,
        }
