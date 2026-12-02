"""Tests for the statistics of the datagrams sent by the node."""

# pylint: disable=protected-access

import pytest

import datagram_statistics
from datagram_statistics import DatagramStatistics


def test_the_datagram_rate(monkeypatch):
    """The rate is the number of datagrams published per second since the last status update."""
    clock = {"now": 100.0}
    monkeypatch.setattr(datagram_statistics.time, "monotonic", lambda: clock["now"])
    statistics = DatagramStatistics()

    statistics.published = 25
    clock["now"] = 110.0
    assert statistics._rate() == 2.5
    assert statistics._rate() is None  # no time has passed


@pytest.mark.asyncio
async def test_the_statistics_of_the_datagrams():
    """The datagrams, that are neither published nor dropped, are queued."""
    statistics = DatagramStatistics()
    statistics.received, statistics.published, statistics.dropped = 30, 25, 1

    datagrams = await statistics.status()

    assert datagrams["rate"] >= 0
    assert {name: datagrams[name] for name in ("received", "published", "dropped", "queued")} == {
        "received": 30,
        "published": 25,
        "dropped": 1,
        "queued": 4,
    }
