"""Tests for the load of the Kraken node, that is added to its status."""

# pylint: disable=protected-access

import os

import pytest

import node_load
from node_load import LoadMonitor, load_average, process_memory, system_memory


@pytest.mark.asyncio
async def test_the_load_of_the_node():
    """On Linux, all values are known."""
    load = await LoadMonitor()()

    assert len(load["average"]) == 3
    assert load["cpus"] == os.cpu_count()
    assert load["process_cpu"] >= 0
    assert load["process_memory"] > 0
    assert load["memory_total"] >= load["memory_available"] > 0


def test_the_cpu_usage_of_kraken(monkeypatch):
    """The CPU time used since the last update is given in percent of one CPU."""
    times = iter([(100.0, 10.0), (110.0, 10.5), (110.0, 10.5)])
    clock = {"monotonic": 0.0, "process_time": 0.0}

    def advance():
        clock["monotonic"], clock["process_time"] = next(times)

    monkeypatch.setattr(node_load.time, "monotonic", lambda: clock["monotonic"])
    monkeypatch.setattr(node_load.time, "process_time", lambda: clock["process_time"])
    advance()
    monitor = LoadMonitor()

    advance()
    assert monitor._process_cpu() == 5.0
    advance()
    assert monitor._process_cpu() is None  # no time has passed


def test_values_that_are_not_available(monkeypatch, tmp_path):
    """On platforms without /proc or a load average, the values are unknown."""

    def no_load_average():
        raise OSError("not available")

    monkeypatch.setattr(node_load.os, "getloadavg", no_load_average)
    monkeypatch.setattr(node_load, "PROC_STATM", tmp_path / "missing")
    monkeypatch.setattr(node_load, "PROC_MEMINFO", tmp_path / "missing")

    assert load_average() is None
    assert process_memory() is None
    assert system_memory() == (None, None)


def test_memory_info_without_available_memory(monkeypatch, tmp_path):
    """Old kernels do not report the available memory."""
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal:       1024 kB\nMemFree:         512 kB\n", encoding="ascii")
    monkeypatch.setattr(node_load, "PROC_MEMINFO", meminfo)

    assert system_memory() == (1024 * 1024, None)
