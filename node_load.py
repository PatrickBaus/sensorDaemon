"""
The load of the machine this Kraken node is running on and the resources used by Kraken itself. It is published
periodically to ``nodes/<node_id>/statistics/load`` as::

    {
        "average": [0.52, 0.31, 0.2],
        "cpus": 4,
        "process_cpu": 3.5,
        "process_memory": 52428800,
        "memory_total": 3977527296,
        "memory_available": 3111387136
    }

``average`` is the system load average over the last 1, 5 and 15 minutes. ``process_cpu`` is the CPU time used by
Kraken since the last status update in percent of one CPU. ``process_memory`` is the resident memory of Kraken and
``memory_total`` and ``memory_available`` the memory of the machine, all in bytes. Values that cannot be determined
on the platform are ``null``. Inside a container, the load average and the memory are those of the host.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

PROC_STATM = Path("/proc/self/statm")
PROC_MEMINFO = Path("/proc/meminfo")


def load_average() -> list[float] | None:
    """
    Returns
    -------
    list of float or None
        The system load average over the last 1, 5 and 15 minutes. None, if not available on this platform.
    """
    try:
        return [round(load, 2) for load in os.getloadavg()]
    except (AttributeError, OSError):
        return None


def process_memory() -> int | None:
    """
    Returns
    -------
    int or None
        The resident memory of this process in bytes. None, if not available on this platform.
    """
    try:
        resident_pages = int(PROC_STATM.read_text(encoding="ascii").split()[1])
        return resident_pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        return None


def system_memory() -> tuple[int | None, int | None]:
    """
    Returns
    -------
    tuple of int or None
        The total and the available memory of the machine in bytes. None, if not available on this platform.
    """
    values: dict[str, int] = {}
    try:
        for line in PROC_MEMINFO.read_text(encoding="ascii").splitlines():
            name, _, value = line.partition(":")
            if name in ("MemTotal", "MemAvailable"):
                values[name] = int(value.split()[0]) * 1024  # The values are given in kiB
    except (OSError, ValueError, IndexError):
        return None, None
    return values.get("MemTotal"), values.get("MemAvailable")


class LoadMonitor:  # pylint: disable=too-few-public-methods
    """A detail provider, that reports the load of the machine and the resources used by Kraken."""

    def __init__(self) -> None:
        self.__last_time = time.monotonic()
        self.__last_cpu_time = time.process_time()

    def _process_cpu(self) -> float | None:
        """
        Returns
        -------
        float or None
            The CPU time used by this process since the last call in percent of one CPU. None, if no time has passed.
        """
        now, cpu_time = time.monotonic(), time.process_time()
        elapsed = now - self.__last_time
        used = cpu_time - self.__last_cpu_time
        self.__last_time, self.__last_cpu_time = now, cpu_time
        if elapsed <= 0:
            return None
        return round(100 * used / elapsed, 1)

    async def __call__(self) -> dict[str, Any]:
        """
        Returns
        -------
        dict
            The load, see the module documentation
        """
        memory_total, memory_available = system_memory()
        return {
            "average": load_average(),
            "cpus": os.cpu_count(),
            "process_cpu": self._process_cpu(),
            "process_memory": process_memory(),
            "memory_total": memory_total,
            "memory_available": memory_available,
        }
