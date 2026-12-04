"""Tests for the registry of the sensors, that the node is connected to."""

from uuid import uuid4

import pytest
from aiostream import pipe, stream

from sensor_registry import HostEntry, SensorEntry, SensorRegistry, sensor_registry, tracked, tracked_host


def test_a_sensor_is_configured_by_its_config():
    """The entry follows the configuration of the sensor. A removed config keeps the last known uuid and label."""
    host, sensor_uuid = uuid4(), uuid4()
    entry = SensorEntry(driver="tinkerforge", host=host, uid=12345)
    assert (entry.configured, entry.enabled, entry.uuid) == (False, False, None)

    entry.configure({"uuid": sensor_uuid, "label": "Room", "enabled": True})
    assert (entry.configured, entry.enabled, entry.uuid, entry.label) == (True, True, sensor_uuid, "Room")

    entry.configure({"uuid": sensor_uuid, "label": "Room", "enabled": False})
    assert (entry.configured, entry.enabled) == (True, False)

    entry.configure(None)
    assert (entry.configured, entry.enabled, entry.uuid, entry.label) == (False, False, sensor_uuid, "Room")


@pytest.mark.asyncio
async def test_the_number_of_sensors():
    """Connected, disabled and unconfigured sensors are counted separately."""
    registry = SensorRegistry()
    connected = SensorEntry(driver="generic_scpi2", host=uuid4(), configured=True, enabled=True)
    disabled = SensorEntry(driver="labnode", host=uuid4(), configured=True, enabled=False)
    unconfigured = SensorEntry(driver="tinkerforge", host=uuid4(), uid=1)

    with registry.track(connected):
        registry.add(disabled)
        registry.add(unconfigured)
        assert registry.counts() == {
            "connected": 1,
            "disabled": 1,
            "unconfigured": 1,
            "unconnected": 0,
        }
        registry.remove(unconfigured)
        registry.remove(unconfigured)  # removing twice is fine
        assert registry.sensors == [connected, disabled]

    assert registry.counts() == {"connected": 0, "disabled": 1, "unconfigured": 0, "unconnected": 0}


@pytest.mark.asyncio
async def test_a_sensor_is_registered_while_its_data_is_streamed():
    """The sensor is registered while its stream runs and removed when it ends."""
    entry = SensorEntry(driver="generic_scpi2", host=uuid4())

    async def check_registered(item):
        assert entry in sensor_registry.sensors
        return item

    assert await (stream.range(3) | tracked.pipe(entry) | pipe.map(check_registered) | pipe.list()) == [0, 1, 2]
    assert entry not in sensor_registry.sensors


class FakeTransport:  # pylint: disable=too-few-public-methods
    """A transport of a sensor host"""

    def __init__(self, uuid):
        self.uuid = uuid
        self.label = "Lab DMM"
        self.uri = "192.168.1.50:5025"

    @classmethod
    def driver(cls):
        """The driver of the host"""
        return "generic_ethernet2"


def test_the_entry_of_a_host():
    """The entry is created from the transport. Transports without a driver name use their class name."""
    host_uuid = uuid4()
    assert HostEntry.from_transport(FakeTransport(host_uuid)).as_dict() == {
        "host": str(host_uuid),
        "label": "Lab DMM",
        "driver": "generic_ethernet2",
        "uri": "192.168.1.50:5025",
    }
    assert HostEntry.from_transport(object()).as_dict() == {
        "host": None,
        "label": None,
        "driver": "object",
        "uri": None,
    }


@pytest.mark.asyncio
async def test_the_lists_of_connected_sensors_and_unconnected_hosts():
    """Hosts without any sensor are unconnected. The lists are sorted, so that the status does not jump around."""
    registry = SensorRegistry()
    reachable, unreachable, empty = uuid4(), uuid4(), uuid4()
    sensor_uuid = uuid4()
    bricklet = SensorEntry(driver="tinkerforge", host=reachable, uid=2, since=1.0)
    dmm = SensorEntry(
        driver="generic_scpi2", host=reachable, uuid=sensor_uuid, label="DMM", configured=True, enabled=True, since=2.0
    )
    hosts = [
        HostEntry(uuid=reachable, driver="tinkerforge2", label="Brick daemon"),
        HostEntry(uuid=unreachable, driver="generic_ethernet2", label="Scope", uri="192.168.1.51:5025"),
        HostEntry(uuid=empty, driver="tinkerforge2", label="Another brick daemon"),
    ]
    registry.add(bricklet)
    registry.add(dmm)
    with registry.track_host(hosts[0]), registry.track_host(hosts[1]), registry.track_host(hosts[2]):
        status = await registry.status()
        assert registry.hosts == hosts

    assert not registry.hosts
    assert status == {
        "connected": 1,
        "disabled": 0,
        "unconfigured": 1,
        "unconnected": 2,
        "connected_sensors": [
            {
                "uuid": str(sensor_uuid),
                "label": "DMM",
                "driver": "generic_scpi2",
                "host": str(reachable),
                "uid": None,
                "configured": True,
                "enabled": True,
                "since": 2.0,
            },
            {
                "uuid": None,
                "label": None,
                "driver": "tinkerforge",
                "host": str(reachable),
                "uid": 2,
                "configured": False,
                "enabled": False,
                "since": 1.0,
            },
        ],
        "unconnected_hosts": [
            {"host": str(unreachable), "label": "Scope", "driver": "generic_ethernet2", "uri": "192.168.1.51:5025"},
            {"host": str(empty), "label": "Another brick daemon", "driver": "tinkerforge2", "uri": None},
        ],
    }
    assert SensorEntry(driver="labnode", host=None).as_dict()["host"] is None


@pytest.mark.asyncio
async def test_a_host_is_registered_while_it_is_served():
    """The host is registered while its stream runs and removed when it ends."""
    entry = HostEntry(uuid=uuid4(), driver="generic_ethernet2")

    async def check_registered(item):
        assert entry in sensor_registry.hosts
        return item

    assert await (stream.range(2) | tracked_host.pipe(entry) | pipe.map(check_registered) | pipe.list()) == [0, 1]
    assert entry not in sensor_registry.hosts
