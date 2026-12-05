"""Tests for the registry of the sensors, that the node is connected to."""

import asyncio
from uuid import uuid4

import pytest
from aiostream import pipe, stream

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC, HostStateEvent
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
        assert await registry.status() == registry.counts()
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


class Transport:  # pylint: disable=too-few-public-methods
    """A transport with only an id"""

    def __init__(self, uuid):
        self.uuid = uuid


def test_the_entry_of_a_host():
    """The entry is created from the transport. Transports without a driver name use their class name."""
    host_uuid = uuid4()
    entry = HostEntry.from_transport(FakeTransport(host_uuid), enabled=False)
    assert entry.state() == HostStateEvent(
        host_uuid=host_uuid,
        driver="generic_ethernet2",
        label="Lab DMM",
        address="192.168.1.50:5025",
        enabled=False,
        connected=False,
        started=entry.started,
    )
    entry = HostEntry.from_transport(Transport(host_uuid))
    assert (entry.driver, entry.label, entry.address, entry.enabled) == ("Transport", None, None, True)


@pytest.mark.asyncio
async def test_the_state_of_a_host_is_announced():
    """
    A host is announced when it is tracked and when it connects or disconnects. It is released, when it is no longer
    tracked. Enabled hosts, that are not connected, are counted as unconnected.
    """
    registry = SensorRegistry()
    host, other_host = uuid4(), uuid4()
    presence = event_bus.subscribe(PRESENCE_EVENT_TOPIC)
    events = []

    async def collect():
        async for event in presence:
            events.append(event)

    collector = asyncio.create_task(collect())
    await asyncio.sleep(0)
    entry = HostEntry(uuid=host, driver="tinkerforge2", label="Brick daemon", started=0.0)
    disabled = HostEntry(uuid=other_host, driver="generic_ethernet2", enabled=False)
    with registry.track_host(entry), registry.track_host(disabled):
        first_state = entry.state()
        assert registry.hosts == [entry, disabled]
        assert registry.counts()["unconnected"] == 1  # The disabled host does not count
        registry.set_host_connected(host, True)
        registry.set_host_connected(host, True)  # No change, not announced again
        connected_state = entry.state()
        assert registry.counts()["unconnected"] == 0
        registry.set_host_connected(uuid4(), True)  # Not served by this node: ignored
        # Another entry of the same host replaces the entry. The old entry does not release it.
        replacement = HostEntry(uuid=host, driver="tinkerforge2")
        with registry.track_host(replacement):
            pass
        with registry.track_host(entry):
            pass  # The entry is tracked again and released
    await asyncio.sleep(0)
    collector.cancel()
    await asyncio.gather(collector, return_exceptions=True)

    assert not registry.hosts
    assert first_state.started > 0  # The time, when the host was served
    # Connecting does not change the time, when the host was served
    assert connected_state.connected and connected_state.started == first_state.started
    assert events[0] == first_state
    assert events[2] == connected_state
    assert [type(event).__name__ for event in events] == [
        "HostStateEvent",  # served
        "HostStateEvent",  # the disabled host is served
        "HostStateEvent",  # connected
        "HostStateEvent",  # the replacement
        "HostReleasedEvent",
        "HostStateEvent",
        "HostReleasedEvent",
        "HostReleasedEvent",  # the disabled host
    ]


@pytest.mark.asyncio
async def test_a_host_is_registered_while_it_is_served():
    """The host is registered while its stream runs and removed when it ends."""
    entry = HostEntry(uuid=uuid4(), driver="generic_ethernet2")

    async def check_registered(item):
        assert entry in sensor_registry.hosts
        return item

    assert await (stream.range(2) | tracked_host.pipe(entry) | pipe.map(check_registered) | pipe.list()) == [0, 1]
    assert entry not in sensor_registry.hosts
