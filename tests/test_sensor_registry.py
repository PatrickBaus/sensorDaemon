"""Tests for the registry of the sensors, that the node is connected to."""

from uuid import uuid4

import pytest
from aiostream import pipe, stream

from sensor_registry import SensorEntry, SensorRegistry, sensor_registry, tracked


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
        assert await registry.status() == {"connected": 1, "disabled": 1, "unconfigured": 1}
        registry.remove(unconfigured)
        registry.remove(unconfigured)  # removing twice is fine
        assert registry.sensors == [connected, disabled]

    assert registry.counts() == {"connected": 0, "disabled": 1, "unconfigured": 0}


@pytest.mark.asyncio
async def test_a_sensor_is_registered_while_its_data_is_streamed():
    """The sensor is registered while its stream runs and removed when it ends."""
    entry = SensorEntry(driver="generic_scpi2", host=uuid4())

    async def check_registered(item):
        assert entry in sensor_registry.sensors
        return item

    assert await (stream.range(3) | tracked.pipe(entry) | pipe.map(check_registered) | pipe.list()) == [0, 1, 2]
    assert entry not in sensor_registry.sensors
