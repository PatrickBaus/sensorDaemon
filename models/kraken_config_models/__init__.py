"""
The models of the configuration database of the Kraken sensor daemon as plain pydantic models.

The package only depends on pydantic. Install it without the daemon with
`pip install "kraken-config-models @ git+https://github.com/PatrickBaus/sensorDaemon@<tag>#subdirectory=models"`.
"""

from .metadata import (
    COLLECTIONS,
    GENERIC_SENSOR,
    LABNODE_SENSOR,
    SENSOR,
    SENSOR_HOST,
    TINKERFORGE_SENSOR,
    CollectionMetadata,
    UniqueIndex,
)
from .models import (
    BaseDocument,
    DeviceDocument,
    FunctionCall,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    LabnodeSensorModel,
    SensorHostModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
    TinkerforgeSensorModel,
)
from .sensors import (
    SENSOR_ADAPTER,
    Channel,
    GenericSensor,
    LabnodeChannel,
    LabnodeSensor,
    Sensor,
    SensorBase,
    TinkerforgeChannel,
    TinkerforgeSensor,
    sensor_union,
)

__all__ = [
    "BaseDocument",
    "COLLECTIONS",
    "Channel",
    "CollectionMetadata",
    "DeviceDocument",
    "FunctionCall",
    "GENERIC_SENSOR",
    "GenericSensor",
    "GenericSensorModel",
    "HostBaseModel",
    "LABNODE_SENSOR",
    "LabnodeChannel",
    "LabnodeSensor",
    "LabnodeSensorConfigModel",
    "LabnodeSensorModel",
    "SENSOR",
    "SENSOR_ADAPTER",
    "SENSOR_HOST",
    "Sensor",
    "SensorBase",
    "SensorHostModel",
    "TINKERFORGE_SENSOR",
    "TimeStampedDocument",
    "TinkerforgeChannel",
    "TinkerforgeSensor",
    "TinkerforgeSensorConfigModel",
    "TinkerforgeSensorModel",
    "UniqueIndex",
    "sensor_union",
]
