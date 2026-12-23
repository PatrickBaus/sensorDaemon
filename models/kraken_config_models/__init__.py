"""
The models of the configuration database of the Kraken sensor daemon as plain pydantic models.

The package only depends on pydantic. Install it without the daemon with
`pip install "kraken-config-models @ git+https://github.com/PatrickBaus/sensorDaemon@<tag>#subdirectory=models"`.
"""

from .metadata import (
    COLLECTIONS,
    SENSOR,
    SENSOR_HOST,
    CollectionMetadata,
    UniqueIndex,
)
from .models import (
    HOST_ADDRESS_FIELDS,
    BaseDocument,
    DeviceDocument,
    FunctionCall,
    HostBaseModel,
    SensorHostModel,
    TimeStampedDocument,
)
from .sensors import (
    SENSOR_ADAPTER,
    Channel,
    GenericSensor,
    LabnodeChannel,
    LabnodeSensor,
    Sensor,
    SensorBase,
    SensorOf,
    TinkerforgeChannel,
    TinkerforgeSensor,
)

__all__ = [
    "BaseDocument",
    "COLLECTIONS",
    "Channel",
    "CollectionMetadata",
    "DeviceDocument",
    "FunctionCall",
    "GenericSensor",
    "HOST_ADDRESS_FIELDS",
    "HostBaseModel",
    "LabnodeChannel",
    "LabnodeSensor",
    "SENSOR",
    "SENSOR_ADAPTER",
    "SENSOR_HOST",
    "Sensor",
    "SensorBase",
    "SensorOf",
    "SensorHostModel",
    "TimeStampedDocument",
    "TinkerforgeChannel",
    "TinkerforgeSensor",
    "UniqueIndex",
]
