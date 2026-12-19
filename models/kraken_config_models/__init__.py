"""
The models of the configuration database of the Kraken sensor daemon as plain pydantic models.

The package only depends on pydantic. Install it without the daemon with
`pip install "kraken-config-models @ git+https://github.com/PatrickBaus/sensorDaemon@<tag>#subdirectory=models"`.
"""

from .metadata import (
    COLLECTIONS,
    GENERIC_SENSOR,
    LABNODE_SENSOR,
    SENSOR_HOST,
    TINKERFORGE_SENSOR,
    CollectionMetadata,
)
from .models import (
    BaseDocument,
    DeviceDocument,
    FunctionCall,
    GenericSensorConfigModel,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    LabnodeSensorModel,
    SensorHostModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
    TinkerforgeSensorModel,
)

__all__ = [
    "BaseDocument",
    "COLLECTIONS",
    "CollectionMetadata",
    "DeviceDocument",
    "FunctionCall",
    "GENERIC_SENSOR",
    "GenericSensorConfigModel",
    "GenericSensorModel",
    "HostBaseModel",
    "LABNODE_SENSOR",
    "LabnodeSensorConfigModel",
    "LabnodeSensorModel",
    "SENSOR_HOST",
    "SensorHostModel",
    "TINKERFORGE_SENSOR",
    "TimeStampedDocument",
    "TinkerforgeSensorConfigModel",
    "TinkerforgeSensorModel",
]
