"""
This file contains all custom errors thrown by Kraken.
"""


class UnknownDriverError(ValueError):
    """Raised when an unknown driver is requested from the factory"""


class ConfigurationError(Exception):
    """Raised when a requested function call is not provided by the driver or does not fit it."""


class SensorNotReady(Exception):
    """Raised when the sensor is not yet ready to provide data."""


class MigrationError(Exception):
    """Raised when the configuration database cannot be migrated to the schema of this version of Kraken."""


class SchemaChangedError(Exception):
    """
    Raised when the configuration database was migrated to another schema, while this version of Kraken was running.
    """
