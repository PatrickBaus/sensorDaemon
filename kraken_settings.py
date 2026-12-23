"""
The settings of the Kraken sensor daemon, read from environment variables, Docker secret files (``NAME_FILE``) and a
``.env`` file, see settings_sources.py.
"""

import logging
from typing import Annotated, Any, Self
from uuid import UUID

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

from database.parameters import DEFAULT_DATABASE, DatabaseParams, check_database_name, database_parameters
from managers import MQTTParams
from settings_sources import REFUSE_UNREAD_FILE, EnvSettings


def _secret(value: SecretStr | None) -> str | None:
    """Return the value of a secret, None if it is not set."""
    return None if value is None else value.get_secret_value()


class DatabaseSettings(EnvSettings):
    """
    The configuration database: CONFIG_DATABASE_HOST, the login either in it or in CONFIG_DATABASE_USER and
    CONFIG_DATABASE_PASSWORD, and the name of the database CONFIG_DATABASE_NAME, sensor_config by default.
    """

    model_config = SettingsConfigDict(env_prefix="CONFIG_DATABASE_", title="CONFIG_DATABASE_*")

    host: str
    user: str | None = None
    password: SecretStr | None = None
    name: str = DEFAULT_DATABASE

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        """Make sure, that MongoDB allows the name of the database."""
        return check_database_name(value)

    @model_validator(mode="after")
    def validate_login(self) -> Self:
        """Make sure, that the connection string is valid and that there is a login."""
        self.parameters()
        return self

    def parameters(self) -> DatabaseParams:
        """
        Return the parameters of the client of the database.

        Raises
        ------
        ValueError
            If the connection string is not valid, or if there is no login
        """
        return database_parameters(self.host, username=self.user, password=_secret(self.password))


class MqttSettings(EnvSettings):
    """
    The MQTT broker: MQTT_HOST, a comma-separated list of host[:port], and the optional login. A login, that is only
    half set, is refused, and so is a secret file of the login, that gives no value.
    """

    model_config = SettingsConfigDict(env_prefix="MQTT_", title="MQTT_*")

    host: str
    client_user: Annotated[str | None, REFUSE_UNREAD_FILE] = None
    client_password: Annotated[SecretStr | None, REFUSE_UNREAD_FILE] = None

    @field_validator("host")
    @classmethod
    def validate_hosts(cls, value: str) -> str:
        """Make sure, that the hosts can be parsed."""
        MQTTParams.model_validate({"hosts": value, "username": None, "password": None})
        return value

    @model_validator(mode="after")
    def validate_login(self) -> Self:
        """Make sure, that the user and the password are set together."""
        if (self.client_user is None) != (self.client_password is None):
            missing, given = ("USER", "PASSWORD") if self.client_user is None else ("PASSWORD", "USER")
            raise ValueError(
                f"MQTT_CLIENT_{missing} is not set, but MQTT_CLIENT_{given} is. Set MQTT_CLIENT_{missing} (or"
                f" MQTT_CLIENT_{missing}_FILE) to log in to the broker, or remove MQTT_CLIENT_{given} to connect"
                " without a login."
            )
        return self

    def parameters(self) -> MQTTParams:
        """Return the parameters of the connection to the broker."""
        return MQTTParams.model_validate(
            {"hosts": self.host, "username": self.client_user, "password": _secret(self.client_password)}
        )


class NodeSettings(EnvSettings):
    """
    The node: NODE_ID, without which the status of the node is not published, and the details published along with it.
    """

    model_config = SettingsConfigDict(env_prefix="NODE_", title="NODE_*")

    id: UUID | None = None
    hostname: str | None = None
    address: str | None = None
    label: str | None = None
    status_interval: float = Field(default=10.0, gt=0)


class LogSettings(EnvSettings):
    """
    The log level: LOG_LEVEL, a name like "INFO" or a number. Anything else is INFO.
    """

    log_level: int = logging.INFO

    @field_validator("log_level", mode="before")
    @classmethod
    def parse_log_level(cls, value: Any) -> int:
        """Parse a name or a number of a log level."""
        return parse_log_level(value)


def parse_log_level(log_level: int | str) -> int:
    """
    Parse the log level, which may be a number or the name of a level.

    Parameters
    ----------
    log_level: int or str
        The number or the name of the level

    Returns
    -------
    int
        The log level as defined by the standard library. logging.INFO, if it cannot be parsed.
    """
    try:
        level = int(log_level)
    except ValueError:
        level = logging.getLevelName(str(log_level).upper())
    if isinstance(level, int):
        return level
    return logging.INFO
