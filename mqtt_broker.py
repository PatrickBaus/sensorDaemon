"""
The MQTT brokers: their settings, and the helpers shared by the managers, that keep a connection to them.
"""

import asyncio
import ipaddress
import re
import ssl
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import aiomqtt
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import BaseModel, field_validator

from mqtt_client import MqttClient

# Either "[IPv6 address]:port" or "hostname:port". The port is optional.
HOST_PORT_REGEX = re.compile(r"^(?:\[(?P<ipv6>[^\]]+)\]|(?P<hostname>[^:\[\]]+))(?::(?P<port>[0-9]{1,5}))?$")
# A label of a hostname (RFC 1123, https://www.rfc-editor.org/rfc/rfc1123): letters, digits and hyphens, not at the
# start or the end, at most 63 characters. Internationalized names in their ASCII form (xn--...) are such labels, too.
HOSTNAME_LABEL_REGEX = re.compile(r"^[0-9A-Za-z](?:[0-9A-Za-z-]{0,61}[0-9A-Za-z])?$")
DEFAULT_MQTT_PORT = 1883
DEFAULT_MQTTS_PORT = 8883
# The schemes of the brokers and whether the connection is encrypted
MQTT_SCHEMES = {"mqtt": False, "mqtts": True}


class Broker(NamedTuple):
    """An MQTT broker. As a string, it is "host:port" or, if the connection is encrypted, "mqtts://host:port"."""

    hostname: str
    port: int
    tls: bool = False

    def __str__(self) -> str:
        hostname = f"[{self.hostname}]" if ":" in self.hostname else self.hostname
        return f"{'mqtts://' if self.tls else ''}{hostname}:{self.port}"

    def tls_context(self, insecure: bool = False) -> ssl.SSLContext | None:
        """
        Return the TLS settings of the connection, None if it is not encrypted. The certificate of the broker must be
        valid for the hostname and signed by an authority, that the system trusts. The environment variable
        SSL_CERT_FILE replaces the file with the trusted authorities.

        Parameters
        ----------
        insecure: bool, default=False
            For testing only: accept any certificate, so anyone can pose as the broker.
        """
        if not self.tls:
            return None
        context = ssl.create_default_context()
        if insecure:
            context.check_hostname = False  # It must be off, before the check of the certificate can be turned off
            context.verify_mode = ssl.CERT_NONE
        return context


def parse_host(host: str) -> Broker:
    """
    Parse a hostname, IPv4 or IPv6 address with an optional port. IPv6 addresses must be enclosed in brackets.

    Parameters
    ----------
    host: str
        The host to parse, e.g. "example.com:1883", "mqtt-broker", "192.168.1.2:1883" or "[::1]:1883". With the
        scheme mqtts://, e.g. "mqtts://example.com", the connection is encrypted, with mqtt:// or no scheme it is not.

    Returns
    -------
    Broker
        The hostname or address, the port and whether to use TLS. If no port or port 0 is given, the port is 1883, with
        TLS 8883.

    Raises
    ------
    ValueError
        If the host is not a valid hostname, address or port.
    """
    scheme, separator, location = host.rpartition("://")
    if separator and scheme.lower() not in MQTT_SCHEMES:
        raise ValueError(f"'{scheme}://' is not supported. Use mqtts:// (TLS) or mqtt:// (no encryption).")
    tls = MQTT_SCHEMES.get(scheme.lower(), False)
    match = HOST_PORT_REGEX.match(location)
    if match is None:
        raise ValueError(f"'{host}' is not a valid hostname.")
    port = int(match.group("port")) if match.group("port") else 0
    if port > 65535:
        raise ValueError(f"'{host}' has an invalid port number.")
    port = port or (DEFAULT_MQTTS_PORT if tls else DEFAULT_MQTT_PORT)

    if match.group("ipv6") is not None:
        address = ip_address(match.group("ipv6"))
        if address is None or ":" not in address:
            raise ValueError(f"'{host}' is not a valid IPv6 address.")
        return Broker(address, port, tls)

    hostname = match.group("hostname")
    address = ip_address(hostname)
    if address is not None:
        return Broker(address, port, tls)
    if not is_hostname(hostname):
        raise ValueError(f"'{host}' is not a valid hostname.")
    return Broker(hostname, port, tls)


def ip_address(text: str) -> str | None:
    """
    Return the IP address in `text` in its normal form, None if `text` is no IP address.

    Parameters
    ----------
    text: str
        An IPv4 or IPv6 address (without brackets), or anything else.

    Returns
    -------
    str or None
        The address, or None.

    Raises
    ------
    ValueError
        If `text` is the unspecified address (0.0.0.0 or ::), which is no host to connect to.
    """
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    if address.is_unspecified:
        raise ValueError(f"'{text}' is the unspecified address, not a host.")
    return str(address)


def is_hostname(hostname: str) -> bool:
    """
    Return whether `hostname` is a valid hostname: labels of letters, digits and hyphens (see HOSTNAME_LABEL_REGEX),
    at most 253 characters, a trailing dot allowed. The last label is not all digits, so that an invalid IPv4 address
    like 999.1.1.1 is no hostname either.

    Parameters
    ----------
    hostname: str
        The name to check.

    Returns
    -------
    bool
        True if it is a valid hostname.
    """
    name = hostname[:-1] if hostname.endswith(".") else hostname
    labels = name.split(".")
    return len(name) <= 253 and all(HOSTNAME_LABEL_REGEX.match(label) for label in labels) and not labels[-1].isdigit()


class MQTTParams(BaseModel):
    """
    Parameters used to connect to the MQTT broker.

    Parameters
    ----------
    hosts: List of Broker
        The servers of a cluster. If no port or port number 0 is provided, it defaults to 1883, with TLS to 8883.
    username: str or None
        The username used for authentication. Set to None if no username is required
    password: str or None
        The password used for authentication. Set to None if no password is required
    tls_insecure: bool, default=False
        For testing only: do not check the certificates of the brokers
    """

    hosts: list[Broker]
    username: str | None
    password: str | None
    tls_insecure: bool = False

    @field_validator("hosts", mode="before")
    @classmethod
    def ensure_list_of_hosts(cls, value: str) -> list[Broker]:
        """
        Parse a list of MQTT broker hosts.

        Parameters
        ----------
        value: str
            Either a single hostname:port string or a comma-separated list of hostname:port strings.

        Returns
        -------
        list of Broker
            The brokers.
        """
        if "@" in value:  # It might contain a password, so it is not shown
            raise ValueError(
                "The hosts must not contain a login. It belongs in MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD."
            )
        try:
            return [parse_host(host.strip()) for host in value.split(",")]
        except ValueError as exc:
            raise ValueError(f"'{value}' is not a valid hostname or list of hostnames. {exc}") from None

    def client(self, host: Broker, identifier: str, **kwargs: Any) -> MqttClient:
        """
        Create the client of a connection to the broker `host` with the MQTT client id `identifier`. The other
        arguments are passed to the client, e.g. the last will.
        """
        return MqttClient(
            identifier=identifier,
            hostname=host.hostname,
            port=host.port,
            tls_context=host.tls_context(self.tls_insecure),
            username=self.username,
            password=self.password,
            **kwargs,
        )


def mqtt_client_id(node_id: UUID | None) -> str:
    """
    The MQTT client id must be unique per broker. Otherwise, the broker disconnects the existing client when another
    client connects with the same id. Without a node id, use a random id for this instance.

    Parameters
    ----------
    node_id: UUID or None
        The id of this node

    Returns
    -------
    str
        The client id
    """
    return str(node_id) if node_id is not None else f"no-node-id-{uuid4()}"


# The messages of the known errors of the connection to an MQTT broker, by their reason code, errno or message, see
# extract_error_code(). They are formatted with the broker.
MQTT_ERROR_MESSAGES: dict[str | int, str] = {
    4: "The client is currently not connected to the MQTT broker (%s). Retrying.",
    7: "The connection to MQTT broker (%s) was lost. Retrying.",
    104: "MQTT broker (%s) reset the connection. Retrying.",
    111: "Connection refused by MQTT broker (%s). Retrying.",
    113: "MQTT broker (%s) is unreachable. Retrying.",
    128: "MQTT broker (%s) raised an unspecified error (128). Retrying.",
    134: "Invalid username or password for MQTT broker (%s). Retrying.",
    # E.g. Mosquitto refuses a wrong or missing login with this code instead of 134
    135: "Not authorized by MQTT broker (%s). Check MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD. Retrying.",
    -2: "Failure in name resolution of MQTT broker (%s). Retrying.",
    -3: "Temporary failure in name resolution of MQTT broker (%s). Retrying.",
    -5: "Unknown host name of MQTT broker (%s). Retrying.",
    "timed out": "The connection to MQTT broker (%s) timed out. Retrying.",
    # aiomqtt did not get the confirmation of a message in time. The message is published again after reconnecting.
    "Operation timed out": "MQTT broker (%s) did not confirm a message in time. Reconnecting.",
}


def reconnect_delay(last_reconnect_attempt: float, reconnect_interval: float) -> float:
    """
    Calculate the time to wait before the next reconnect attempt.

    Parameters
    ----------
    last_reconnect_attempt: float
        The time of the event loop at the last attempt in seconds
    reconnect_interval: float
        The minimum time between two attempts in seconds

    Returns
    -------
    float
        The number of seconds to wait. It is never negative.
    """
    return max(0.0, reconnect_interval - (asyncio.get_running_loop().time() - last_reconnect_attempt))


def extract_error_code(exc: Exception) -> str | int | None:
    """
    Extract the error code of an MQTT connection error.

    Parameters
    ----------
    exc: Exception
        The error raised while connected to the broker

    Returns
    -------
    str or int or None
        The MQTT reason code, the errno or the error message. None if the error is not an MQTT connection error.
    """
    if isinstance(exc, aiomqtt.MqttCodeError):
        return exc.rc.value if isinstance(exc.rc, ReasonCode) else exc.rc
    if isinstance(exc, ConnectionRefusedError):
        return 111  # ECONNREFUSED
    if isinstance(exc, aiomqtt.MqttError) and str(exc) == "Disconnected during message iteration":
        return 7  # The connection was lost while waiting for messages, like MQTT_ERR_CONN_LOST
    if isinstance(exc, aiomqtt.MqttError):
        error = re.search(r"\[Errno ([+-]?\d+)]", str(exc))
        return int(error.group(1)) if error is not None else str(exc)
    return None
