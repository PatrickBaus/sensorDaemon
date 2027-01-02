"""
Tests for the input environment variable parser.
"""

import pytest
from pydantic import ValidationError

from mqtt_broker import Broker, MQTTParams, parse_host


@pytest.mark.parametrize(
    ["hosts", "result"],
    [
        ["example.com", [("example.com", 1883, False)]],
        ["example.com:1234", [("example.com", 1234, False)]],
        ["example1.com,example2.com", [("example1.com", 1883, False), ("example2.com", 1883, False)]],
        ["example1.com, example2.com", [("example1.com", 1883, False), ("example2.com", 1883, False)]],
        ["example1.com:1234,example2.com", [("example1.com", 1234, False), ("example2.com", 1883, False)]],
        ["example1.com:1234,example2.com:0", [("example1.com", 1234, False), ("example2.com", 1883, False)]],
        [" example1.com:1883,example2.com:1884 ", [("example1.com", 1883, False), ("example2.com", 1884, False)]],
    ],
)
def test_mqtt_hostnames_pass(hosts, result):
    """
    Test parsing hostname(s) from env variables.
    """
    env_params = MQTTParams(hosts=hosts, username="bar", password="12345")

    assert env_params.hosts == result


@pytest.mark.parametrize(
    ["hosts", "expectation"],
    [
        ["example.com:123456", pytest.raises(ValidationError)],
        ["e^xample.com", pytest.raises(ValidationError)],
        ["example.com:-1", pytest.raises(ValidationError)],
    ],
)
def test_mqtt_hostnames_fail(hosts, expectation):
    """
    Test parsing hostname(s) from env variables. Test invalid hostnames.
    """
    with expectation:
        MQTTParams(hosts=hosts, username="bar", password="12345")


@pytest.mark.parametrize(
    ["host", "result"],
    [
        ["example.com", ("example.com", 1883, False)],
        ["my-site.org", ("my-site.org", 1883, False)],
        ["sub.example.com", ("sub.example.com", 1883, False)],
        ["api.dev.example.org", ("api.dev.example.org", 1883, False)],
        ["api.example.org.", ("api.example.org.", 1883, False)],
        ["xn--caf-dma.com", ("xn--caf-dma.com", 1883, False)],
        ["localhost", ("localhost", 1883, False)],
        ["mqtt-broker", ("mqtt-broker", 1883, False)],  # The name of a Docker Compose service
        ["kraken-mqtt-1:65535", ("kraken-mqtt-1", 65535, False)],  # The name of a container and the highest port
        ["a" * 63 + ".com", ("a" * 63 + ".com", 1883, False)],
        ["192.168.1.2:1884", ("192.168.1.2", 1884, False)],
        ["[2001:0db8:85a3:0000:0000:8a2e:0370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883, False)],
        ["[2001:db8:85a3:0:0:8a2e:370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883, False)],
        ["[2001:db8:85a3::8a2e:370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883, False)],
        ["[da7a:ba5e:da7a:ba5e:da7a:ba5e:da7a:ba5e]:3306", ("da7a:ba5e:da7a:ba5e:da7a:ba5e:da7a:ba5e", 3306, False)],
        ["[::1]", ("::1", 1883, False)],
        ["[fd00::1]:1884", ("fd00::1", 1884, False)],
        ["mqtt://example.com", ("example.com", 1883, False)],
        ["mqtts://example.com", ("example.com", 8883, True)],
        ["mqtts://example.com:0", ("example.com", 8883, True)],
        ["mqtts://192.168.1.2:1884", ("192.168.1.2", 1884, True)],
        ["MQTTS://[::1]", ("::1", 8883, True)],
    ],
)
def test_valid_hosts(host, result):
    """Hostnames (RFC 1123), IPv4 and IPv6 addresses, with an optional port and scheme."""
    assert parse_host(host) == result


@pytest.mark.parametrize(
    "host",
    [
        "",
        "bad_domain",
        "host.-example",
        "a" * 64,
        "host:",
        "host:abc",
        "host:65536",
        "::1",  # An IPv6 address without brackets
        "[::1",
        "-bad.com",
        "bad-.com",
        "a" * 64 + ".com",  # A label of more than 63 characters
        ("a" * 63 + ".") * 4 + "com",  # More than 253 characters
        "a..com",
        "999.1.1.1",
        "example.123",
        "[192.168.1.2]",
        "[zz]:1883",
        "[::]",  # The unspecified address is no host
        "0.0.0.0",
        "https://example.com",
        "://example.com",
        "mqtts://",
        "mqtts://mqtts://example.com",
    ],
)
def test_invalid_hosts(host):
    """Invalid hostnames and addresses are rejected."""
    with pytest.raises(ValueError):
        parse_host(host)


def test_a_login_in_the_hosts_is_rejected_and_not_shown():
    """The error ends up in the log, so it must not contain the password."""
    with pytest.raises(ValidationError) as error:
        MQTTParams.model_validate(
            {"hosts": "broker1,mqtts://kraken:hidden-value@broker2", "username": None, "password": None}
        )

    assert "hidden-value" not in error.value.errors()[0]["msg"]


@pytest.mark.parametrize("host", ["example.com:1883", "[::1]:1884", "mqtts://example.com:8883", "mqtts://[::1]:8883"])
def test_a_broker_is_shown_like_its_setting(host):
    """The text of a broker gives the same broker again."""
    broker = parse_host(host)

    assert isinstance(broker, Broker)
    assert str(broker) == host
