"""
Tests for the input environment variable parser.
"""

import pytest
from pydantic import ValidationError

from managers import MQTTParams, parse_host


@pytest.mark.parametrize(
    ["hosts", "result"],
    [
        ["example.com", [("example.com", 1883)]],
        ["example.com:1234", [("example.com", 1234)]],
        ["example1.com,example2.com", [("example1.com", 1883), ("example2.com", 1883)]],
        ["example1.com, example2.com", [("example1.com", 1883), ("example2.com", 1883)]],
        ["example1.com:1234,example2.com", [("example1.com", 1234), ("example2.com", 1883)]],
        ["example1.com:1234,example2.com:0", [("example1.com", 1234), ("example2.com", 1883)]],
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
        ["example.com", ("example.com", 1883)],
        ["my-site.org", ("my-site.org", 1883)],
        ["sub.example.com", ("sub.example.com", 1883)],
        ["api.dev.example.org", ("api.dev.example.org", 1883)],
        ["api.example.org.", ("api.example.org.", 1883)],
        ["xn--caf-dma.com", ("xn--caf-dma.com", 1883)],
        ["localhost", ("localhost", 1883)],
        ["a" * 63 + ".com", ("a" * 63 + ".com", 1883)],
        ["192.168.1.2:1884", ("192.168.1.2", 1884)],
        ["[2001:0db8:85a3:0000:0000:8a2e:0370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883)],
        ["[2001:db8:85a3:0:0:8a2e:370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883)],
        ["[2001:db8:85a3::8a2e:370:7334]", ("2001:db8:85a3::8a2e:370:7334", 1883)],
        ["[da7a:ba5e:da7a:ba5e:da7a:ba5e:da7a:ba5e]:3306", ("da7a:ba5e:da7a:ba5e:da7a:ba5e:da7a:ba5e", 3306)],
        ["[::1]", ("::1", 1883)],
    ],
)
def test_valid_hosts(host, result):
    """Hostnames (RFC 1123), IPv4 and IPv6 addresses, with an optional port."""
    assert parse_host(host) == result


@pytest.mark.parametrize(
    "host",
    [
        "bad_domain",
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
    ],
)
def test_invalid_hosts(host):
    """Invalid hostnames and addresses are rejected."""
    with pytest.raises(ValueError):
        parse_host(host)
