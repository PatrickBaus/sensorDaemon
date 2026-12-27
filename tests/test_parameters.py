"""Unit tests for the settings of the configuration database."""

import re

import pytest

from database.parameters import database_parameters


@pytest.mark.parametrize(
    "host,username,password,expected",
    [
        ("mongodb://db.example:27017", "kraken", "secret", {"username": "kraken", "password": "secret"}),
        ("mongodb://kraken:secret@db.example:27017/?replicaSet=rs0", None, None, {}),
        ("mongodb://kraken:s%40cret@db.example", None, None, {}),
        ("mongodb+srv://kraken:secret@cluster.example/?tls=true", None, None, {}),
        ("mongodb+srv://kraken:secret@cluster.example", None, None, {}),
        (
            "mongodb+srv://cluster.example/sensor_config",
            "kraken",
            "secret",
            {"username": "kraken", "password": "secret"},
        ),
    ],
    ids=["settings", "uri", "encoded password", "srv", "srv without options", "srv with a database"],
)
def test_the_login_of_the_database_is_in_the_uri_or_the_settings(host, username, password, expected):
    """The login is taken from the URI of the database, or from the username and the password."""
    assert database_parameters(host, username, password) == {"host": host, **expected}


@pytest.mark.parametrize("username,password,ignored", [("other", None, "USER is"), ("other", "x", "USER and")])
def test_a_login_in_the_uri_takes_precedence(caplog, username, password, ignored):
    """pymongo refuses a login in the URI and a username or password. The ones of the URI are used."""
    host = "mongodb://kraken:hidden-pw@db.example"
    with caplog.at_level("WARNING"):
        assert database_parameters(host, username, password) == {"host": host}

    assert f"The login in CONFIG_DATABASE_HOST is used. CONFIG_DATABASE_{ignored}" in caplog.text
    assert "hidden-pw" not in caplog.text


@pytest.mark.parametrize(
    "host,username,password,message",
    [
        ("mongodb://db.example", None, None, "The config database needs a login"),
        (
            "mongodb://db.example",
            "kraken",
            None,
            "CONFIG_DATABASE_PASSWORD is not set, but CONFIG_DATABASE_USER is. Set CONFIG_DATABASE_PASSWORD (or"
            " CONFIG_DATABASE_PASSWORD_FILE), or put the login into CONFIG_DATABASE_HOST",
        ),
        (
            "mongodb://db.example",
            None,
            "hidden-pw",
            "CONFIG_DATABASE_USER is not set, but CONFIG_DATABASE_PASSWORD is. Set CONFIG_DATABASE_USER (or"
            " CONFIG_DATABASE_USER_FILE), or put the login into CONFIG_DATABASE_HOST",
        ),
        ("mongodb://db.example/?replicaSet=user@rs0", None, None, "The config database needs a login"),
        (
            "db.example:27017",
            "kraken",
            "hidden-pw",
            "is not a MongoDB connection string. It must start with mongodb://",
        ),
        ("mongodb://kraken:hidden-pw@db.example:port", None, None, "is not a valid MongoDB connection string: Port"),
        ("mongodb+srv://cluster.example/?tls=maybe", "kraken", "hidden-pw", "is not a valid MongoDB connection string"),
        (
            "mongodb://db.example/?tls=true&tlsCAFile=/nonexistent/ca.pem",
            "kraken",
            "hidden-pw",
            "is not a valid MongoDB connection string",
        ),
    ],
    ids=[
        "none",
        "no password",
        "no username",
        "@ in the options",
        "no scheme",
        "invalid port",
        "invalid srv option",
        "unreadable file",
    ],
)
def test_the_settings_of_the_database_are_checked(host, username, password, message):
    """A database without a login, or with an invalid URI, is refused. The message does not contain the URI."""
    with pytest.raises(ValueError, match=re.escape(message)) as error:
        database_parameters(host, username, password)

    assert "hidden-pw" not in str(error.value)
