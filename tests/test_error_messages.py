"""
Unit tests for the messages of the errors of the configuration database. The cases of the masking and of the shortened
server selection are those of Kraken-WebUI, whose format is used.
"""

import pymongo.errors
import pytest

from database.error_messages import error_reason, format_error, redact, short_error

TIMEOUTS = "(configured timeouts: socketTimeoutMS: 2000.0ms, connectTimeoutMS: 2000.0ms)"
TOPOLOGY = ", Timeout: 2.0s, Topology Description: <TopologyDescription servers: [error=AutoReconnect('a, b')]>"
LOGIN_HINT = "Check the login (CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD) and the roles of the user."


def test_the_passwords_of_the_connection_strings_are_masked():
    """The password of every connection string in the text is masked. Strings without a password are kept."""
    text = "Failed: mongodb://u:s%40cret@db:1/x, 'mongodb+srv://v:other@db2'. mongodb://nopw@db mongodb://u:@db"
    assert redact(text) == (
        "Failed: mongodb://u:********@db:1/x, 'mongodb+srv://v:********@db2'. mongodb://nopw@db mongodb://u:@db"
    )
    assert redact("nothing secret") == "nothing secret"


@pytest.mark.parametrize(
    "text,expected",
    [
        ("MONGODB://u:pw@db", "MONGODB://u:********@db"),
        ("mongodb://u:p@ss@db/?replicaSet=rs0", "mongodb://u:********@db/?replicaSet=rs0"),  # An unescaped @
        ("mongodb://u:pa?ss@db", "mongodb://u:********@db"),  # An unescaped ?
        ("mongodb://db/?appName=a@b", "mongodb://db/?appName=a@b"),  # An @ in the options only
    ],
    ids=["upper case scheme", "@ in the password", "? in the password", "@ in the options"],
)
def test_a_password_with_special_characters_is_masked(text, expected):
    """The password is found, even if it contains characters, that pymongo rejects unescaped."""
    assert redact(text) == expected


def test_the_masking_is_no_oracle():
    """A password outside a connection string is kept, so a text chosen by others cannot confirm a guessed password."""
    assert redact("Unknown database 's@cret' at mongodb://u:s%40cret@db") == (
        "Unknown database 's@cret' at mongodb://u:********@db"
    )


@pytest.mark.parametrize(
    "message,expected",
    [
        (
            f"db:27017: [Errno 111] Connection refused {TIMEOUTS}{TOPOLOGY}",
            'connection to server at "db", port 27017 failed: Connection refused',
        ),
        (
            f"[::1]:1: [Errno -2] Name or service not known {TIMEOUTS},db2:2: timed out {TIMEOUTS}{TOPOLOGY}",
            'connection to server at "::1", port 1 failed: Name or service not known (2 attempts)',
        ),
        (
            f'No replica set members match selector "Primary()"{TOPOLOGY}',
            'No replica set members match selector "Primary()"',
        ),
    ],
    ids=["one server", "two servers", "no server"],
)
def test_a_failed_server_selection_is_shortened(message, expected):
    """Of a failed server selection, only the error of the first server and the number of servers tried are kept."""
    assert short_error(pymongo.errors.ServerSelectionTimeoutError(message)) == expected


@pytest.mark.parametrize(
    "error,expected",
    [
        (
            pymongo.errors.OperationFailure(
                "Command find requires authentication",
                code=13,
                details={"errmsg": "Command find requires authentication", "$clusterTime": {"signature": "hash"}},
            ),
            "Command find requires authentication",
        ),
        (pymongo.errors.OperationFailure("no details", code=2), "no details"),
        (
            pymongo.errors.AutoReconnect("db.example:27017: connection closed"),
            "AutoReconnect: db.example:27017: connection closed",
        ),
    ],
    ids=["refused", "refused without details", "other"],
)
def test_the_details_of_an_error(error, expected):
    """A refused operation is described by the message of the server, not by its whole response."""
    assert short_error(error) == expected


@pytest.mark.parametrize(
    "error,expected",
    [
        (
            pymongo.errors.OperationFailure("x", code=13),
            f"The config database refused the operation (error code 13). {LOGIN_HINT}",
        ),
        (
            pymongo.errors.OperationFailure("x", code=18),
            f"The config database refused the operation (error code 18). {LOGIN_HINT}",
        ),
        (
            pymongo.errors.OperationFailure("x", code=11000),
            "The config database refused the operation (error code 11000).",
        ),
        (pymongo.errors.ServerSelectionTimeoutError("x"), "The config database is unreachable."),
        (pymongo.errors.InvalidURI("x"), "The config database returned an error (InvalidURI)."),
    ],
    ids=["unauthorized", "login refused", "other code", "unreachable", "other error"],
)
def test_the_reason_of_an_error(error, expected):
    """The reason does not change with every attempt, so that a repeated error is only logged once."""
    assert error_reason(error) == expected


def test_an_error_is_formatted_like_kraken_webui_logs_it():
    """The reason, what happens next and the details without passwords."""
    error = pymongo.errors.InvalidURI("Invalid URI mongodb://u:s%40cret@db")

    assert format_error(error, "Retrying in 5 s.") == (
        "The config database returned an error (InvalidURI). Retrying in 5 s. (InvalidURI: Invalid URI"
        " mongodb://u:********@db)"
    )
    assert format_error(error) == (
        "The config database returned an error (InvalidURI). (InvalidURI: Invalid URI mongodb://u:********@db)"
    )
