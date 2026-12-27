"""
The settings of the configuration database: its connection string and its login, as the parameters of its client.
"""

import logging
from typing import NotRequired, TypedDict

import pymongo
import pymongo.errors
import pymongo.uri_parser


class DatabaseParams(TypedDict):
    """Parameters used for the configuration database. These will be passed to MongoClient()."""

    host: str
    username: NotRequired[str | None]
    password: NotRequired[str | None]


MONGODB_SCHEMES = ("mongodb://", "mongodb+srv://")
# The name of the configuration database, unless CONFIG_DATABASE_NAME is set
DEFAULT_DATABASE = "sensor_config"
# Characters, that MongoDB does not allow in the name of a database
_INVALID_DATABASE_CHARACTERS = set('/\\. "$\x00')


def check_database_name(name: str) -> str:
    """
    Check the name of a MongoDB database.

    Parameters
    ----------
    name: str
        The name

    Returns
    -------
    str
        The name

    Raises
    ------
    ValueError
        If MongoDB does not allow the name: it must not be empty, must be shorter than 64 bytes and must not contain
        any of / \\ . " $, a space or a null character.
    """
    if not name or len(name.encode("utf-8")) >= 64 or _INVALID_DATABASE_CHARACTERS & set(name):
        raise ValueError(
            "Not a valid name of a MongoDB database. It must be shorter than 64 bytes and must not contain any of"
            ' / \\ . " $, a space or a null character.'
        )
    return name


def _uri_user(uri: str) -> str | None:
    """
    Return the user information (``user[:password]``) of a MongoDB URI, as pymongo reads it: it ends at the last ``@``
    before the first ``/`` or ``?`` after the scheme. None, if the URI has none.
    """
    scheme = next(scheme for scheme in MONGODB_SCHEMES if uri.startswith(scheme))
    authority = uri[len(scheme) :].partition("/")[0].partition("?")[0]
    userinfo, at, _ = authority.rpartition("@")
    return userinfo if at else None


def database_parameters(host: str, username: str | None = None, password: str | None = None) -> DatabaseParams:
    """
    Check the settings of the configuration database and return the parameters of its client. The database needs a
    login: either in the URI (``mongodb://user:password@host``), or as a username and a password. The credentials in
    the URI take precedence: a username and a password given as well are ignored, because pymongo refuses both.

    Parameters
    ----------
    host: str
        The connection string of the database (CONFIG_DATABASE_HOST)
    username: str or None
        The username (CONFIG_DATABASE_USER)
    password: str or None
        The password (CONFIG_DATABASE_PASSWORD)

    Returns
    -------
    DatabaseParams
        The parameters of the client

    Raises
    ------
    ValueError
        If the connection string is not valid, or if there is no login. The message does not contain the connection
        string, which may contain a password.
    """
    if not host.startswith(MONGODB_SCHEMES):
        raise ValueError("CONFIG_DATABASE_HOST is not a MongoDB connection string. It must start with mongodb://.")
    try:
        if host.startswith("mongodb+srv://"):
            # Parsing a mongodb+srv:// URI looks up its DNS records. Only check its options, if it has any.
            options = host.partition("?")[2]
            if options:
                pymongo.uri_parser.split_options(options)
        else:
            pymongo.uri_parser.parse_uri(host)
    except (pymongo.errors.PyMongoError, ValueError, OSError) as exc:  # OSError: a file of a TLS option is unreadable
        # Only the first sentence: the rest of some messages is a hint for programmers
        reason = str(exc).split(". ", 1)[0].rstrip(".")
        raise ValueError(f"CONFIG_DATABASE_HOST is not a valid MongoDB connection string: {reason}.") from None

    if _uri_user(host) is not None:
        ignored = [name for name, value in (("USER", username), ("PASSWORD", password)) if value]
        if ignored:
            logging.getLogger(__name__).warning(
                "The login in CONFIG_DATABASE_HOST is used. %s %s ignored.",
                " and ".join(f"CONFIG_DATABASE_{name}" for name in ignored),
                "is" if len(ignored) == 1 else "are",
            )
        return {"host": host}
    if bool(username) != bool(password):
        missing, given = ("USER", "PASSWORD") if not username else ("PASSWORD", "USER")
        raise ValueError(
            f"CONFIG_DATABASE_{missing} is not set, but CONFIG_DATABASE_{given} is. Set CONFIG_DATABASE_{missing} (or"
            f" CONFIG_DATABASE_{missing}_FILE), or put the login into CONFIG_DATABASE_HOST"
            " (mongodb://user:password@host)."
        )
    if not username or not password:
        raise ValueError(
            "The config database needs a login. Set CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD (or their _FILE"
            " secrets), or put the login into CONFIG_DATABASE_HOST (mongodb://user:password@host)."
        )
    return {"host": host, "username": username, "password": password}
