"""
The messages of the errors of the configuration database for the log, formatted like Kraken-WebUI logs them
(configdb/watcher.py, service/connection.py and service/mongo_uri.py):

    <what failed>: <reason> <what happens next> (<details>)

* The reason is short and stable, so that an error, that repeats with every attempt, is only logged once.
* The details describe the error itself. The error of a server selection, which pymongo repeats for every server with
  the configured timeouts and the description of the topology, is shortened to the error of the first server, like
  ``connection to server at "db.example", port 27017 failed: Connection refused (2 attempts)``.
* The password of every connection string in the details is replaced with ``********``.

Unlike Kraken-WebUI, an operation refused by the server is described by the message of the server only: the text of
the error also contains the whole response of the server, e.g. the cluster time and its signature.
"""

import re

import pymongo.errors

__all__ = ["AUTHORIZATION_ERRORS", "MASK", "error_reason", "format_error", "redact", "short_error"]

MASK = "********"
# MongoDB error codes of an operation, that was refused, because the client is not logged in, or not allowed to run
# it: 13 = Unauthorized, 18 = AuthenticationFailed
AUTHORIZATION_ERRORS = (13, 18)
UNREACHABLE_REASON = "The config database is unreachable."

_SCHEMES = ("mongodb://", "mongodb+srv://")
# A connection string in free text, e.g. in an error message of the client
_URI_IN_TEXT = re.compile("(?:" + "|".join(re.escape(scheme) for scheme in _SCHEMES) + r")[^\s'\"<>]+", re.IGNORECASE)
# The error of one server in the message of a server selection, that timed out: "<host:port>: <error> (configured
# timeouts: ...)", separated by commas
_SERVER_ERROR = re.compile(
    r"(?:^|,)\s*(?P<server>[^,]+?): (?:\[Errno -?\d+\] )?(?P<error>[^,]+?)(?: \(configured timeouts: [^)]*\))?(?=,)"
)


def _mask(uri: str) -> str:
    """
    Replace the password of a connection string with MASK. The user information ends at the last ``@`` before the
    query string, so that a password with an unescaped ``/`` or ``@``, which pymongo rejects, is found as well.
    """
    start = next(len(scheme) for scheme in _SCHEMES if uri.lower().startswith(scheme))
    query = uri.find("?", start)
    end = uri.rfind("@", start, len(uri) if query < 0 else query)
    if end < 0 <= query and "/" not in uri[start:query]:  # An unescaped "?" in the password
        end = uri.rfind("@", start)
    colon = -1 if end < 0 else uri.find(":", start, end)
    if colon < 0 or colon + 1 == end:  # No password
        return uri
    return uri[: colon + 1] + MASK + uri[end:]


def redact(text: str) -> str:
    """
    Hide the passwords of the connection strings in a text, e.g. the message of an error.

    Only the password part of a connection string is replaced. The password is deliberately not searched for anywhere
    else: if parts of the text can be chosen by others, e.g. a host name echoed in an error, a replaced word would
    confirm a guessed password.

    Parameters
    ----------
    text: str
        The text

    Returns
    -------
    str
        The text with the password of every connection string replaced with MASK
    """
    return _URI_IN_TEXT.sub(lambda match: _mask(match.group(0)), text)


def short_error(exc: pymongo.errors.PyMongoError) -> str:
    """
    Describe an error of the database briefly.

    Parameters
    ----------
    exc: pymongo.errors.PyMongoError
        The error

    Returns
    -------
    str
        The error of the first server of a failed server selection, with the number of servers tried, the message of
        the server of a refused operation, or the type and the message of any other error
    """
    if isinstance(exc, pymongo.errors.OperationFailure):
        return (exc.details or {}).get("errmsg") or str(exc)
    if not isinstance(exc, pymongo.errors.ServerSelectionTimeoutError):
        return f"{type(exc).__name__}: {exc}"
    text = str(exc).split(", Timeout: ", 1)[0] + ","
    errors = list(_SERVER_ERROR.finditer(text))
    if not errors:
        return text.removesuffix(",")
    # pymongo writes host:port, IPv6 addresses in brackets
    host, _, port = errors[0]["server"].rpartition(":")
    message = f'connection to server at "{host.strip("[]")}", port {port} failed: {errors[0]["error"]}'
    return f"{message} ({len(errors)} attempts)" if len(errors) > 1 else message


def error_reason(exc: pymongo.errors.PyMongoError) -> str:
    """
    Return the short and stable reason of an error of the database, that does not change with every attempt.

    Parameters
    ----------
    exc: pymongo.errors.PyMongoError
        The error

    Returns
    -------
    str
        The reason
    """
    if isinstance(exc, pymongo.errors.OperationFailure):
        if exc.code in AUTHORIZATION_ERRORS:
            return (
                f"The config database refused the operation (error code {exc.code}). Check the login"
                " (CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD) and the roles of the user."
            )
        return f"The config database refused the operation (error code {exc.code})."
    if isinstance(exc, pymongo.errors.ConnectionFailure):
        return UNREACHABLE_REASON
    return f"The config database returned an error ({type(exc).__name__})."


def format_error(exc: pymongo.errors.PyMongoError, next_step: str | None = None) -> str:
    """
    Format an error of the database for the log: the reason, what happens next, and the details of the error, without
    passwords.

    Parameters
    ----------
    exc: pymongo.errors.PyMongoError
        The error
    next_step: str or None
        What happens next, e.g. "Retrying in 5 s."

    Returns
    -------
    str
        E.g. ``The config database is unreachable. Retrying in 5 s. (connection to server at "db.example", port 27017
        failed: Connection refused)``
    """
    next_step = f" {next_step}" if next_step else ""
    return f"{error_reason(exc)}{next_step} ({redact(short_error(exc))})"
