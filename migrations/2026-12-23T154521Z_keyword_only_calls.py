"""
Pass the arguments of the getters and setters, that the Tinkerforge sensors and LabNodes call in `on_connect`, by name.

tinkerforge-async 3.4.0 and labnode-async 1.4.0 only accept the arguments of their getters and setters by name, so
the positional arguments in `args` move to `kwargs`:

    {"function": "set_status_led_config", "args": [0], "kwargs": {}}
    {"function": "set_status_led_config", "args": [], "kwargs": {"config": 0}}

In addition, the argument `debounce` of `set_debounce_period()` is named `debounce_period` now. The calls of other
functions are not changed.

The config of a sensor does not contain its device type, and some functions have other arguments on other devices,
e.g. `set_configuration()`. The names are read from the functions of all devices of the installed libraries. The
function, the number of its arguments and those already passed by name select them. If several names are possible, the
migration fails with the list of these calls, and nothing is changed. Pass their arguments by name first, which the
previous version of Kraken accepts as well.

A call, that does not fit the function on any device, is not changed and logged. It did not work before either.

The rollback only passes the argument of `set_debounce_period()` by position, because its name was different. The
previous version accepts the other arguments by name.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import inspect
import logging
import re
from typing import Any

from labnode_async.device_factory import device_factory as labnode_devices
from tinkerforge_async.device_factory import device_factory as tinkerforge_devices

from errors import MigrationError

# Enable it together with the update to tinkerforge-async 3.4.0 and labnode-async 1.4.0. They refuse the calls of a
# config, that was not migrated, and the versions before do not know the new name of the argument `debounce`.
ENABLED = False

SENSOR_COLLECTION = "Sensor"
# The devices of each type of sensor. The names of the arguments are read from their functions.
DEVICES: dict[str, Any] = {"tinkerforge": tinkerforge_devices, "labnode": labnode_devices}
# The getters and setters, e.g. get_voltage(), is_enabled() or cardemu_set_tag_id()
GETTER_OR_SETTER = re.compile(r"(^|_)(get|set)_|^is_")
# The arguments, whose names depend on the version of the library, by the function: the old and the new name
RENAMED = {"set_debounce_period": ("debounce", "debounce_period")}


def _rename(function: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """Replace the old name of an argument of the function by the new one, unless the new one is used as well."""
    old, new = RENAMED.get(function, (None, None))
    if old is None or new is None or old not in arguments or new in arguments:
        return arguments
    return {new if name == old else name: value for name, value in arguments.items()}


def _signatures(sensor_type: str) -> dict[str, list[dict[str, bool]]]:
    """
    Read the arguments of the getters and setters of all devices of a type from the library.

    Parameters
    ----------
    sensor_type: str
        The type of the sensor

    Returns
    -------
    dict of str and list of dict
        The arguments by the name of the function, in the order of their positions, and whether they are required. A
        function, whose arguments depend on the device, has several entries.
    """
    signatures: dict[str, list[dict[str, bool]]] = {}
    for device in DEVICES[sensor_type].devices.values():
        for name, function in inspect.getmembers(device, inspect.isfunction):
            if GETTER_OR_SETTER.search(name) is None or name.startswith("_"):
                continue
            arguments = {
                argument.name: argument.default is argument.empty
                for argument in inspect.signature(function).parameters.values()
                if argument.name != "self"
            }
            arguments = _rename(name, arguments)
            known = signatures.setdefault(name, [])
            # The order matters, but two equal dicts may differ in it
            if list(arguments.items()) not in [list(other.items()) for other in known]:
                known.append(arguments)
    return signatures


def _name(sensor: dict[str, Any]) -> str:
    """Name a sensor in a message: its label and its id."""
    return f"{sensor.get('label')!r} ({sensor['_id']})"


def _format(call: dict[str, Any]) -> str:
    """Format a function call for a message, e.g. set_status_led_config(config=0)."""
    arguments = [repr(value) for value in call.get("args") or []]
    arguments += [f"{key}={value!r}" for key, value in (call.get("kwargs") or {}).items()]
    return f"{call['function']}({', '.join(arguments)})"


def _bind(signature: dict[str, bool], args: list[Any], kwargs: dict[str, Any]) -> dict[str, Any] | None:
    """
    Name the arguments of a call.

    Parameters
    ----------
    signature: dict of str and bool
        The names of the arguments of the function and whether they are required, see `_signatures()`
    args: list
        The arguments passed by position
    kwargs: dict
        The arguments passed by name

    Returns
    -------
    dict or None
        All arguments by their name, or None, if they do not fit the function
    """
    required = {name for name, is_required in signature.items() if is_required}
    named = dict(zip(signature, args))
    if len(args) > len(signature) or named.keys() & kwargs.keys():
        return None
    named |= kwargs
    if not required <= named.keys() <= signature.keys():
        return None
    # A flag of the protocol. Anything else is the argument of a function with more arguments.
    if not isinstance(named.get("response_expected"), bool | None):
        return None
    return named


def _convert(signatures: dict[str, list[dict[str, bool]]], call: Any) -> tuple[Any, list[dict[str, Any]]]:
    """
    Pass the arguments of a function call by name.

    Returns
    -------
    tuple of dict and list of dict
        The new call, and the possible arguments, if they are ambiguous or do not fit (empty). The call is not changed
        in this case.
    """
    if not isinstance(call, dict) or call.get("function") not in signatures:
        return call, [{}]
    args, kwargs = call.get("args") or [], _rename(call["function"], call.get("kwargs") or {})
    if not args:
        return (call if kwargs == (call.get("kwargs") or {}) else {**call, "kwargs": kwargs}), [{}]

    possible: list[dict[str, Any]] = []
    for signature in signatures[call["function"]]:
        named = _bind(signature, args, kwargs)
        if named is not None and named not in possible:
            possible.append(named)
    if len(possible) != 1:
        return call, possible
    return {**call, "args": [], "kwargs": possible[0]}, possible


async def forward(database: Any, session: Any) -> None:
    """Move the positional arguments of the getters and setters to the keyword arguments."""
    logger = logging.getLogger(__name__)
    signatures = {sensor_type: _signatures(sensor_type) for sensor_type in DEVICES}
    problems: list[str] = []
    converted: list[tuple[Any, list[Any]]] = []
    async for sensor in database[SENSOR_COLLECTION].find({"type": {"$in": list(DEVICES)}}, session=session):
        calls = sensor.get("on_connect")
        if not isinstance(calls, list):
            continue
        new_calls = []
        for call in calls:
            new_call, possible = _convert(signatures[sensor["type"]], call)
            new_calls.append(new_call)
            if not possible:
                logger.warning(
                    "The sensor %s calls %s in on_connect, which does not fit the function on any device. The call is"
                    " not changed.",
                    _name(sensor),
                    _format(call),
                )
            elif len(possible) > 1:
                options = " or ".join(_format({"function": call["function"], "kwargs": named}) for named in possible)
                problems.append(
                    f"The sensor {_name(sensor)} calls {_format(call)} in on_connect. Depending on its device, this is"
                    f" {options}."
                )
            elif new_call != call:
                logger.info("The sensor %s calls %s instead of %s.", _name(sensor), _format(new_call), _format(call))
        if new_calls != calls:
            converted.append((sensor["_id"], new_calls))
    if problems:
        raise MigrationError(
            "Cannot pass the arguments of all functions by name, nothing was changed. Pass the arguments of these"
            " calls by name (kwargs) first:\n" + "\n".join(f"  - {problem}" for problem in problems)
        )

    for sensor_id, new_calls in converted:
        await database[SENSOR_COLLECTION].update_one(
            {"_id": sensor_id}, {"$set": {"on_connect": new_calls}}, session=session
        )


def _revert(call: Any) -> Any:
    """Pass the argument of set_debounce_period() by position."""
    if not isinstance(call, dict) or call.get("function") != "set_debounce_period" or call.get("args"):
        return call
    kwargs = dict(call.get("kwargs") or {})
    if "debounce_period" not in kwargs:
        return call
    return {**call, "args": [kwargs.pop("debounce_period")], "kwargs": kwargs}


async def backward(database: Any, session: Any) -> None:
    """Pass the argument of set_debounce_period() by position, because its name depends on the version."""
    sensors = database[SENSOR_COLLECTION]
    query = {"type": "tinkerforge", "on_connect.function": "set_debounce_period"}
    async for sensor in sensors.find(query, session=session):
        calls = [_revert(call) for call in sensor["on_connect"]]
        await sensors.update_one({"_id": sensor["_id"]}, {"$set": {"on_connect": calls}}, session=session)
