"""Tests for the daemon: its configuration from the environment and its lifecycle."""

import asyncio
import logging
import os
import re
import signal
from pathlib import Path
from typing import Any, Awaitable, Callable
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest

import kraken_ethernet
import managers
from datagram_statistics import DatagramStatistics
from errors import SchemaChangedError
from kraken_ethernet import Kraken
from kraken_settings import DatabaseSettings, LogSettings, MqttSettings, NodeSettings, parse_log_level
from node_logs import NodeLogHandler, not_published_below_info
from settings_sources import SettingsError, env_name, load_settings, read_settings


@pytest.fixture(name="environment")
def environment_fixture(monkeypatch):
    """The environment variables that Kraken needs to start."""
    for name in (
        "NODE_ID",
        "MQTT_CLIENT_USER",
        "MQTT_CLIENT_PASSWORD",
        "MQTT_TLS_INSECURE",
        "CONFIG_DATABASE_USER",
        "CONFIG_DATABASE_PASSWORD",
        "CONFIG_DATABASE_NAME",
        "LOG_LEVEL",
    ):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(f"{name}_FILE", raising=False)
    monkeypatch.setenv("MQTT_HOST", "broker.example")
    monkeypatch.setenv("CONFIG_DATABASE_HOST", "mongodb://kraken:secret@db.example")
    monkeypatch.setenv("CONFIG_DATABASE_NAME", "sensor_config")
    monkeypatch.setattr(kraken_ethernet, "running_in_container", lambda: False)
    return monkeypatch


def test_the_parameters_of_the_database_and_the_broker(environment, tmp_path):
    """
    The login of the database is either in its URI, or given as environment variables or secret files. The login of
    the broker is optional.
    """
    assert read_settings(DatabaseSettings).parameters() == {"host": "mongodb://kraken:secret@db.example"}

    password_file = tmp_path / "password"
    password_file.write_text("secret", encoding="utf-8")
    environment.setenv("CONFIG_DATABASE_HOST", "mongodb://db.example")
    environment.setenv("CONFIG_DATABASE_USER", "kraken")
    environment.setenv("CONFIG_DATABASE_PASSWORD_FILE", str(password_file))
    environment.setenv("MQTT_CLIENT_USER", "kraken")
    environment.setenv("MQTT_CLIENT_PASSWORD_FILE", str(password_file))
    assert read_settings(DatabaseSettings).parameters() == {
        "host": "mongodb://db.example",
        "username": "kraken",
        "password": "secret",
    }
    mqtt = read_settings(MqttSettings).parameters()
    assert (mqtt.hosts, mqtt.username, mqtt.password) == ([("broker.example", 1883, False)], "kraken", "secret")

    environment.delenv("MQTT_CLIENT_USER")
    environment.delenv("MQTT_CLIENT_PASSWORD_FILE")
    mqtt = read_settings(MqttSettings).parameters()
    assert (mqtt.username, mqtt.password) == (None, None)


@pytest.mark.parametrize(["given", "missing"], [["USER", "PASSWORD"], ["PASSWORD", "USER"]])
def test_half_a_login_of_the_broker(given, missing, environment):
    """A login of the broker, that is only half set, is a mistake. The message names the missing part."""
    environment.setenv(f"MQTT_CLIENT_{given}", "hidden-value")

    with pytest.raises(SettingsError) as error:
        load_settings(MqttSettings)

    ((name, message),) = error.value.errors
    assert name == "MQTT_*"
    assert message.startswith(f"MQTT_CLIENT_{missing} is not set")
    assert "hidden-value" not in str(error.value)


@pytest.mark.parametrize(
    "value,level",
    [
        (10, logging.DEBUG),
        ("20", logging.INFO),
        ("warning", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("x", None),
    ],
)
def test_parse_log_level(value, level):
    """The log level is given as a number or a name. Unknown names give None."""
    assert parse_log_level(value) == level


@pytest.mark.parametrize("value,level", [(None, logging.INFO), ("debug", logging.DEBUG), ("30", logging.WARNING)])
def test_the_log_level_is_read_from_the_environment(environment, value, level):
    """LOG_LEVEL is a name or a number of a level. Without it, the level is INFO."""
    if value is not None:
        environment.setenv("LOG_LEVEL", value)

    settings = read_settings(LogSettings)

    assert settings.log_level == level


def test_the_log_is_configured(environment):
    """The log gets the level of the settings."""
    environment.setenv("LOG_LEVEL", "warning")
    basic_config = Mock()
    environment.setattr(kraken_ethernet.logging, "basicConfig", basic_config)

    kraken_ethernet.configure_logging()

    assert basic_config.call_args.kwargs["level"] == logging.WARNING


def test_an_unknown_log_level(environment, caplog):
    """With an unknown LOG_LEVEL, the level is INFO, and a warning is logged without the value."""
    environment.setenv("LOG_LEVEL", "hidden-value")
    basic_config = Mock()
    environment.setattr(kraken_ethernet.logging, "basicConfig", basic_config)

    kraken_ethernet.configure_logging()

    assert basic_config.call_args.kwargs["level"] == logging.INFO
    (record,) = caplog.records
    assert record.levelno == logging.WARNING
    assert "LOG_LEVEL" in record.getMessage() and "hidden-value" not in record.getMessage()


SAMPLE_DOTENV = Path(__file__).parent.parent / ".env.example"


def setting_fields() -> dict[str, tuple[Any, str]]:
    """Return the settings of the daemon by the names of their variables, as their class and field."""
    return {
        env_name(settings_cls, field): (settings_cls, field)
        for settings_cls in (DatabaseSettings, MqttSettings, NodeSettings, LogSettings)
        # pylint cannot infer the fields of a pydantic model
        for field in settings_cls.model_fields  # pylint: disable=not-an-iterable
    }


@pytest.mark.skipif(not SAMPLE_DOTENV.exists(), reason=".env.example is not part of the Docker image")
def test_the_example_lists_all_settings():
    """.env.example lists every setting of the daemon, and only those."""
    example = SAMPLE_DOTENV.read_text(encoding="utf-8")
    listed = {match.group(1) for match in re.finditer(r"^#?([A-Z][A-Z0-9_]*)=", example, re.MULTILINE)}
    assert listed == set(setting_fields())


# The variables of .env.example, that are required: it shows an example, not a default. The values let the settings of
# their group be read, when another variable of the group is checked.
REQUIRED_EXAMPLES = {"CONFIG_DATABASE_HOST": "mongodb://kraken:example@db.example", "MQTT_HOST": "broker.example"}
# The variables of .env.example, whose value is not the default of their field, with the reason
COMPUTED_DEFAULTS: dict[str, str] = {}


@pytest.mark.skipif(not SAMPLE_DOTENV.exists(), reason=".env.example is not part of the Docker image")
def test_the_example_shows_the_defaults(environment, tmp_path):
    """
    The values, that .env.example shows, are the defaults: read through the settings, they give the default values. A
    required variable has no default.
    """
    environment.chdir(tmp_path)  # No .env file
    shown = dict(re.findall(r"^#([A-Z][A-Z0-9_]*)=(.*)$", SAMPLE_DOTENV.read_text(encoding="utf-8"), re.MULTILINE))
    fields = setting_fields()
    for name, value in shown.items():
        settings_cls, field = fields[name]
        if name in REQUIRED_EXAMPLES:
            assert settings_cls.model_fields[field].is_required(), f"{name} has a default"
            continue
        if name in COMPUTED_DEFAULTS:
            continue
        for required, example in REQUIRED_EXAMPLES.items():
            environment.setenv(required, example)
        environment.setenv(name, value)
        default = settings_cls.model_fields[field].get_default(call_default_factory=True)
        assert str(getattr(read_settings(settings_cls), field)) == str(default), f"{name}={value}"
        environment.delenv(name)
    assert set(REQUIRED_EXAMPLES) | set(COMPUTED_DEFAULTS) <= set(shown)


def test_the_name_of_the_config_database(environment):
    """CONFIG_DATABASE_NAME selects the database, sensor_config by default. It must suit MongoDB."""
    environment.setenv("CONFIG_DATABASE_NAME", "lab_config")
    assert read_settings(DatabaseSettings).name == "lab_config"
    environment.delenv("CONFIG_DATABASE_NAME")
    assert read_settings(DatabaseSettings).name == "sensor_config"

    environment.setenv("CONFIG_DATABASE_NAME", "lab.config")
    with pytest.raises(SettingsError, match="CONFIG_DATABASE_NAME: Not a valid name of a MongoDB database"):
        load_settings(DatabaseSettings)


@pytest.mark.parametrize(
    "name,value,message",
    [
        ("MQTT_HOST", "broker.example:port", "MQTT_HOST: 'broker.example:port' is not a valid hostname"),
        ("NODE_STATUS_INTERVAL", "0", "NODE_STATUS_INTERVAL: Input should be greater than 0"),
        ("NODE_ID", "node-1", "NODE_ID: Input should be a valid UUID"),
    ],
)
def test_invalid_settings_of_the_daemon(environment, name, value, message):
    """The hosts of the broker, the interval of the status and the id of the node are checked."""
    environment.setenv(name, value)

    with pytest.raises(SettingsError, match=message):
        load_settings(MqttSettings, NodeSettings)


def test_the_passwords_of_the_daemon_are_never_shown(environment):
    """The passwords are only passed to the clients, they are not shown in the settings."""
    environment.setenv("CONFIG_DATABASE_HOST", "mongodb://db.example")
    environment.setenv("CONFIG_DATABASE_USER", "kraken")
    environment.setenv("CONFIG_DATABASE_PASSWORD", "hidden-pw")
    environment.setenv("MQTT_CLIENT_USER", "kraken")
    environment.setenv("MQTT_CLIENT_PASSWORD", "hidden-pw")

    database, mqtt = load_settings(DatabaseSettings, MqttSettings)

    assert "hidden-pw" not in repr(database) + repr(mqtt)
    assert database.parameters()["password"] == "hidden-pw"
    assert mqtt.parameters().password == "hidden-pw"


class FakeManager:  # pylint: disable=too-few-public-methods
    """Replaces a manager. Its run() is given by the test."""

    behaviour: Callable[[], Awaitable[Any]] | None = None

    def __init__(self, *_args, **_kwargs):
        pass

    async def run(self):
        """Run the behaviour of the test, or run until cancelled."""
        if self.behaviour is None:
            await asyncio.Event().wait()
        else:
            await self.behaviour()  # pylint: disable=not-callable


def fake_managers(monkeypatch, host_manager_behaviour):
    """Replace the managers of Kraken. The host manager runs `host_manager_behaviour`, the others run until stopped."""

    class FakeHostManager(FakeManager):  # pylint: disable=too-few-public-methods
        """The host manager"""

        behaviour = staticmethod(host_manager_behaviour)

    monkeypatch.setattr(kraken_ethernet, "MqttManager", FakeManager)
    monkeypatch.setattr(kraken_ethernet, "PresenceManager", FakeManager)
    monkeypatch.setattr(kraken_ethernet, "DatabaseManager", FakeManager)
    monkeypatch.setattr(kraken_ethernet, "HostManager", FakeHostManager)
    monkeypatch.setattr(kraken_ethernet, "LOG_PUBLISH_TIMEOUT", 0)  # The fake MQTT manager does not publish the log


@pytest.mark.asyncio
async def test_kraken_stops_on_sigterm(environment, caplog):
    """A SIGTERM, e.g. from docker stop, stops all workers and Kraken exits with 0."""

    async def terminate():
        os.kill(os.getpid(), signal.SIGTERM)  # The signal handler was installed before the workers were started
        await asyncio.Event().wait()

    fake_managers(environment, terminate)
    with caplog.at_level("WARNING"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 0

    assert "Received shutdown request" in caplog.text
    assert "No node is set" in caplog.text


async def fail():
    """A worker that fails"""
    raise RuntimeError("broken")


async def end():
    """A worker that stops on its own"""


async def cancel():
    """A worker that is cancelled"""
    task = asyncio.current_task()
    assert task is not None
    task.cancel()
    await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "behaviour,message",
    [
        (fail, "Worker host manager stopped with an error."),
        (end, "Worker host manager stopped unexpectedly."),
        (cancel, "Worker host manager was cancelled unexpectedly."),
    ],
)
async def test_kraken_exits_with_an_error_if_a_worker_stops(environment, caplog, behaviour, message):
    """A worker must never stop. If one does, the reason is logged and Kraken exits with 1, so that it is restarted."""
    environment.setenv("NODE_ID", "12345678-1234-5678-1234-567812345678")
    fake_managers(environment, behaviour)

    with caplog.at_level("WARNING"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    assert message in caplog.text
    assert f"This is the node with id: {UUID('12345678-1234-5678-1234-567812345678')}" in caplog.text


class MigratedDatabase:
    """Replaces the connection to a config database, that is migrated to another schema right away."""

    database = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc_info):
        return None

    async def watch_schema(self, timeout):
        """The schema changes."""
        raise SchemaChangedError("The config database was migrated.")


@pytest.mark.asyncio
async def test_kraken_exits_without_a_traceback_if_the_schema_changed(environment, caplog):
    """
    A database, that was migrated to another schema, stops the database manager and Kraken exits with 1. This is
    expected, so it is logged once and without a traceback.
    """
    fake_managers(environment, None)
    environment.setattr(kraken_ethernet, "DatabaseManager", managers.DatabaseManager)
    environment.setattr(managers, "MongoDb", lambda **kwargs: MigratedDatabase())
    environment.setattr(managers, "DATABASE_CONTEXTS", set())

    with caplog.at_level("ERROR"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    assert [(record.getMessage(), record.exc_info) for record in caplog.records] == [
        ("The config database was migrated.", None)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hosts,value,insecure,warns",
    [
        ("mqtts://broker.example", None, False, False),  # The certificate is checked by default
        ("mqtts://broker.example", "false", False, False),
        ("broker1.example,mqtts://broker2.example", "true", True, True),
        ("broker1.example,broker2.example", "true", True, False),  # There is no certificate to check
    ],
)
async def test_kraken_warns_if_the_certificates_are_not_checked(  # pylint: disable=too-many-arguments
    environment, caplog, *, hosts, value, insecure, warns
):
    """The check of the certificates of the brokers can be turned off for testing."""
    environment.setenv("MQTT_HOST", hosts)
    if value is not None:
        environment.setenv("MQTT_TLS_INSECURE", value)
    fake_managers(environment, end)

    with caplog.at_level("WARNING"):
        await asyncio.wait_for(Kraken().run(), timeout=5)

    assert read_settings(MqttSettings).parameters().tls_insecure == insecure
    assert ("MQTT_TLS_INSECURE" in caplog.text) == warns


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["CONFIG_DATABASE_HOST", "MQTT_HOST"])
async def test_kraken_exits_with_an_error_if_a_setting_is_missing(environment, caplog, name):
    """A missing setting is logged without a traceback and Kraken exits with 1, it cannot be retried."""
    environment.delenv(name)
    fake_managers(environment, None)

    with caplog.at_level("WARNING"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    errors = [record for record in caplog.records if record.levelno == logging.CRITICAL]
    (error,) = errors
    assert f"{name}: not set" in error.getMessage() and error.exc_info is None


@pytest.mark.asyncio
async def test_kraken_exits_with_an_error_if_a_secret_file_cannot_be_read(environment, caplog, tmp_path):
    """No setting falls back to its default, if its secret file cannot be read, also the level of the log does not."""
    names = list(setting_fields())
    for name in names:
        environment.delenv(name, raising=False)
        environment.setenv(f"{name}_FILE", str(tmp_path / "missing"))
    fake_managers(environment, None)
    basic_config = Mock()
    environment.setattr(kraken_ethernet.logging, "basicConfig", basic_config)

    kraken_ethernet.configure_logging()
    assert basic_config.call_args.kwargs["level"] == logging.INFO
    with caplog.at_level("WARNING"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    (error,) = [record.getMessage() for record in caplog.records if record.levelno == logging.CRITICAL]
    assert [line.split(":")[0].strip() for line in error.splitlines()[1:]] == names


@pytest.mark.asyncio
async def test_kraken_exits_with_an_error_without_a_login_of_the_database(environment, caplog):
    """Without a login, the database refuses every query. Kraken does not start, the missing login is logged."""
    environment.setenv("CONFIG_DATABASE_HOST", "mongodb://db.example")
    fake_managers(environment, None)

    with caplog.at_level("WARNING"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    errors = [record for record in caplog.records if record.levelno == logging.CRITICAL]
    (error,) = errors
    assert "CONFIG_DATABASE_USER and CONFIG_DATABASE_PASSWORD" in error.getMessage() and error.exc_info is None


@pytest.mark.asyncio
async def test_kraken_exits_with_an_error_if_the_node_id_is_invalid(environment, caplog):
    """A NODE_ID that is not a UUID stops Kraken with 1."""
    environment.setenv("NODE_ID", "node-1")
    fake_managers(environment, None)

    with caplog.at_level("CRITICAL"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    assert "Cannot start Kraken. Invalid settings:\n  NODE_ID: Input should be a valid UUID" in caplog.text
    assert "node-1" not in caplog.text  # The values are not logged, as they could be secrets


@pytest.mark.asyncio
async def test_all_invalid_settings_are_reported_at_once(environment, caplog):
    """All missing and invalid settings are logged together, so that they can be fixed at once."""
    environment.delenv("MQTT_HOST")
    environment.setenv("CONFIG_DATABASE_HOST", "db.example")
    environment.setenv("NODE_STATUS_INTERVAL", "often")
    fake_managers(environment, None)

    with caplog.at_level("CRITICAL"):
        assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    (error,) = [record for record in caplog.records if record.levelno == logging.CRITICAL]
    assert [line.split(":")[0].strip() for line in error.getMessage().splitlines()[1:]] == [
        "CONFIG_DATABASE_*",
        "MQTT_HOST",
        "NODE_STATUS_INTERVAL",
    ]
    assert error.exc_info is None


@pytest.mark.asyncio
async def test_errors_while_stopping_the_workers_are_logged(caplog):
    """If a worker fails while it is stopped, the error is logged."""

    async def fails_when_cancelled():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise RuntimeError("cleanup failed") from None

    worker = asyncio.create_task(fails_when_cancelled())
    await asyncio.sleep(0)
    with caplog.at_level("ERROR"):
        await Kraken().shutdown()

    assert worker.done()
    assert "Error while reaping tasks during shutdown" in caplog.text


@pytest.mark.asyncio
async def test_main_returns_the_exit_code(monkeypatch):
    """main() returns the exit code of Kraken. A cancelled Kraken exits with 0."""
    monkeypatch.setattr(Kraken, "run", AsyncMock(return_value=1))
    assert await kraken_ethernet.main() == 1

    monkeypatch.setattr(Kraken, "run", AsyncMock(side_effect=asyncio.CancelledError))
    assert await kraken_ethernet.main() == 0


def test_the_status_of_a_node_without_an_id():
    """Without a node id, there is no status to publish, because the status topic contains the node id."""
    assert Kraken.load_node_status(NodeSettings(id=None)) is None


def test_the_status_of_a_node_defaults_to_its_hostname(environment):
    """Without a label, the node is labeled with its hostname. The address is detected when connecting to the broker."""
    for name in ("NODE_LABEL", "NODE_HOSTNAME", "NODE_ADDRESS"):
        environment.delenv(name, raising=False)
    environment.setattr(kraken_ethernet.socket, "gethostname", lambda: "lab1-pi")
    node_id = UUID("12345678-1234-5678-1234-567812345678")

    status = Kraken.load_node_status(NodeSettings(id=node_id))

    assert status is not None
    assert status.info.model_dump() == {
        "node_id": node_id,
        "label": "lab1-pi",
        "hostname": "lab1-pi",
        "address": None,
        "version": kraken_ethernet.__version__,
        "resolve_hostname": False,
        "in_container": False,
    }


def test_the_address_is_not_detected_in_a_container(environment, caplog):
    """Inside a container, the detected address would be that of the container. It must be configured instead."""
    environment.delenv("NODE_ADDRESS", raising=False)
    environment.setattr(kraken_ethernet, "running_in_container", lambda: True)
    node_id = UUID("12345678-1234-5678-1234-567812345678")

    with caplog.at_level("WARNING"):
        status = Kraken.load_node_status(NodeSettings(id=node_id))
    assert status is not None
    info = status.info
    assert (info.address, info.resolve_hostname, info.in_container) == (None, False, True)
    assert "Set 'NODE_HOSTNAME' or 'NODE_ADDRESS'" in caplog.text

    for name, value in (("NODE_HOSTNAME", "lab1-pi"), ("NODE_ADDRESS", "192.168.1.23")):
        caplog.clear()
        environment.setenv(name, value)
        with caplog.at_level("WARNING"):
            Kraken.load_node_status(NodeSettings(id=node_id))
        assert "NODE_ADDRESS" not in caplog.text


def test_the_status_of_a_node_is_configured_by_the_environment(environment):
    """The label, hostname and address can be configured, e.g. because a container does not know them."""
    environment.setenv("NODE_LABEL", "Lab 1")
    environment.setenv("NODE_HOSTNAME", "lab1-pi")
    environment.setenv("NODE_ADDRESS", "")  # empty means detect it

    status = Kraken.load_node_status(NodeSettings(id=UUID("12345678-1234-5678-1234-567812345678")))

    assert status is not None
    assert (status.info.label, status.info.hostname, status.info.address) == ("Lab 1", "lab1-pi", None)
    assert status.info.resolve_hostname  # the address of a configured hostname is published
    environment.setenv("NODE_ADDRESS", "10.0.0.5")
    status = Kraken.load_node_status(NodeSettings(id=UUID("12345678-1234-5678-1234-567812345678")))
    assert status is not None and status.info.address == "10.0.0.5"


@pytest.mark.asyncio
async def test_the_logs_of_a_node_are_published_while_it_runs(environment):
    """
    The log handler is attached to the root logger while Kraken runs. The debug messages of the MQTT client are not
    published meanwhile.
    """
    environment.setenv("NODE_ID", "12345678-1234-5678-1234-567812345678")
    attached: list[Any] = []
    mqtt_logger = logging.getLogger("mqtt")

    async def check_handler():
        attached.extend(handler for handler in logging.getLogger().handlers if isinstance(handler, NodeLogHandler))
        attached.extend(mqtt_logger.filters)

    fake_managers(environment, check_handler)
    assert await asyncio.wait_for(Kraken().run(), timeout=5) == 1

    assert len(attached) == 2 and attached[1] is not_published_below_info
    assert attached[0] not in logging.getLogger().handlers
    assert not_published_below_info not in mqtt_logger.filters


@pytest.mark.asyncio
async def test_the_reason_of_a_failure_is_published_before_kraken_exits(environment):
    """
    A worker, that fails right after the start, does not stop Kraken, until its error was published. The connection to
    the broker takes a while.
    """
    published: list[str] = []

    async def publish(_topic, payload, **_kwargs):
        published.append(payload)

    class FakeMqttManager(FakeManager):  # pylint: disable=too-few-public-methods
        """Publishes the log of the node, once it is connected"""

        async def run(self):
            (handler,) = (handler for handler in logging.getLogger().handlers if isinstance(handler, NodeLogHandler))
            await asyncio.sleep(0.05)
            await handler.publish(AsyncMock(publish=publish))

    environment.setenv("NODE_ID", "12345678-1234-5678-1234-567812345678")
    fake_managers(environment, fail)
    environment.setattr(kraken_ethernet, "MqttManager", FakeMqttManager)
    environment.setattr(kraken_ethernet, "LOG_PUBLISH_TIMEOUT", 5)
    environment.setattr("node_logs.RESTORE_TIMEOUT", 0.01)

    assert await asyncio.wait_for(Kraken().run(), timeout=10) == 1

    assert any("Worker host manager stopped with an error." in payload for payload in published)


def test_the_details_of_a_node(environment):
    """The load and the sensors of the node are always published. Other details can be added. The interval is
    configurable."""
    environment.setenv("NODE_STATUS_INTERVAL", "30")

    async def provider():
        return {}

    status = Kraken.load_node_status(
        NodeSettings(id=UUID("12345678-1234-5678-1234-567812345678")), details={"extra": provider}
    )

    assert status is not None
    details = status._NodeStatus__details  # type: ignore[attr-defined]  # pylint: disable=protected-access
    assert set(details) == {"statistics/load", "statistics/sensors", "extra"}
    assert status._NodeStatus__interval == 30  # type: ignore[attr-defined]  # pylint: disable=protected-access


@pytest.mark.usefixtures("environment")
def test_the_statistics_of_the_datagrams_are_published():
    """The statistics of the datagrams are published to their own topic along with the other details."""
    statistics = DatagramStatistics()
    status, log_handler = Kraken()._create_node_status(  # pylint: disable=protected-access
        NodeSettings(id=UUID("12345678-1234-5678-1234-567812345678")), statistics
    )

    assert status is not None and log_handler is not None
    # The logs are published again, when a client asks for the status via nodes/announce
    assert status._NodeStatus__announce_handlers == (  # type: ignore[attr-defined]  # pylint: disable=protected-access
        log_handler.republish,
    )
    details = status._NodeStatus__details  # type: ignore[attr-defined]  # pylint: disable=protected-access
    assert set(details) == {"statistics/load", "statistics/sensors", "statistics/datagrams"}
    assert details["statistics/datagrams"].__self__ is statistics


@pytest.mark.asyncio
async def test_only_a_node_with_an_id_publishes_its_hosts_and_devices(monkeypatch):
    """
    The hosts and devices are published below the node id by the presence manager. Without a NODE_ID, there is no node
    status and the presence manager is not started, so nothing is published.
    """
    monkeypatch.setattr(kraken_ethernet, "PresenceManager", FakeManager)
    params = kraken_ethernet.MQTTParams.model_validate({"hosts": "localhost", "username": None, "password": None})
    assert not Kraken._start_presence_manager(None, params)  # pylint: disable=protected-access
    tasks = Kraken._start_presence_manager(Mock(), params)  # pylint: disable=protected-access
    assert len(tasks) == 1 and tasks[0].get_name() == "MQTT presence manager"
    tasks[0].cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
