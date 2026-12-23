"""Unit tests for the sensor manager implementations."""

# The tests intentionally exercise private helpers and asynchronous manager loops.
# pylint: disable=protected-access,redefined-outer-name,too-many-public-methods

import asyncio
import dataclasses
import errno
from datetime import datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, Mock, call
from uuid import UUID, uuid4

import aiomqtt
import pytest
from aiostream import stream
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import ValidationError

import managers
import node_status as node_status_module
from data_types import DataEvent
from database.models import HostBaseModel
from errors import UnknownDriverError
from node_status import NodeInfo, NodeStatus
from sensor_registry import sensor_registry

# The queue between the MQTT producer and its workers
WorkerQueue = asyncio.Queue[tuple[str, dict[str, str | float | int]]]


class FakeMqttClient:
    """Minimal asynchronous MQTT client used by consumer tests."""

    def __init__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs
        self.publish = AsyncMock()
        self.subscribe = AsyncMock()

    async def __aenter__(self):
        """Enter the fake MQTT client context."""
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        """Leave the fake MQTT client context."""
        return None

    @property
    def messages(self):
        """No messages are received, until the connection is closed."""

        async def iterate():
            await asyncio.Event().wait()
            yield  # pylint: disable=unreachable  # This is an async generator

        return iterate()


@pytest.fixture
def broker_params():
    """Return valid MQTT broker parameters."""
    return managers.MQTTParams.model_validate(
        {"hosts": "broker.example:1883", "username": "user", "password": "secret"}
    )


@pytest.fixture
def mqtt_manager(broker_params):
    """Return an MQTT manager with a deterministic node ID."""
    return managers.MqttManager(uuid4(), broker_params, number_of_workers=2)


class TestMQTTParams:
    """Tests for MQTT broker parameter validation."""

    def test_single_host_uses_explicit_port(self):
        """Parse a single host and explicit port."""
        params = managers.MQTTParams.model_validate(
            {"hosts": "broker.example:1234", "username": None, "password": None}
        )

        assert params.hosts == [("broker.example", 1234, False)]

    @pytest.mark.parametrize("host", ["broker.example", "broker.example:0"])
    def test_the_default_port(self, host):
        """Use MQTT's default port when no port or port zero is supplied."""
        params = managers.MQTTParams.model_validate({"hosts": host, "username": None, "password": None})

        assert params.hosts == [("broker.example", 1883, False)]

    def test_multiple_hosts_are_split_and_stripped(self):
        """Parse and trim a comma-separated host list."""
        params = managers.MQTTParams.model_validate(
            {"hosts": " broker1.example:1883,broker2.example:1884 ", "username": None, "password": None}
        )

        assert params.hosts == [("broker1.example", 1883, False), ("broker2.example", 1884, False)]

    @pytest.mark.parametrize("host", ["", "-invalid.example", "host:65536", "host:abc", "host..example"])
    def test_invalid_host_is_rejected(self, host):
        """Reject malformed hostnames and ports."""
        with pytest.raises((ValidationError, ValueError)):
            managers.MQTTParams.model_validate({"hosts": host, "username": None, "password": None})

    @pytest.mark.parametrize(
        "host,expected",
        [
            ("mqtt-broker", ("mqtt-broker", 1883, False)),  # Docker Compose service name
            ("kraken-mqtt-1:1884", ("kraken-mqtt-1", 1884, False)),  # Docker Compose (v2) container name
            ("10.0.0.5:1883", ("10.0.0.5", 1883, False)),
            ("[::1]:1884", ("::1", 1884, False)),
            ("[fd00::1]", ("fd00::1", 1883, False)),
            ("broker.example.", ("broker.example.", 1883, False)),  # fully qualified name with trailing dot
        ],
    )
    def test_container_names_and_ip_addresses_are_accepted(self, host, expected):
        """Accept container names, IPv4 addresses and IPv6 addresses in brackets."""
        assert managers.MQTTParams.model_validate({"hosts": host, "username": None, "password": None}).hosts == [
            expected
        ]

    @pytest.mark.parametrize(
        "host", ["::1", "[::1", "[not-an-ip]:1883", "host:", "host.-example", "a" * 64, "mqtt_broker", "kraken_mqtt_1"]
    )
    def test_malformed_addresses_are_rejected(self, host):
        """Reject bare IPv6 addresses, invalid IPv6 addresses, empty ports and invalid labels."""
        with pytest.raises((ValidationError, ValueError)):
            managers.MQTTParams.model_validate({"hosts": host, "username": None, "password": None})

    def test_maximum_port_is_accepted(self):
        """Accept port 65535."""
        params = managers.MQTTParams.model_validate(
            {"hosts": "broker.example:65535", "username": None, "password": None}
        )

        assert params.hosts == [("broker.example", 65535, False)]

    def test_credentials_can_be_none(self):
        """Allow unauthenticated broker configuration."""
        params = managers.MQTTParams.model_validate({"hosts": "broker.example", "username": None, "password": None})

        assert params.username is None
        assert params.password is None


class TestMqttManager:
    """Tests for MQTT manager behavior."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("node_id", [None, UUID("12345678-1234-5678-1234-567812345678")])
    async def test_client_ids_are_unique_per_instance(self, broker_params, monkeypatch, node_id):
        """Two instances must not share an MQTT client id unless they are configured as the same node."""
        identifiers = []

        def fake_client_factory(**kwargs):
            identifiers.append(kwargs["identifier"])
            raise asyncio.CancelledError  # Stop the consumer after the first connection attempt

        monkeypatch.setattr(managers, "MqttClient", fake_client_factory)
        for _ in range(2):
            manager = managers.MqttManager(node_id, broker_params)
            with pytest.raises(asyncio.CancelledError):
                await manager.consumer(asyncio.Queue(), "worker", reconnect_interval=0)

        if node_id is None:
            assert identifiers[0] != identifiers[1]
        else:
            assert identifiers == [f"Labkraken-{node_id}_worker-worker"] * 2

    def test_calculate_timeout_before_interval_has_elapsed(self, monkeypatch):
        """Return the remaining reconnect delay."""
        loop = Mock()
        loop.time.return_value = 103.0
        monkeypatch.setattr(asyncio, "get_running_loop", Mock(return_value=loop))

        assert managers.MqttManager._calculate_timeout(100.0, 5.0) == 2.0

    def test_calculate_timeout_never_returns_negative(self, monkeypatch):
        """Clamp elapsed reconnect intervals to zero."""
        loop = Mock()
        loop.time.return_value = 110.0
        monkeypatch.setattr(asyncio, "get_running_loop", Mock(return_value=loop))

        assert managers.MqttManager._calculate_timeout(100.0, 5.0) == 0.0

    @pytest.mark.parametrize(
        "error_code,fragment",
        [
            (4, "currently not connected"),
            (7, "connection to MQTT broker"),
            (104, "reset the connection"),
            (111, "Connection refused"),
            (113, "unreachable"),
            (128, "unspecified error"),
            (134, "Invalid username or password"),
            (-2, "Failure in name resolution"),
            (-3, "Temporary failure in name resolution"),
            (-5, "Unknown host name"),
            ("timed out", "timed out"),
            ("[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed", "certificate verify failed"),
            ("Operation timed out", "did not confirm a message in time"),
        ],
    )
    def test_log_mqtt_error_code_logs_known_error(self, mqtt_manager, caplog, error_code, fragment):
        """Log each known MQTT error code as an error, without a traceback."""
        with caplog.at_level("ERROR"):
            mqtt_manager._log_mqtt_error_code("worker", managers.Broker("broker", 1883), error_code, None)

        assert fragment in caplog.text
        assert all(record.exc_info is None for record in caplog.records)

    def test_log_mqtt_error_code_suppresses_repeated_error(self, mqtt_manager, caplog):
        """Do not log the same error code twice in succession."""
        with caplog.at_level("ERROR"):
            mqtt_manager._log_mqtt_error_code("worker", managers.Broker("broker", 1883), 111, 111)

        assert not caplog.records

    def test_log_mqtt_error_code_logs_unknown_error_as_exception(self, mqtt_manager, caplog):
        """Log an unknown MQTT error using the exception logger."""
        with caplog.at_level("ERROR"):
            mqtt_manager._log_mqtt_error_code("worker", managers.Broker("broker", 1883), 999, None)

        assert "MQTT connection error (code: 999)" in caplog.text

    @pytest.mark.asyncio
    async def test_producer_converts_event_to_queue_payload(self, mqtt_manager, monkeypatch):
        """Convert a DataEvent into the MQTT producer queue format."""
        sender = uuid4()
        event = DataEvent(sender, 7, "temperature", 21.5, "degC")

        async def subscribe(topic):
            """Yield one test event."""
            assert topic == "wamp/publish"
            yield event
            await asyncio.sleep(0)

        monkeypatch.setattr(managers.event_bus, "subscribe", subscribe)
        queue: WorkerQueue = asyncio.Queue()

        task = asyncio.create_task(mqtt_manager.producer(queue))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        topic, payload = queue.get_nowait()
        assert topic == "temperature"
        assert payload["uuid"] == str(sender)
        assert payload["sid"] == 7
        assert payload["value"] == 21.5
        assert payload["unit"] == "degC"
        assert isinstance(payload["timestamp"], float)
        statistics = mqtt_manager._MqttManager__statistics
        assert (statistics.received, statistics.queued) == (1, 1)

    @pytest.mark.asyncio
    async def test_producer_drops_malformed_event(self, mqtt_manager, monkeypatch, caplog):
        """Drop events that do not expose the DataEvent attributes."""

        async def subscribe(topic):
            """Yield one malformed event."""
            assert topic == "wamp/publish"
            yield object()
            await asyncio.sleep(0)

        monkeypatch.setattr(managers.event_bus, "subscribe", subscribe)
        queue: WorkerQueue = asyncio.Queue()

        with caplog.at_level("ERROR"):
            task = asyncio.create_task(mqtt_manager.producer(queue))
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert queue.empty()
        assert "Malformed data received" in caplog.text
        statistics = mqtt_manager._MqttManager__statistics
        assert (statistics.received, statistics.dropped, statistics.queued) == (1, 1, 0)

    @pytest.mark.asyncio
    async def test_consumer_publishes_json_payload(self, mqtt_manager, monkeypatch):
        """Publish queued events with QoS 2."""
        clients = []

        def fake_client_factory(**kwargs):
            client = FakeMqttClient(**kwargs)
            clients.append(client)
            return client

        monkeypatch.setattr(managers, "MqttClient", fake_client_factory)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        queue: WorkerQueue = asyncio.Queue()
        payload: dict[str, str | float | int] = {"value": 12.5, "unit": "V"}
        queue.put_nowait(("sensors/test", payload))

        task = asyncio.create_task(mqtt_manager.consumer(queue, "worker", reconnect_interval=0))
        await asyncio.wait_for(queue.join(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        fake_client = clients[0]
        fake_client.publish.assert_awaited_once()
        assert fake_client.publish.await_args == call(
            "sensors/test",
            payload='{"value": 12.5, "unit": "V"}',
            qos=2,
        )
        assert fake_client.kwargs["hostname"] == "broker.example"
        assert fake_client.kwargs["port"] == 1883
        assert mqtt_manager._MqttManager__statistics.published == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "value,encoded",
        [(Decimal("NaN"), "NaN"), (Decimal("Infinity"), "Infinity"), (Decimal("-Infinity"), "-Infinity")],
    )
    async def test_consumer_publishes_non_finite_values(self, mqtt_manager, monkeypatch, value, encoded):
        """Publish overload readings (NaN, +-Infinity) instead of dropping them."""
        fake_client = FakeMqttClient()
        monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: fake_client)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        queue: WorkerQueue = asyncio.Queue()
        queue.put_nowait(("sensors/test", {"value": value, "unit": "V"}))

        task = asyncio.create_task(mqtt_manager.consumer(queue, "worker", reconnect_interval=0))
        await asyncio.wait_for(queue.join(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert fake_client.publish.await_args == call(
            "sensors/test", payload=f'{{"value": {encoded}, "unit": "V"}}', qos=2
        )

    @pytest.mark.asyncio
    async def test_consumer_drops_unserializable_payload(self, mqtt_manager, monkeypatch, caplog):
        """Mark an event done when JSON serialization fails."""
        fake_client = FakeMqttClient()
        monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: fake_client)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        # The payload cannot be serialized, which is not covered by the type of the queue
        real_queue: asyncio.Queue[Any] = asyncio.Queue()
        payload = {
            "timestamp": datetime(2100, 1, 1, 0, 0, 0, 0),
            "uuid": str(UUID("12345678-1234-5678-1234-567812345678")),
            "sid": 0,
            "value": Decimal("NaN"),
            "unit": "Hz",
        }
        real_queue.put_nowait(("sensors/test", payload))

        with caplog.at_level("DEBUG"):
            task = asyncio.create_task(mqtt_manager.consumer(real_queue, "worker", reconnect_interval=0))
            await asyncio.wait_for(real_queue.join(), timeout=1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        fake_client.publish.assert_not_awaited()
        assert "Error while serializing DataEvent" in caplog.text
        assert mqtt_manager._MqttManager__statistics.dropped == 1

    @pytest.mark.asyncio
    async def test_consumer_handles_connection_refused(self, mqtt_manager, monkeypatch, caplog):
        """Handle ConnectionRefusedError and retry the broker."""
        calls = 0

        class RefusingClient:
            """Client that refuses the first connection."""

            async def __aenter__(self):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")
                raise asyncio.CancelledError

            async def __aexit__(self, exc_type, exc, traceback):
                return None

        monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: RefusingClient())
        queue: WorkerQueue = asyncio.Queue()

        with caplog.at_level("ERROR"):
            task = asyncio.create_task(mqtt_manager.consumer(queue, "worker", reconnect_interval=0))
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=1)

        assert "Connection refused" in caplog.text

    @pytest.mark.asyncio
    async def test_cancel_tasks_delegates_to_helper(self, mqtt_manager, monkeypatch):
        """Delegate task cancellation to cancel_all_tasks."""
        cancel = AsyncMock()
        monkeypatch.setattr(managers, "cancel_all_tasks", cancel)
        tasks: set[asyncio.Task[Any]] = {Mock()}

        await mqtt_manager.cancel_tasks(tasks)

        cancel.assert_awaited_once_with(tasks)

    @pytest.mark.asyncio
    async def test_cancel_tasks_logs_shutdown_errors(self, mqtt_manager, monkeypatch, caplog):
        """Log exceptions raised during task cancellation."""

        async def fail(_tasks):
            """Raise a test exception."""
            raise RuntimeError("shutdown failed")

        monkeypatch.setattr(managers, "cancel_all_tasks", fail)
        with caplog.at_level("ERROR"):
            await mqtt_manager.cancel_tasks(set())

        assert "Error during shutdown of the MQTT manager" in caplog.text


class TestDatabaseManager:
    """Tests for database manager lifecycle behavior."""

    def test_initializes_database_driver(self, monkeypatch):
        """Construct MongoDb with the supplied configuration."""
        database = Mock()
        mongo = Mock(return_value=database)
        monkeypatch.setattr(managers, "MongoDb", mongo)

        manager = managers.DatabaseManager(database="lab_config", host="mongodb://localhost")

        mongo.assert_called_once_with(database="lab_config", host="mongodb://localhost")
        assert manager._DatabaseManager__database_driver is database  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_cancel_tasks_delegates_to_helper(self, monkeypatch):
        """Delegate database task cancellation to cancel_all_tasks."""
        database = managers.DatabaseManager(database="sensor_config", host="mongodb://localhost")
        cancel = AsyncMock()
        monkeypatch.setattr(managers, "cancel_all_tasks", cancel)
        tasks: set[asyncio.Task[Any]] = {Mock()}

        await database.cancel_tasks(tasks)

        cancel.assert_awaited_once_with(tasks)

    @pytest.mark.asyncio
    async def test_cancel_tasks_logs_shutdown_errors(self, monkeypatch, caplog):
        """Log database shutdown failures."""
        database = managers.DatabaseManager(database="sensor_config", host="mongodb://localhost")

        async def fail(_tasks):
            """Raise a test exception."""
            raise RuntimeError("shutdown failed")

        monkeypatch.setattr(managers, "cancel_all_tasks", fail)
        with caplog.at_level("ERROR"):
            await database.cancel_tasks(set())

        assert "Error during shutdown of the DatabaseManager" in caplog.text


class TestHostManager:
    """Tests for host configuration and transport creation."""

    @pytest.mark.parametrize(
        "node_id,config,expected",
        [
            (None, {"enabled": True, "node_id": None}, True),
            (uuid4(), {"enabled": True, "node_id": None}, True),
            (None, {"enabled": True, "node_id": uuid4()}, True),
            (uuid4(), {"enabled": False, "node_id": None}, True),  # A disabled host is served, but not connected
        ],
    )
    def test_is_served(self, node_id, config, expected):
        """A host is served if it is assigned to this node, enabled or not."""
        assert managers.HostManager._is_served(node_id, config) is expected

    def test_is_served_accepts_default_node_id(self):
        """A host saved without a node id gets the nil UUID from the model and is served by every node."""
        default_node_id = HostBaseModel.model_construct().node_id

        assert managers.HostManager._is_served(uuid4(), {"enabled": True, "node_id": default_node_id})

    def test_is_served_rejects_different_node(self):
        """Reject a configuration assigned to another node."""
        assert not managers.HostManager._is_served(uuid4(), {"enabled": True, "node_id": uuid4()})

    def test_is_served_rejects_none(self):
        """Reject a missing configuration."""
        assert not managers.HostManager._is_served(uuid4(), None)

    def test_create_transport_returns_none_for_none(self):
        """Return no transport for an absent configuration."""
        assert managers.HostManager._create_transport(None) is None

    def test_create_transport_delegates_to_factory(self, monkeypatch):
        """Create a transport through the global factory."""
        transport = Mock()
        factory = Mock()
        factory.get.return_value = transport
        monkeypatch.setattr(managers, "transport_factory", factory)
        config = {"driver": "test", "port": 1234}

        assert managers.HostManager._create_transport(config) is transport
        factory.get.assert_called_once_with(**config)

    def test_create_transport_handles_unknown_driver(self, monkeypatch, caplog):
        """Return None and warn when the transport driver is unknown."""
        factory = Mock()
        factory.get.side_effect = UnknownDriverError("unknown")
        monkeypatch.setattr(managers, "transport_factory", factory)
        config = {"driver": "unknown"}

        with caplog.at_level("WARNING"):
            assert managers.HostManager._create_transport(config) is None

        assert "No driver available for transport 'unknown'" in caplog.text

    def test_create_transport_handles_driver_exception(self, monkeypatch, caplog):
        """Return None and log unexpected transport construction errors."""
        factory = Mock()
        factory.get.side_effect = RuntimeError("broken")
        monkeypatch.setattr(managers, "transport_factory", factory)
        config = {"driver": "broken"}

        with caplog.at_level("ERROR"):
            assert managers.HostManager._create_transport(config) is None

        assert "Error while creating transport 'broken'" in caplog.text

    def test_host_manager_stores_node_id(self):
        """Store the configured node UUID."""
        node_id = UUID("12345678-1234-5678-1234-567812345678")
        manager = managers.HostManager(node_id)

        assert manager._HostManager__node_id == node_id  # type: ignore[attr-defined]
        assert manager._HostManager__topic == "db_autodiscovery_sensors"  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_stream_transport_restarts_after_unexpected_error(self, caplog):
        """An unexpected error restarts only the failing transport instead of ending the stream."""
        attempts = 0

        class FlakyTransport:  # pylint: disable=too-few-public-methods
            """A transport that fails with an error the transports do not retry, then delivers data."""

            label = "flaky host"
            uuid = uuid4()

            def stream_data(self):
                """Fail on the first call, then yield one value."""

                async def generator():
                    nonlocal attempts
                    attempts += 1
                    if attempts == 1:
                        raise asyncio.LimitOverrunError("too much data without a separator", 0)
                    yield "data"

                return generator()

        with caplog.at_level("ERROR"):
            result = await asyncio.wait_for(
                managers.HostManager._stream_transport(FlakyTransport(), restart_interval=0)[:1], timeout=1
            )

        assert result == "data"
        assert attempts == 2
        assert "Unexpected error while streaming data from flaky host" in caplog.text


class TestMqttConsumerReconnects:
    """The MQTT worker reconnects after errors and does not lose the event it was publishing."""

    @pytest.mark.asyncio
    async def test_consumer_recovers_from_connection_errors(self, mqtt_manager, monkeypatch, caplog):
        """Every kind of connection error is logged, then the worker reconnects. The pending event is published."""
        lost_connection = FakeMqttClient()
        lost_connection.publish.side_effect = aiomqtt.MqttError("Disconnected during message iteration")
        not_confirmed = FakeMqttClient()  # The broker does not confirm the message in time
        not_confirmed.publish.side_effect = aiomqtt.MqttError("Operation timed out")
        working_connection = FakeMqttClient()
        attempts = iter(
            [
                aiomqtt.MqttCodeError(ReasonCode(PacketTypes.CONNACK, identifier=134)),  # bad credentials
                aiomqtt.MqttCodeError(128),  # unspecified error, given as int
                ConnectionRefusedError(),
                aiomqtt.MqttError("[Errno -2] Name or service not known"),
                aiomqtt.MqttError("timed out"),
                RuntimeError("bug"),
                lost_connection,  # fails while publishing, so the event must be published again
                not_confirmed,  # likewise
                working_connection,
            ]
        )

        def connect(**_kwargs):
            attempt = next(attempts)
            if isinstance(attempt, Exception):
                raise attempt
            return attempt

        monkeypatch.setattr(managers, "MqttClient", connect)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        queue: WorkerQueue = asyncio.Queue()
        queue.put_nowait(("sensors/test", {"value": 1}))

        with caplog.at_level("INFO"):
            task = asyncio.create_task(mqtt_manager.consumer(queue, "worker", reconnect_interval=5))
            await asyncio.wait_for(queue.join(), timeout=1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        working_connection.publish.assert_awaited_once_with("sensors/test", payload='{"value": 1}', qos=2)
        for message in (
            "Invalid username or password",
            "raised an unspecified error (128)",
            "Connection refused",
            "Failure in name resolution",
            "timed out",
            "did not confirm a message in time",
            "Error while publishing data to MQTT broker",
            "due to rate limiting",
        ):
            assert message in caplog.text
        # Only the unexpected error is logged with a traceback
        assert [record.getMessage() for record in caplog.records if record.exc_info] == [
            "Worker (worker): Error while publishing data to MQTT broker (broker.example:1883). Reconnecting."
        ]

    @pytest.mark.asyncio
    async def test_consumer_without_brokers_ends(self):
        """Without any broker, there is nothing to connect to."""
        manager = managers.MqttManager(
            None, managers.MQTTParams.model_construct(hosts=[], username=None, password=None)
        )
        await asyncio.wait_for(manager.consumer(asyncio.Queue(), "worker"), timeout=1)


@pytest.mark.asyncio
async def test_mqtt_manager_publishes_the_data_of_the_event_bus(broker_params, monkeypatch):
    """Data events published on the event bus are sent to the broker."""
    client = FakeMqttClient()
    monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: client)
    manager = managers.MqttManager(uuid4(), broker_params, number_of_workers=1)
    sender = UUID("12345678-1234-5678-1234-567812345678")

    task = asyncio.create_task(manager.run())
    for _ in range(10):  # let the producer subscribe to the event bus
        await asyncio.sleep(0)
    managers.event_bus.publish("wamp/publish", DataEvent(sender=sender, sid=0, topic="sensors/t", value=1, unit="K"))
    for _ in range(100):
        if client.publish.await_count:
            break
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client.publish.await_args is not None
    topic, payload = client.publish.await_args.args[0], client.publish.await_args.kwargs["payload"]
    assert topic == "sensors/t"
    assert '"uuid": "12345678-1234-5678-1234-567812345678"' in payload and '"value": 1' in payload


class FakeDatabase:
    """Replaces the MongoDb connection of the DatabaseManager."""

    database = "config database"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc_info):
        return None

    async def watch_schema(self, timeout):  # pylint: disable=unused-argument
        """The schema does not change."""
        await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_database_manager_restarts_the_workers_after_an_error(monkeypatch, caplog):
    """An error of a database worker is logged and all workers are restarted."""
    runs = []

    class Context:
        """A database context whose worker fails on the first run."""

        def __init__(self, database):
            assert database == "config database"  # The contexts read the database of the connection

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc_info):
            return None

        async def monitor_changes(self, timeout):
            """Fail on the first run, then run until cancelled."""
            runs.append(timeout)
            if len(runs) == 1:
                raise RuntimeError("database worker failed")
            await asyncio.Event().wait()

    monkeypatch.setattr(managers, "MongoDb", lambda **kwargs: FakeDatabase())
    monkeypatch.setattr(managers, "DATABASE_CONTEXTS", {Context})
    real_sleep = asyncio.sleep
    monkeypatch.setattr(managers.asyncio, "sleep", AsyncMock())
    manager = managers.DatabaseManager(database="sensor_config", host="mongodb://localhost")

    with caplog.at_level("ERROR"):
        task = asyncio.create_task(manager.run())
        for _ in range(100):
            if len(runs) == 2:
                break
            await real_sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert runs == [5, 5]
    assert "Error while processing database." in caplog.text


@pytest.mark.asyncio
async def test_host_manager_streams_the_data_of_the_hosts(monkeypatch):
    """
    The host manager creates the transports of the hosts in the database, publishes their data, stops a host when its
    config is removed and starts hosts added later.
    """
    first_host, second_host = uuid4(), uuid4()
    configs = {
        host: {"driver": "fake", "enabled": True, "node_id": None, "uuid": host} for host in (first_host, second_host)
    }

    class FakeTransport:  # pylint: disable=too-few-public-methods
        """A transport that sends its uuid, then waits until it is stopped."""

        def __init__(self, uuid, **_kwargs):
            self.uuid = uuid
            self.label = str(uuid)

        def stream_data(self):
            """Send the uuid, then wait."""

            async def generate():
                yield self.uuid
                await asyncio.Event().wait()

            return generate()

    async def get_hosts():
        yield first_host

    async def get_config(uuid):
        return configs[uuid]

    monkeypatch.setattr(managers, "transport_factory", Mock(get=FakeTransport))
    managers.event_bus.register("db_autodiscovery_sensors/get", get_hosts)
    managers.event_bus.register("db_autodiscovery_sensors/get_config", get_config)
    data = managers.event_bus.subscribe("wamp/publish")
    try:
        task = asyncio.create_task(managers.HostManager(node_id=None).run())
        assert await asyncio.wait_for(anext(data), timeout=1) == first_host
        # The host is served by this node
        assert [host.uuid for host in sensor_registry.hosts] == [first_host]

        managers.event_bus.publish(f"nodes/by_uuid/{first_host}/update", None)  # host removed from the database
        managers.event_bus.publish("db_autodiscovery_sensors/add_host", second_host)  # host added to the database
        assert await asyncio.wait_for(anext(data), timeout=1) == second_host
        assert [host.uuid for host in sensor_registry.hosts] == [second_host]

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        await data.aclose()
        managers.event_bus.unregister("db_autodiscovery_sensors/get")
        managers.event_bus.unregister("db_autodiscovery_sensors/get_config")


@pytest.mark.asyncio
async def test_the_host_manager_announces_the_state_of_the_hosts(monkeypatch):
    """
    A host assigned to this node is announced when it is served, again when its transport connects or its config
    changes, and released when it is no longer served by this node. A disabled host is announced as disabled.
    """
    node_id, host = uuid4(), uuid4()
    config = {"driver": "fake", "enabled": True, "node_id": node_id, "uuid": host, "label": "Lab"}

    class FakeTransport:  # pylint: disable=too-few-public-methods
        """A transport that connects, then waits until it is stopped."""

        def __init__(self, uuid, label, **_kwargs):
            self.uuid = uuid
            self.label = label
            self.uri = "192.0.2.1:4223"

        @staticmethod
        def driver():
            """The driver of the transport"""
            return "fake"

        def stream_data(self):
            """Connect, then wait. Disconnect when stopped."""

            async def generate():
                sensor_registry.set_host_connected(self.uuid, True)
                try:
                    await asyncio.Event().wait()
                    yield  # pragma: no cover  # Never reached, but makes this a generator
                finally:
                    sensor_registry.set_host_connected(self.uuid, False)

            return generate()

    async def get_hosts():
        yield host

    async def get_config(_uuid):
        return config

    monkeypatch.setattr(managers, "transport_factory", Mock(get=FakeTransport))
    managers.event_bus.register("db_autodiscovery_sensors/get", get_hosts)
    managers.event_bus.register("db_autodiscovery_sensors/get_config", get_config)
    presence = managers.event_bus.subscribe(managers.PRESENCE_EVENT_TOPIC)
    task = asyncio.create_task(managers.HostManager(node_id=node_id).run())

    received: list = []

    async def next_events(count):
        """The next events without the time of the state"""
        events = [await asyncio.wait_for(anext(presence), timeout=1) for _ in range(count)]
        received.extend(events)
        return [dataclasses.replace(event, started=0.0) if hasattr(event, "started") else event for event in events]

    def state(enabled=True, connected=False, label="Lab"):
        return managers.HostStateEvent(
            host_uuid=host,
            driver="fake",
            label=label,
            address="192.0.2.1:4223",
            enabled=enabled,
            connected=connected,
            started=0.0,
        )

    released = managers.HostReleasedEvent(host_uuid=host)
    try:
        # Served, then connected
        assert await next_events(2) == [state(), state(connected=True)]
        assert sensor_registry.counts()["unconnected"] == 0
        # The label changed: The old transport disconnects and is released, before the new one is served
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", config | {"label": "New lab"})
        assert await next_events(4) == [
            state(connected=False),
            released,
            state(label="New lab"),
            state(label="New lab", connected=True),
        ]
        # The start of the host is kept, while it connects and disconnects, and reset, when it is served again
        assert received[0].started == received[1].started == received[2].started
        assert received[4].started == received[5].started >= received[0].started
        # Disabled: The host is still served, but not connected. It does not count as unconnected.
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", config | {"enabled": False})
        assert await next_events(3) == [state(label="New lab", connected=False), released, state(enabled=False)]
        assert sensor_registry.counts()["unconnected"] == 0
        # Enabled again, the transport cannot connect yet: it counts as unconnected
        monkeypatch.setattr(FakeTransport, "stream_data", lambda self: stream.never())
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", config)
        assert await next_events(2) == [released, state()]
        assert sensor_registry.counts()["unconnected"] == 1
        # Assigned to another node: released
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", config | {"node_id": uuid4()})
        assert await next_events(1) == [released]
        assert not sensor_registry.hosts
        # Assigned to this node again, then deleted from the database
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", config)
        assert await next_events(1) == [state()]
        managers.event_bus.publish(f"nodes/by_uuid/{host}/update", None)
        assert await next_events(1) == [released]
        assert not sensor_registry.hosts
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await presence.aclose()
        managers.event_bus.unregister("db_autodiscovery_sensors/get")
        managers.event_bus.unregister("db_autodiscovery_sensors/get_config")


class TestMqttStatusWorker:
    """The status of the node is published using its own connection with a last will."""

    @staticmethod
    def node_status(in_container=False):
        """The status of a node."""
        info = NodeInfo(
            node_id=UUID("a4777632-3de5-4682-a0a7-3f86d879c74d"),
            label="Lab 1",
            hostname="lab1-pi",
            address=None,
            version="5.1.0",
            in_container=in_container,
        )
        return NodeStatus(info)

    @pytest.mark.asyncio
    async def test_the_status_is_published_after_reconnecting(self, broker_params, monkeypatch, caplog):
        """Connection errors are logged, then the worker reconnects and publishes the status with a last will."""
        working_connection = FakeMqttClient()
        attempts = iter(
            [
                aiomqtt.MqttCodeError(ReasonCode(PacketTypes.CONNACK, identifier=134)),  # bad credentials
                RuntimeError("bug"),
                aiomqtt.MqttError("Disconnected during message iteration"),  # the connection was lost
                working_connection,
            ]
        )
        connections = []

        def connect(**kwargs):
            connections.append(kwargs)
            attempt = next(attempts)
            if isinstance(attempt, Exception):
                raise attempt
            return attempt

        monkeypatch.setattr(managers, "MqttClient", connect)
        monkeypatch.setattr(node_status_module, "local_address", AsyncMock(return_value="192.168.1.23"))
        manager = managers.MqttManager(uuid4(), broker_params, number_of_workers=1)

        with caplog.at_level("INFO"):
            task = asyncio.create_task(manager.status_worker(self.node_status(), reconnect_interval=0))
            for _ in range(100):
                if working_connection.publish.await_count >= 2:  # the info and that the node is online
                    break
                await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert "Invalid username or password" in caplog.text
        assert "Error while publishing the node status to MQTT broker" in caplog.text
        assert "The connection to MQTT broker (broker.example:1883) was lost" in caplog.text
        assert "Publishing the status of node 'Lab 1'" in caplog.text
        assert connections[-1]["identifier"].endswith("_status")
        will = connections[-1]["will"]
        assert (will.topic, will.payload, will.retain) == (
            "nodes/a4777632-3de5-4682-a0a7-3f86d879c74d/online",
            "false",
            True,
        )
        published = [(call.args[0], call.kwargs["payload"]) for call in working_connection.publish.await_args_list]
        assert published[0][0] == "nodes/a4777632-3de5-4682-a0a7-3f86d879c74d/info"
        assert '"address": "192.168.1.23"' in published[0][1]
        assert published[1] == ("nodes/a4777632-3de5-4682-a0a7-3f86d879c74d/online", "true")
        # The node said goodbye
        assert published[-1] == ("nodes/a4777632-3de5-4682-a0a7-3f86d879c74d/online", "false")

    @pytest.mark.asyncio
    async def test_the_manager_publishes_the_status_of_the_node(self, broker_params, monkeypatch):
        """
        The status worker is started by the manager, if the node has a status. Inside a container, the address is not
        detected.
        """
        client = FakeMqttClient()
        monkeypatch.setattr(managers, "MqttClient", lambda **kwargs: client)
        detect = AsyncMock(return_value="172.17.0.2")
        monkeypatch.setattr(node_status_module, "local_address", detect)
        node_status = self.node_status(in_container=True)
        manager = managers.MqttManager(uuid4(), broker_params, number_of_workers=1, node_status=node_status)

        task = asyncio.create_task(manager.run())
        for _ in range(100):
            if client.publish.await_count:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert client.publish.await_args_list[0].args[0] == "nodes/a4777632-3de5-4682-a0a7-3f86d879c74d/info"
        assert '"address": null' in client.publish.await_args_list[0].kwargs["payload"]
        detect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_status_worker_without_brokers_ends(self):
        """Without any broker, there is nothing to connect to."""
        manager = managers.MqttManager(
            None, managers.MQTTParams.model_construct(hosts=[], username=None, password=None)
        )
        await asyncio.wait_for(manager.status_worker(self.node_status()), timeout=1)
