"""Tests for the last log entries of the Kraken node, that are published to the MQTT broker per log level."""

# pylint: disable=protected-access

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
import simplejson as json

import node_logs
from node_logs import (
    CRITICAL,
    DEBUG,
    ERROR,
    INFO,
    NOT_PUBLISHED,
    WARNING,
    NodeLogHandler,
    level_kind,
    not_published_below_info,
)

NODE_ID = UUID("a4777632-3de5-4682-a0a7-3f86d879c74d")
ERROR_TOPIC = f"nodes/{NODE_ID}/logs/error"
WARNING_TOPIC = f"nodes/{NODE_ID}/logs/warning"
KINDS = (CRITICAL, DEBUG, ERROR, INFO, WARNING)  # sorted like the topics
TOPICS = [f"nodes/{NODE_ID}/logs/{kind}" for kind in KINDS]


@pytest.fixture(name="handler")
def handler_fixture(monkeypatch):
    """A log handler attached to its own logger. It publishes changes without delay."""
    monkeypatch.setattr(node_logs, "MIN_PUBLISH_INTERVAL", 0)
    handler = NodeLogHandler(NODE_ID)
    logger = logging.getLogger("test_node_logs")
    logger.propagate = False
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)
    yield handler
    logger.removeHandler(handler)


def message(topic, payload):
    """An MQTT message received from the broker"""
    return SimpleNamespace(topic=SimpleNamespace(value=topic), payload=payload)


class FakeClient:
    """
    A client connected to a broker, that has the given retained messages. They are passed to the message handler after
    the first subscription, like the status of the node does with the messages it receives.
    """

    def __init__(self, handler, retained=()):
        self.retained = list(retained)
        self.subscribe = AsyncMock(side_effect=self.deliver_retained)
        self.unsubscribe = AsyncMock()
        self.published = []
        self.publish_event = asyncio.Event()
        self.__handler = handler

    async def deliver_retained(self, _topic, qos):
        """Deliver the retained messages after subscribing"""
        assert qos == 1
        retained, self.retained = self.retained, []
        for retained_message in retained:
            asyncio.get_running_loop().call_soon(self.__handler.handle_message, retained_message)

    async def publish(self, topic, payload, qos, retain):
        """Record a message"""
        assert (qos, retain) == (1, True)
        self.published.append((topic, json.loads(payload)))
        self.publish_event.set()

    async def wait_for_messages(self, count):
        """Wait until count messages have been published"""
        while len(self.published) < count:
            self.publish_event.clear()
            await asyncio.wait_for(self.publish_event.wait(), timeout=1)


def lists(handler):
    """The lists of all levels, as published"""
    return sorted((handler.topic(kind), handler.entries(kind)) for kind in KINDS)


def test_each_level_has_its_own_list(handler):
    """Every level is kept in its own list. Each entry names its level, so that all levels can be read via logs/#."""
    logger = logging.getLogger("test_node_logs")
    logger.debug("debug")
    logger.info("info")
    logger.warning("a %s", "warning")
    logger.error("an error")
    logger.critical("a critical error")
    logger.log(25, "a custom level between info and warning")
    handler.emit(logging.LogRecord("test_node_logs", 5, __file__, 1, "below debug", (), None))
    logger.warning("the start-up banner", extra=NOT_PUBLISHED)

    assert {kind: [(entry["level"], entry["message"]) for entry in handler.entries(kind)] for kind in KINDS} == {
        CRITICAL: [("CRITICAL", "a critical error")],
        ERROR: [("ERROR", "an error")],
        WARNING: [("WARNING", "a warning")],
        INFO: [("INFO", "info"), ("Level 25", "a custom level between info and warning")],
        DEBUG: [("DEBUG", "debug"), ("Level 5", "below debug")],
    }
    entry = handler.entries(ERROR)[0]
    assert entry["logger"] == "test_node_logs" and entry["exception"] is None and entry["timestamp"] > 0
    assert (handler.topic(ERROR), handler.topic(WARNING)) == (ERROR_TOPIC, WARNING_TOPIC)
    assert [level_kind(level) for level in (60, 50, 45, 40, 30, 20, 10, 0)] == [
        CRITICAL,
        CRITICAL,
        ERROR,
        ERROR,
        WARNING,
        INFO,
        DEBUG,
        DEBUG,
    ]


def test_the_debug_messages_of_a_filtered_logger_are_not_published(handler):
    """
    The filter added to the logger of the MQTT client marks its debug messages as not published. They are still logged.
    Its warnings are published.
    """
    logger = logging.getLogger("test_node_logs.mqtt")
    logger.addFilter(not_published_below_info)
    try:
        logger.debug("Sending PUBLISH")
        logger.warning("Message queue is full")
    finally:
        logger.removeFilter(not_published_below_info)
    logger.debug("Another debug message")

    assert [entry["message"] for entry in handler.entries(DEBUG)] == ["Another debug message"]
    assert [entry["message"] for entry in handler.entries(WARNING)] == ["Message queue is full"]


def test_only_the_last_entries_are_kept(handler):
    """Only the last five entries are kept per list."""
    logger = logging.getLogger("test_node_logs")
    for i in range(7):
        logger.error("error %i", i)

    assert [entry["message"] for entry in handler.entries(ERROR)] == [f"error {i}" for i in range(2, 7)]


def test_long_messages_and_exceptions_are_shortened(handler):
    """Long messages are cut. The end of a traceback is kept, because it names the error."""
    logger = logging.getLogger("test_node_logs")
    try:
        raise ValueError("x" * 5000)
    except ValueError:
        logger.exception("y" * 2000)

    entry = handler.entries(ERROR)[0]
    assert len(entry["message"]) == node_logs.MAX_MESSAGE_LENGTH and entry["message"].startswith("…")
    assert len(entry["exception"]) == node_logs.MAX_EXCEPTION_LENGTH and entry["exception"].endswith("x")


def test_a_broken_log_record_is_handled_by_logging(handler, monkeypatch):
    """A record that cannot be formatted is reported by the logging module and not stored."""
    handle_error: list[logging.LogRecord] = []
    monkeypatch.setattr(handler, "handleError", handle_error.append)
    record = logging.LogRecord("test_node_logs", logging.ERROR, __file__, 1, "%i", ("not a number",), None)
    handler.emit(record)

    assert handler.entries(ERROR) == [] and len(handle_error) == 1


def test_lists_from_before_a_restart_are_merged(handler, caplog):
    """The entries stored by the broker are older and merged with the new ones. Invalid lists are ignored."""
    logging.getLogger("test_node_logs").error("new")
    old = [{"timestamp": i, "level": "ERROR", "message": f"old {i}"} for i in range(5)]

    handler.restore(ERROR, json.dumps(old))
    with caplog.at_level("INFO"):
        handler.restore(WARNING, b"not json")
        handler.restore(WARNING, b'{"timestamp": 1}')
        handler.restore(WARNING, b'[{"message": "no timestamp"}]')

    assert [entry["message"] for entry in handler.entries(ERROR)] == ["old 1", "old 2", "old 3", "old 4", "new"]
    assert handler.entries(WARNING) == []
    assert caplog.text.count("Ignoring the invalid list of warning") == 3


@pytest.mark.parametrize(
    "payload",
    [b"[" * 100_000, b'[{"timestamp": 1e999}]', b'[{"timestamp": 1, "message": [1e999]}]'],
    ids=["nested too deeply", "infinite timestamp", "infinite number"],
)
@pytest.mark.asyncio
async def test_a_list_that_cannot_be_published_again_is_not_restored(handler, monkeypatch, payload):
    """
    Any client of the broker can write the lists. One, that cannot be read or encoded again, must neither stop the
    receiver of the messages nor the publisher of the lists.
    """
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)
    logging.getLogger("test_node_logs").error("new error")

    handler.restore(ERROR, payload)

    client = FakeClient(handler)
    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher
    assert [entry["message"] for entry in handler.entries(ERROR)] == ["new error"]


@pytest.mark.asyncio
async def test_the_lists_are_restored_and_published(handler, monkeypatch):
    """
    When connected for the first time, the lists are read from the broker, then published. New entries are published
    when they are logged. After reconnecting, the lists are published again, but not restored.
    """
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)  # The broker has no lists of the other levels
    logger = logging.getLogger("test_node_logs")
    logger.error("new error")
    client = FakeClient(
        handler,
        [
            message("nodes/other/topic", b"[]"),
            message(ERROR_TOPIC, json.dumps([{"timestamp": 1, "level": "ERROR", "message": "old error"}])),
            message(ERROR_TOPIC, b"[]"),  # the same topic again is ignored
            message(WARNING_TOPIC, b""),  # a deleted list
        ],
    )

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))
    assert sorted(client.published) == lists(handler)
    assert [entry["message"] for entry in handler.entries(ERROR)] == ["old error", "new error"]
    # The lists of all levels are read, then nothing is subscribed anymore
    assert client.subscribe.await_count == len(KINDS) and client.unsubscribe.await_count == len(KINDS)
    handler.handle_message(message(ERROR_TOPIC, b"[]"))  # messages after the restore are ignored
    assert len(handler.entries(ERROR)) == 2

    logger.warning("new warning")
    await client.wait_for_messages(len(KINDS) + 1)
    assert client.published[-1][0] == WARNING_TOPIC
    assert [entry["message"] for entry in client.published[-1][1]] == ["new warning"]
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    reconnected = FakeClient(handler)
    publisher = asyncio.create_task(handler.publish(reconnected))
    await reconnected.wait_for_messages(len(KINDS))
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher
    reconnected.subscribe.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_restore_ends_when_all_lists_are_received(handler, monkeypatch):
    """If the broker has all lists stored, the node does not wait for the timeout."""
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 60)
    client = FakeClient(handler, [message(topic, b"[]") for topic in TOPICS])

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))  # times out after 1 s, if the restore waits for the timeout
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    assert client.published == [(topic, []) for topic in TOPICS]


@pytest.mark.asyncio
async def test_the_restore_does_not_wait_forever(handler, monkeypatch):
    """If the broker has no list stored, the node does not wait for it."""
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)
    client = FakeClient(handler)

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    assert client.published == [(topic, []) for topic in TOPICS]


def test_entries_logged_after_the_event_loop_closed_are_kept(handler):
    """Logging still works if the event loop of the publisher is closed, e.g. while shutting down."""
    loop = asyncio.new_event_loop()
    loop.close()
    handler._NodeLogHandler__loop = loop
    handler._NodeLogHandler__wakeup = asyncio.Event()

    logging.getLogger("test_node_logs").error("late error")

    assert [entry["message"] for entry in handler.entries(ERROR)] == ["late error"]


@pytest.mark.asyncio
async def test_the_lists_are_published_again_on_request(handler, monkeypatch):
    """
    When a client asks for it via nodes/announce, all lists are published again, even if they did not change. Before the
    publisher runs, there is nothing to publish.
    """
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)
    handler.republish()  # The publisher is not running yet
    logging.getLogger("test_node_logs").error("an error")
    client = FakeClient(handler)

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))
    handler.republish()
    await client.wait_for_messages(2 * len(KINDS))
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    first, again = client.published[: len(KINDS)], client.published[len(KINDS) :]
    assert sorted(again) == sorted(first) == lists(handler)


@pytest.mark.asyncio
async def test_the_entries_are_published_before_the_wait_ends(handler, monkeypatch):
    """
    After waiting, the broker has received all entries logged before. The wait also ends, if there is nothing to publish
    or no connection to the broker.
    """
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)
    await asyncio.wait_for(handler.wait_until_published(0.01), timeout=1)  # The publisher is not running yet
    client = FakeClient(handler)
    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(len(KINDS))

    logging.getLogger("test_node_logs").error("the last error")
    await handler.wait_until_published(5)
    topic, entries = client.published[-1]
    assert (topic, entries[-1]["message"]) == (ERROR_TOPIC, "the last error")

    await asyncio.wait_for(handler.wait_until_published(5), timeout=1)
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher
