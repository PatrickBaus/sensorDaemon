"""Tests for the last warnings and errors of the Kraken node, that are published to the MQTT broker."""

# pylint: disable=protected-access

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
import simplejson as json

import node_logs
from node_logs import ERRORS, NOT_PUBLISHED, WARNINGS, NodeLogHandler

NODE_ID = UUID("a4777632-3de5-4682-a0a7-3f86d879c74d")
ERRORS_TOPIC = f"nodes/{NODE_ID}/logs/errors"
WARNINGS_TOPIC = f"nodes/{NODE_ID}/logs/warnings"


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


def test_warnings_and_errors_are_kept_separately(handler):
    """Warnings go to the warnings, errors and critical errors to the errors. Other levels are ignored."""
    logger = logging.getLogger("test_node_logs")
    logger.info("info")
    logger.warning("a %s", "warning")
    logger.error("an error")
    logger.critical("a critical error")
    logger.warning("the start-up banner", extra=NOT_PUBLISHED)

    assert [entry["message"] for entry in handler.entries(WARNINGS)] == ["a warning"]
    assert [(entry["level"], entry["message"]) for entry in handler.entries(ERRORS)] == [
        ("ERROR", "an error"),
        ("CRITICAL", "a critical error"),
    ]
    entry = handler.entries(ERRORS)[0]
    assert entry["logger"] == "test_node_logs" and entry["exception"] is None and entry["timestamp"] > 0
    assert (handler.topic(ERRORS), handler.topic(WARNINGS)) == (ERRORS_TOPIC, WARNINGS_TOPIC)


def test_only_the_last_entries_are_kept(handler):
    """Only the last five entries are kept per list."""
    logger = logging.getLogger("test_node_logs")
    for i in range(7):
        logger.error("error %i", i)

    assert [entry["message"] for entry in handler.entries(ERRORS)] == [f"error {i}" for i in range(2, 7)]


def test_long_messages_and_exceptions_are_shortened(handler):
    """Long messages are cut. The end of a traceback is kept, because it names the error."""
    logger = logging.getLogger("test_node_logs")
    try:
        raise ValueError("x" * 5000)
    except ValueError:
        logger.exception("y" * 2000)

    entry = handler.entries(ERRORS)[0]
    assert len(entry["message"]) == node_logs.MAX_MESSAGE_LENGTH and entry["message"].startswith("…")
    assert len(entry["exception"]) == node_logs.MAX_EXCEPTION_LENGTH and entry["exception"].endswith("x")


def test_a_broken_log_record_is_handled_by_logging(handler, monkeypatch):
    """A record that cannot be formatted is reported by the logging module and not stored."""
    handle_error = []
    monkeypatch.setattr(handler, "handleError", handle_error.append)
    record = logging.LogRecord("test_node_logs", logging.ERROR, __file__, 1, "%i", ("not a number",), None)
    handler.emit(record)

    assert handler.entries(ERRORS) == [] and len(handle_error) == 1


def test_lists_from_before_a_restart_are_merged(handler, caplog):
    """The entries stored by the broker are older and merged with the new ones. Invalid lists are ignored."""
    logging.getLogger("test_node_logs").error("new")
    old = [{"timestamp": i, "message": f"old {i}"} for i in range(5)]

    handler.restore(ERRORS, json.dumps(old))
    with caplog.at_level("INFO"):
        handler.restore(WARNINGS, b"not json")
        handler.restore(WARNINGS, b'{"timestamp": 1}')
        handler.restore(WARNINGS, b'[{"message": "no timestamp"}]')

    assert [entry["message"] for entry in handler.entries(ERRORS)] == ["old 1", "old 2", "old 3", "old 4", "new"]
    assert handler.entries(WARNINGS) == []
    assert caplog.text.count("Ignoring the invalid list of warnings") == 3


@pytest.mark.asyncio
async def test_the_lists_are_restored_and_published(handler):
    """
    When connected for the first time, the lists are read from the broker, then published. New entries are published
    when they are logged. After reconnecting, the lists are published again, but not restored.
    """
    logger = logging.getLogger("test_node_logs")
    logger.error("new error")
    client = FakeClient(
        handler,
        [
            message("nodes/other/topic", b"[]"),
            message(ERRORS_TOPIC, json.dumps([{"timestamp": 1, "message": "old error"}])),
            message(ERRORS_TOPIC, b"[]"),  # the same topic again is ignored
            message(WARNINGS_TOPIC, b""),  # a deleted list
        ],
    )

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(2)
    assert sorted(client.published) == [
        (ERRORS_TOPIC, handler.entries(ERRORS)),
        (WARNINGS_TOPIC, []),
    ]
    assert [entry["message"] for entry in handler.entries(ERRORS)] == ["old error", "new error"]
    assert client.subscribe.await_count == 2 and client.unsubscribe.await_count == 2
    handler.handle_message(message(ERRORS_TOPIC, b"[]"))  # messages after the restore are ignored
    assert len(handler.entries(ERRORS)) == 2

    logger.warning("new warning")
    await client.wait_for_messages(3)
    assert client.published[-1][0] == WARNINGS_TOPIC
    assert [entry["message"] for entry in client.published[-1][1]] == ["new warning"]
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    reconnected = FakeClient(handler)
    publisher = asyncio.create_task(handler.publish(reconnected))
    await reconnected.wait_for_messages(2)
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher
    reconnected.subscribe.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_restore_does_not_wait_forever(handler, monkeypatch):
    """If the broker has no list stored, the node does not wait for it."""
    monkeypatch.setattr(node_logs, "RESTORE_TIMEOUT", 0.01)
    client = FakeClient(handler)

    publisher = asyncio.create_task(handler.publish(client))
    await client.wait_for_messages(2)
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    assert client.published == [(ERRORS_TOPIC, []), (WARNINGS_TOPIC, [])]


def test_entries_logged_after_the_event_loop_closed_are_kept(handler):
    """Logging still works if the event loop of the publisher is closed, e.g. while shutting down."""
    loop = asyncio.new_event_loop()
    loop.close()
    handler._NodeLogHandler__loop = loop
    handler._NodeLogHandler__wakeup = asyncio.Event()

    logging.getLogger("test_node_logs").error("late error")

    assert [entry["message"] for entry in handler.entries(ERRORS)] == ["late error"]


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
    await client.wait_for_messages(2)
    handler.republish()
    await client.wait_for_messages(4)
    publisher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await publisher

    assert sorted(client.published[2:]) == sorted(client.published[:2])
    assert sorted(client.published[2:]) == [(ERRORS_TOPIC, handler.entries(ERRORS)), (WARNINGS_TOPIC, [])]
