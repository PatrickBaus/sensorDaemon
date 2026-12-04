"""
The last warnings and errors of this Kraken node. They are published to the MQTT broker as retained messages, so that
clients, like the web interface, can show what went wrong on a node, even if they were not connected at the time.

The errors are published to ``nodes/<node_id>/logs/errors`` and the warnings to ``nodes/<node_id>/logs/warnings``.
Each topic holds a JSON list of the last entries, the oldest first::

    [
        {
            "timestamp": 1700000000.0,
            "level": "ERROR",
            "logger": "managers",
            "message": "Unexpected error while streaming data from Lab DMM. Restarting the transport.",
            "exception": "Traceback (most recent call last): ..."
        }
    ]

``exception`` is ``null`` if the entry has no exception. The lists survive a restart of the node, because the node reads
the retained lists from the broker when it connects for the first time. The lists are published again, when a client
asks for it via ``nodes/announce``, see `republish()`.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from typing import Any
from uuid import UUID

import aiomqtt
import simplejson as json

LOG_TOPIC = "nodes/{node_id}/logs/{kind}"
ERRORS = "errors"
WARNINGS = "warnings"
# The number of entries kept per topic
MAX_ENTRIES = 5
# Long messages and tracebacks are cut to this number of characters
MAX_MESSAGE_LENGTH = 1000
MAX_EXCEPTION_LENGTH = 4000
# The QoS level of the log messages. The broker must deliver them at least once.
LOG_QOS = 1
# The minimum time in seconds between two updates, so that a flood of log messages does not flood the broker
MIN_PUBLISH_INTERVAL = 1.0
# The time in seconds to wait for the retained lists when connecting to the broker for the first time
RESTORE_TIMEOUT = 1.0
# Log records with this extra attribute set to False are not published, e.g. the start-up banner, which is logged as a
# warning only to be shown at every log level.
PUBLISH_ATTRIBUTE = "publish_to_node_log"
NOT_PUBLISHED = {PUBLISH_ATTRIBUTE: False}


def _shorten(text: str, max_length: int) -> str:
    """Cut a text to max_length characters. The end is kept, because the end of a traceback names the error."""
    return text if len(text) <= max_length else "…" + text[-(max_length - 1) :]


class NodeLogHandler(logging.Handler):
    """
    A logging handler, that keeps the last warnings and errors of this node and publishes them to the MQTT broker.

    Parameters
    ----------
    node_id: UUID
        The id of this node
    max_entries: int, default=5
        The number of entries kept per list
    """

    def __init__(self, node_id: UUID, max_entries: int = MAX_ENTRIES) -> None:
        super().__init__(level=logging.WARNING)
        self.__node_id = node_id
        self.__entries: dict[str, deque[dict[str, Any]]] = {
            ERRORS: deque(maxlen=max_entries),
            WARNINGS: deque(maxlen=max_entries),
        }
        self.__changed: set[str] = set()
        # While the lists are restored from the broker, the topics not received yet. The event is set, when the lists
        # have been restored.
        self.__restoring: dict[str, str] = {}
        self.__restored = asyncio.Event()
        self.__loop: asyncio.AbstractEventLoop | None = None
        self.__wakeup: asyncio.Event | None = None

    def topic(self, kind: str) -> str:
        """
        Parameters
        ----------
        kind: str
            Either "errors" or "warnings"

        Returns
        -------
        str
            The MQTT topic of the list
        """
        return LOG_TOPIC.format(node_id=self.__node_id, kind=kind)

    def entries(self, kind: str) -> list[dict[str, Any]]:
        """
        Parameters
        ----------
        kind: str
            Either "errors" or "warnings"

        Returns
        -------
        list of dict
            The entries of the list, the oldest first
        """
        return list(self.__entries[kind])

    def _to_entry(self, record: logging.LogRecord) -> dict[str, Any]:
        """
        Convert a log record to an entry of the list.

        Parameters
        ----------
        record: logging.LogRecord
            The log record

        Returns
        -------
        dict
            The entry
        """
        exception = None
        if record.exc_info:
            exception = _shorten(logging.Formatter().formatException(record.exc_info), MAX_EXCEPTION_LENGTH)
        return {
            "timestamp": record.created,
            "level": record.levelname,
            "logger": record.name,
            "message": _shorten(record.getMessage(), MAX_MESSAGE_LENGTH),
            "exception": exception,
        }

    def emit(self, record: logging.LogRecord) -> None:
        """
        Add a warning or an error to its list. This may be called from any thread.

        Parameters
        ----------
        record: logging.LogRecord
            The log record
        """
        if getattr(record, PUBLISH_ATTRIBUTE, True) is False:
            return
        try:
            entry = self._to_entry(record)
        except Exception:  # pylint: disable=broad-except
            self.handleError(record)
            return
        kind = ERRORS if record.levelno >= logging.ERROR else WARNINGS
        with self.lock:  # type: ignore[union-attr]  # The lock is created by the constructor of the Handler
            self.__entries[kind].append(entry)
            self.__changed.add(kind)
        self._notify()

    def _notify(self) -> None:
        """Wake up the publisher, if it is running."""
        loop, wakeup = self.__loop, self.__wakeup
        if loop is not None and wakeup is not None:
            try:
                loop.call_soon_threadsafe(wakeup.set)
            except RuntimeError:
                # The event loop is closed, so there is no one left to publish the entry
                pass

    def republish(self) -> None:
        """
        Publish all lists again, e.g. because a client asked for it via ``nodes/announce``. Some brokers, e.g. RabbitMQ,
        do not deliver retained messages to subscriptions with wildcards, so such a client does not receive the lists
        otherwise. This must be called from the event loop of the publisher.
        """
        with self.lock:  # type: ignore[union-attr]  # The lock is created by the constructor of the Handler
            self.__changed.update(self.__entries)
        if self.__wakeup is not None:
            self.__wakeup.set()

    def restore(self, kind: str, payload: bytes | bytearray | str) -> None:
        """
        Merge a list read from the broker with the entries logged since the start, because the broker keeps the list
        from before a restart. Invalid lists are ignored.

        Parameters
        ----------
        kind: str
            Either "errors" or "warnings"
        payload: bytes or bytearray or str
            The JSON encoded list
        """
        try:
            restored = json.loads(payload)
            if not isinstance(restored, list) or not all(
                isinstance(entry, dict) and isinstance(entry.get("timestamp"), (int, float)) for entry in restored
            ):
                raise ValueError("Not a list of log entries")
        except ValueError:
            logging.getLogger(__name__).info(
                "Ignoring the invalid list of %s of this node stored by the broker.", kind, extra=NOT_PUBLISHED
            )
            return
        with self.lock:  # type: ignore[union-attr]  # The lock is created by the constructor of the Handler
            entries = self.__entries[kind]
            merged = sorted([*restored, *entries], key=lambda entry: entry["timestamp"])
            entries.clear()
            entries.extend(merged)  # The deque keeps the newest entries only
            self.__changed.add(kind)

    def handle_message(self, message: aiomqtt.Message) -> None:
        """
        Receive the lists published before the last restart from the broker while they are restored. Other messages are
        ignored.

        Parameters
        ----------
        message: aiomqtt.Message
            A message received from the broker
        """
        kind = self.__restoring.pop(message.topic.value, None)
        if kind is None:
            return
        if message.payload:
            self.restore(kind, message.payload)  # type: ignore[arg-type]
        if not self.__restoring:
            self.__restored.set()

    async def _restore_from_broker(self, client: aiomqtt.Client) -> None:
        """
        Read the lists published before the last restart from the broker. This is done only once. The retained messages
        are passed to `handle_message()` by the status of the node, which receives all messages.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        """
        if self.__restored.is_set():
            return
        topics = {self.topic(kind): kind for kind in self.__entries}
        self.__restoring = dict(topics)
        for topic in topics:
            await client.subscribe(topic, qos=LOG_QOS)
        try:
            async with asyncio.timeout(RESTORE_TIMEOUT):
                await self.__restored.wait()
        except TimeoutError:
            # There is no retained list for at least one of the topics
            pass
        self.__restoring = {}
        for topic in topics:
            await client.unsubscribe(topic)
        self.__restored.set()

    async def publish(self, client: aiomqtt.Client) -> None:
        """
        Publish the lists, when they change, until cancelled.

        Parameters
        ----------
        client: aiomqtt.Client
            The client connected to the broker
        """
        self.__loop = asyncio.get_running_loop()
        self.__wakeup = asyncio.Event()
        await self._restore_from_broker(client)
        # Publish all lists after (re)connecting, because they may have changed while disconnected.
        with self.lock:  # type: ignore[union-attr]  # The lock is created by the constructor of the Handler
            self.__changed.update(self.__entries)
        while "loop not cancelled":
            self.__wakeup.clear()
            with self.lock:  # type: ignore[union-attr]  # The lock is created by the constructor of the Handler
                changed, self.__changed = self.__changed, set()
                payloads = {kind: json.dumps(list(self.__entries[kind])) for kind in sorted(changed)}
            # If publishing fails, all lists are published again after reconnecting, see above.
            for kind, payload in payloads.items():
                await client.publish(self.topic(kind), payload=payload, qos=LOG_QOS, retain=True)
            await asyncio.sleep(MIN_PUBLISH_INTERVAL)
            await self.__wakeup.wait()
