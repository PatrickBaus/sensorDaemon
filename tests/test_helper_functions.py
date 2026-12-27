"""Unit tests for helper functions used by the sensor daemon."""

# pylint: disable=protected-access,redefined-outer-name,too-few-public-methods,too-many-public-methods

import asyncio
from functools import partial
from typing import AsyncIterator, cast
from unittest.mock import AsyncMock, Mock

import pytest
from aiostream import pipe, stream

import helper_functions
from async_event_bus import TopicNotRegisteredError
from errors import ConfigurationError


class AsyncIterable:
    """Reusable asynchronous iterable backed by a factory."""

    def __init__(self, factory):
        self.factory = factory

    def __aiter__(self):
        return self.factory()


class AsyncContext:
    """Minimal asynchronous context manager for stream tests."""

    def __init__(self, value=None, enter_error=None, exit_error=None):
        self.value = value
        self.enter_error = enter_error
        self.exit_error = exit_error
        self.entered = False
        self.exited = False

    async def __aenter__(self):
        if self.enter_error is not None:
            raise self.enter_error
        self.entered = True
        return self.value

    async def __aexit__(self, exc_type, exc, traceback):
        self.exited = True
        if self.exit_error is not None:
            raise self.exit_error
        return False


class TestCancelAllTasks:
    """Tests for task cancellation."""

    @pytest.mark.asyncio
    async def test_cancel_all_tasks_cancels_pending_tasks(self):
        """Cancel unfinished tasks and wait for their completion."""

        async def wait_forever():
            await asyncio.Future()

        task = asyncio.create_task(wait_forever())
        await helper_functions.cancel_all_tasks({task})

        assert task.done()
        assert task.cancelled()

    @pytest.mark.asyncio
    async def test_cancel_all_tasks_raises_the_error_of_a_cancelled_task(self):
        """An error, that a task raises while it is cancelled, is raised."""

        async def fail_when_cancelled():
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                raise RuntimeError("clean-up failed") from None

        task = asyncio.create_task(fail_when_cancelled())
        await asyncio.sleep(0)

        with pytest.raises(RuntimeError, match="clean-up failed"):
            await helper_functions.cancel_all_tasks({task})

    @pytest.mark.asyncio
    async def test_cancel_all_tasks_does_not_raise_the_error_of_a_finished_task_again(self):
        """The error of a task, that failed before, was raised where the task was awaited. It is not raised again."""

        async def fail():
            raise RuntimeError("worker failed")

        failed = asyncio.create_task(fail())
        running = asyncio.create_task(asyncio.Event().wait())
        with pytest.raises(RuntimeError, match="worker failed"):
            await asyncio.gather(failed, running)

        await helper_functions.cancel_all_tasks({failed, running})

        assert running.cancelled()

    @pytest.mark.asyncio
    async def test_cancel_all_tasks_ignores_cancelled_tasks(self):
        """Ignore asyncio.CancelledError results."""
        task = asyncio.create_task(asyncio.sleep(10))
        task.cancel()

        await helper_functions.cancel_all_tasks({task})

        assert task.cancelled()


class TestIterateSafely:
    """Tests for safe event-bus iteration."""

    @pytest.mark.asyncio
    async def test_iterate_safely_returns_items(self, monkeypatch):
        """Yield items from a successfully registered topic."""

        async def source():
            yield 1
            yield 2

        call = AsyncMock(return_value=source())
        monkeypatch.setattr(helper_functions.event_bus, "call", call)

        result = []
        async for item in helper_functions.iterate_safely("data", "status"):
            result.append(item)

        assert result == [1, 2]
        call.assert_awaited_once_with("data")

    @pytest.mark.asyncio
    async def test_iterate_safely_waits_for_status_after_name_error(self, monkeypatch):
        """Wait for a status update and retry after NameError."""

        async def source():
            yield "ready"

        call = AsyncMock(side_effect=[NameError("not registered"), source()])

        async def subscribe(topic):
            assert topic == "status"
            yield False
            yield True

        monkeypatch.setattr(helper_functions.event_bus, "call", call)
        monkeypatch.setattr(helper_functions.event_bus, "subscribe", subscribe)

        result = [item async for item in helper_functions.iterate_safely("data", "status")]

        assert result == ["ready"]
        assert call.await_count == 2


class TestCallSafely:
    """Tests for safe event-bus calls."""

    @pytest.mark.asyncio
    async def test_call_safely_returns_result(self, monkeypatch):
        """Return the result of a successful event-bus call."""
        call = AsyncMock(return_value="result")
        monkeypatch.setattr(helper_functions.event_bus, "call", call)

        assert await helper_functions.call_safely("data", "status", 1, key="value") == "result"
        call.assert_awaited_once_with("data", 1, key="value")

    @pytest.mark.asyncio
    async def test_call_safely_waits_for_status_after_missing_topic(self, monkeypatch):
        """Wait for registration and retry after TopicNotRegisteredError."""
        call = AsyncMock(side_effect=[TopicNotRegisteredError(), "result"])

        async def subscribe(topic):
            assert topic == "status"
            yield False
            yield True

        monkeypatch.setattr(helper_functions.event_bus, "call", call)
        monkeypatch.setattr(helper_functions.event_bus, "subscribe", subscribe)

        assert await helper_functions.call_safely("data", "status") == "result"
        assert call.await_count == 2


class TestRetry:
    """Tests for stream retry behavior."""

    @pytest.mark.asyncio
    async def test_retry_restarts_source_after_expected_exception(self, monkeypatch):
        """Restart a source after the configured exception."""
        attempts = 0

        async def source():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                yield "before-error"
                raise ValueError("temporary failure")
            yield "after-error"

        sleep = AsyncMock()
        monkeypatch.setattr(helper_functions.asyncio, "sleep", sleep)

        result = []
        async with helper_functions.streamcontext(
            helper_functions.retry(AsyncIterable(source), ValueError, interval=2)
        ) as streamer:
            async for item in streamer:
                result.append(item)
                if len(result) == 2:
                    break

        assert result == ["before-error", "after-error"]
        assert attempts == 2
        sleep.assert_awaited()

    @pytest.mark.asyncio
    async def test_retry_does_not_catch_unexpected_exception(self):
        """Propagate exceptions other than the configured class."""

        async def source() -> AsyncIterator[None]:
            raise RuntimeError("unexpected")
            yield  # pylint: disable=unreachable

        with pytest.raises(RuntimeError, match="unexpected"):
            async with helper_functions.streamcontext(
                helper_functions.retry(AsyncIterable(source), ValueError)
            ) as streamer:
                async for _ in streamer:
                    pass


class TestContext:
    """Tests for stream context handling."""

    @pytest.mark.asyncio
    async def test_context_calls_enter_and_exit_callbacks(self):
        """Call lifecycle callbacks around a successful stream."""
        context_manager = AsyncContext(value="ctx")
        entered = Mock()
        exited = Mock()

        async def source():
            yield 1
            yield 2

        result = []
        async with helper_functions.streamcontext(
            helper_functions.context(source(), context_manager, entered, exited)
        ) as streamer:
            async for item in streamer:
                result.append(item)

        assert result == [1, 2]
        assert context_manager.entered
        assert context_manager.exited
        entered.assert_called_once_with()
        exited.assert_called_once_with(None)

    @pytest.mark.asyncio
    async def test_context_passes_stream_exception_to_exit_callback(self):
        """Pass a stream exception to the exit callback."""
        context_manager = AsyncContext(value="ctx")
        entered = Mock()
        exited = Mock()

        async def source():
            yield 1
            raise RuntimeError("stream failed")

        with pytest.raises(RuntimeError, match="stream failed"):
            async with helper_functions.streamcontext(
                helper_functions.context(source(), context_manager, entered, exited)
            ) as streamer:
                async for _ in streamer:
                    pass

        entered.assert_called_once_with()
        assert isinstance(exited.call_args.args[0], RuntimeError)
        assert context_manager.exited

    @pytest.mark.asyncio
    async def test_context_reports_a_failure_to_enter_to_the_error_callback(self):
        """Report a failed connection, which never calls the enter or exit callbacks, to the error callback."""
        error = ConnectionRefusedError("Connection refused")
        context_manager = AsyncContext(enter_error=error)
        entered = Mock()
        exited = Mock()
        failed = Mock()

        async def source():
            yield 1

        with pytest.raises(ConnectionRefusedError):
            async with helper_functions.streamcontext(
                helper_functions.context(source(), context_manager, entered, exited, failed)
            ) as streamer:
                async for _ in streamer:
                    pass

        entered.assert_not_called()
        exited.assert_not_called()
        failed.assert_called_once_with(error)

    @pytest.mark.asyncio
    async def test_context_raises_a_failure_to_enter_without_an_error_callback(self):
        """Raise the error of a failed connection if there is no error callback."""
        context_manager = AsyncContext(enter_error=ConnectionRefusedError("Connection refused"))

        async def source():
            yield 1

        with pytest.raises(ConnectionRefusedError, match="Connection refused"):
            async with helper_functions.streamcontext(helper_functions.context(source(), context_manager)) as streamer:
                async for _ in streamer:
                    pass


class TestWithContext:
    """Tests for the context-yielding operator."""

    @pytest.mark.asyncio
    async def test_with_context_yields_entered_context_and_calls_exit(self):
        """Yield the entered context and call on_exit when cancelled."""
        context_manager = AsyncContext(value="ctx")
        on_exit = Mock()

        async def consume():
            async with helper_functions.streamcontext(
                helper_functions.with_context(context_manager, on_exit)
            ) as streamer:
                async for item in streamer:
                    assert item == "ctx"
                    return

        await consume()
        assert context_manager.entered
        assert context_manager.exited
        on_exit.assert_called_once_with()


class TestFinallyAction:
    """Tests for finally callbacks."""

    @pytest.mark.asyncio
    async def test_finally_action_calls_sync_function(self):
        """Call a synchronous function when the stream closes."""
        callback = Mock()

        async def source():
            yield 1

        result = []
        async with helper_functions.streamcontext(helper_functions.finally_action(source(), callback)) as streamer:
            async for item in streamer:
                result.append(item)

        assert result == [1]
        callback.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_finally_action_awaits_async_function(self):
        """Await an awaitable (e.g. a coroutine) when the stream closes."""
        callback = AsyncMock()

        async def source():
            yield 1

        async with helper_functions.streamcontext(helper_functions.finally_action(source(), callback())) as streamer:
            async for _ in streamer:
                pass

        callback.assert_awaited_once_with()


class TestCatch:
    """Tests for exception-catching streams."""

    @pytest.mark.asyncio
    async def test_catch_yields_source_items(self):
        """Pass through items when no exception occurs."""

        async def source():
            yield 1
            yield 2

        result = []
        async with helper_functions.streamcontext(helper_functions.catch(source(), ValueError)) as streamer:
            async for item in streamer:
                result.append(item)

        assert result == [1, 2]

    @pytest.mark.asyncio
    async def test_catch_terminates_when_exception_is_caught(self):
        """Terminate normally when the configured exception is raised."""

        async def source():
            yield 1
            raise ValueError("expected")

        result = []
        async with helper_functions.streamcontext(helper_functions.catch(source(), ValueError)) as streamer:
            async for item in streamer:
                result.append(item)

        assert result == [1]

    @pytest.mark.asyncio
    async def test_catch_switches_to_exception_stream(self):
        """Switch to the stream returned by on_exc."""

        async def source() -> AsyncIterator[None]:
            raise ValueError("expected")
            yield  # pylint: disable=unreachable

        def replacement(_exc):
            async def replacement_source():
                yield "replacement"

            return stream.iterate(replacement_source())

        result = []
        async with helper_functions.streamcontext(
            helper_functions.catch(source(), ValueError, replacement)
        ) as streamer:
            async for item in streamer:
                result.append(item)

        assert result == ["replacement"]


class TestCreateDeviceFunction:
    """Tests for device function creation."""

    class Device:
        """A device with a function, that returns its arguments."""

        async def measure(self, channel=0, unit=""):
            """Return the arguments"""
            return channel, unit

    @pytest.mark.asyncio
    async def test_create_device_function_builds_partial_and_timeout(self):
        """Build a partial with positional and keyword arguments."""
        config: helper_functions.FunctionCallConfig = {
            "function": "measure",
            "args": [1],
            "kwargs": {"unit": "V"},
            "timeout": 3.5,
        }

        function, timeout = helper_functions.create_device_function(self.Device(), config)

        assert isinstance(function, partial)
        assert timeout == 3.5
        assert await function() == (1, "V")

    @pytest.mark.asyncio
    async def test_create_device_function_uses_empty_args_and_kwargs(self):
        """Support function calls without optional arguments."""
        # The database may omit the optional arguments
        config = cast(helper_functions.FunctionCallConfig, {"function": "measure", "timeout": 1.0})

        function, timeout = helper_functions.create_device_function(self.Device(), config)

        assert await function() == (0, "")
        assert timeout == 1.0

    def test_create_device_function_raises_configuration_error_for_missing_function(self):
        """Translate a missing device method into ConfigurationError."""
        device = Mock(spec=[])
        config = cast(helper_functions.FunctionCallConfig, {"function": "missing", "timeout": 1.0})

        with pytest.raises(ConfigurationError, match="Function 'missing' not found"):
            helper_functions.create_device_function(device, config)


@pytest.mark.asyncio
async def test_iterate_safely_retries_if_the_status_subscription_ends(monkeypatch):
    """If the status subscription ends without a positive status, the topic is called again."""

    async def source():
        yield "ready"

    call = AsyncMock(side_effect=[TopicNotRegisteredError(), source()])

    async def subscribe(_topic):
        yield False  # then the subscription ends

    monkeypatch.setattr(helper_functions.event_bus, "call", call)
    monkeypatch.setattr(helper_functions.event_bus, "subscribe", subscribe)

    assert [item async for item in helper_functions.iterate_safely("data", "status")] == ["ready"]
    assert call.await_count == 2


@pytest.mark.asyncio
async def test_call_safely_retries_if_the_status_subscription_ends(monkeypatch):
    """If the status subscription ends without a positive status, the topic is called again."""
    call = AsyncMock(side_effect=[TopicNotRegisteredError(), "result"])

    async def subscribe(_topic):
        yield False  # then the subscription ends

    monkeypatch.setattr(helper_functions.event_bus, "call", call)
    monkeypatch.setattr(helper_functions.event_bus, "subscribe", subscribe)

    assert await helper_functions.call_safely("data", "status") == "result"
    assert call.await_count == 2


@pytest.mark.asyncio
async def test_context_without_callbacks():
    """The callbacks of the context operator are optional."""
    context_manager = AsyncContext()

    result = await (stream.iterate([1, 2]) | helper_functions.context.pipe(context_manager) | pipe.list())

    assert result == [1, 2]
    assert context_manager.entered and context_manager.exited


@pytest.mark.asyncio
@pytest.mark.parametrize("on_exit", [None, Mock()])
async def test_with_context_keeps_the_context_open_until_the_stream_is_closed(on_exit):
    """After yielding the context, the stream waits until it is cancelled or closed. Then it exits the context."""
    context_manager = AsyncContext(value="ctx")

    async with helper_functions.streamcontext(helper_functions.with_context(context_manager, on_exit)) as streamer:
        assert await anext(streamer) == "ctx"
        # It does not end on its own, it waits until it is cancelled
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(streamer), timeout=0.01)

    assert context_manager.exited
    if on_exit is not None:
        on_exit.assert_called_once_with()


class TestDescribeExit:
    """The reason why a stream ended, as written to the log."""

    @pytest.mark.parametrize(
        "exc, expected",
        [
            (None, "closed"),
            (ValueError("bad value"), "ValueError: bad value"),
            (TimeoutError("No reply from the meter"), "TimeoutError: No reply from the meter"),
            # A connection raises a TimeoutError without a message
            (TimeoutError(), "TimeoutError: No reply within the timeout of the connection"),
            (ConnectionResetError(), "ConnectionResetError"),
        ],
    )
    def test_describe_exit(self, exc, expected):
        """The exception is named, and an empty message is not shown."""
        assert helper_functions.describe_exit(exc) == expected


class TestTimeoutWithReason:
    """A timeout that says why it expired."""

    @pytest.mark.asyncio
    async def test_items_within_the_timeout_are_passed_on(self):
        """The items are forwarded and the stream ends with its source. A timeout of None never expires."""
        for timeout in (1, None):
            items = stream.iterate([1, 2, 3]) | helper_functions.timeout_with_reason.pipe(timeout, lambda: "unused")
            assert await (items | pipe.list()) == [1, 2, 3]

    @pytest.mark.asyncio
    async def test_an_expired_timeout_raises_the_reason(self):
        """If the source is too slow, the TimeoutError carries the reason."""

        async def slow():
            yield 1
            await asyncio.sleep(10)
            yield 2  # pragma: no cover

        items = stream.iterate(slow()) | helper_functions.timeout_with_reason.pipe(
            0.01, lambda: "No reply within 0.01 s"
        )
        received = []
        with pytest.raises(TimeoutError, match="No reply within 0.01 s"):
            async with items.stream() as streamer:
                async for item in streamer:
                    received.append(item)
        assert received == [1]

    @pytest.mark.asyncio
    async def test_a_timeout_of_the_source_is_passed_on_unchanged(self):
        """A TimeoutError of the source, e.g. of its connection, is not mistaken for an expired timeout."""
        error = TimeoutError()

        async def connection_times_out():
            raise error
            yield  # pragma: no cover  # pylint: disable=unreachable

        items = stream.iterate(connection_times_out()) | helper_functions.timeout_with_reason.pipe(10, lambda: "unused")
        with pytest.raises(TimeoutError) as exc_info:
            await (items | pipe.list())
        assert exc_info.value is error


class TestIterableQueue:
    """Tests for iterating an asyncio.Queue."""

    @pytest.mark.asyncio
    async def test_yields_the_items_until_the_sentinel(self):
        """The items are yielded in order and marked as done. The sentinel ends the iteration and is not yielded."""
        queue: asyncio.Queue = asyncio.Queue()
        for item in (1, 2, None, 3):
            queue.put_nowait(item)

        assert await (stream.iterate(helper_functions.IterableQueue(queue)) | pipe.list()) == [1, 2]
        assert queue.qsize() == 1  # the item after the sentinel is not consumed
        queue.get_nowait()
        queue.task_done()
        await asyncio.wait_for(queue.join(), timeout=1)  # all items consumed were marked as done

    @pytest.mark.asyncio
    async def test_a_custom_sentinel_is_compared_by_identity(self):
        """None is a regular item, if another sentinel is given."""
        sentinel = object()
        queue: asyncio.Queue = asyncio.Queue()
        for item in (None, 0, sentinel):
            queue.put_nowait(item)

        assert await (stream.iterate(helper_functions.IterableQueue(queue, sentinel)) | pipe.list()) == [None, 0]

    @pytest.mark.asyncio
    async def test_waits_for_new_items(self):
        """Without a sentinel, the iteration waits for the next item."""
        queue: asyncio.Queue = asyncio.Queue()
        iterator = aiter(helper_functions.IterableQueue(queue))
        waiting = asyncio.ensure_future(anext(iterator))
        await asyncio.sleep(0)
        assert not waiting.done()

        queue.put_nowait("item")
        assert await asyncio.wait_for(waiting, timeout=1) == "item"
