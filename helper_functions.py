"""
A collection of helper functions used in Kraken.
"""

import asyncio
import inspect
from contextlib import AsyncExitStack
from functools import partial
from typing import (
    Any,
    AsyncContextManager,
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Generic,
    Type,
    TypedDict,
    TypeVar,
    cast,
)

from aiostream import operator, pipable_operator, streamcontext
from aiostream.core import Stream

from async_event_bus import TopicNotRegisteredError, event_bus
from errors import ConfigurationError

T = TypeVar("T")


class IterableQueue(Generic[T]):
    """
    An asynchronous iterator over the items put into an asyncio.Queue. It can be used as the source of a stream, e.g.
    `stream.iterate(IterableQueue(queue))`. The iteration ends when the sentinel is put into the queue.
    """

    def __init__(self, queue: asyncio.Queue[T], sentinel: Any = None) -> None:
        """
        Parameters
        ----------
        queue: asyncio.Queue
            The queue to iterate
        sentinel: Any, default=None
            The item that ends the iteration. It is compared by identity and not yielded.
        """
        self.queue = queue
        self.sentinel = sentinel

    def __aiter__(self) -> "IterableQueue[T]":
        return self

    async def __anext__(self) -> T:
        item = await self.queue.get()
        self.queue.task_done()
        if item is self.sentinel:
            raise StopAsyncIteration
        return item


class FunctionCallConfig(TypedDict):
    """This is the datatype for a function call on a device as it is stored in the database."""

    function: str
    args: list | tuple | None
    kwargs: dict | None
    timeout: float


async def cancel_all_tasks(tasks: set[asyncio.Task]) -> None:
    """
    Cancels all tasks and waits for them to finish. It then tests the results of the tasks it cancelled
    for exceptions (except asyncio.CancelledError) and raises the first one found. The error of a task, that had
    already finished, is not raised again: it was raised where the task was awaited.
    Parameters
        ----------
        tasks: Iterable
            The tasks to be cancelled and awaited
    """
    running = [task for task in tasks if not task.done()]
    for task in running:
        task.cancel()
    # Also wait for the finished tasks, so that asyncio does not report their errors as never retrieved
    await asyncio.gather(*tasks, return_exceptions=True)
    for task in running:
        # Check for exceptions, but ignore asyncio.CancelledError, which inherits from BaseException not Exception
        error = None if task.cancelled() else task.exception()
        if isinstance(error, Exception):
            raise error


async def iterate_safely(topic: str, status_topic: str, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
    """
    Iterate the async generator registered on the event bus as `topic`. If nothing is registered yet, wait for the
    data source to announce itself on the status topic, then try again.

    Parameters
    ----------
    topic: str
        The name the data source registered its async generator function under
    status_topic: str
        The event bus topic, on which the data source publishes True, when it is available
    *args: Any
        The arguments passed to the function
    **kwargs: Any
        The keyword arguments passed to the function

    Yields
    -------
    Any
        The items of the async generator
    """
    while "database not ready":
        try:
            gen = await event_bus.call(topic, *args, **kwargs)
        except NameError:
            # The database is not yet ready, wait for it
            status: bool  # TODO: Replace with proper event
            async for status in event_bus.subscribe(status_topic):
                if status:
                    break
            continue
        else:
            async for item in gen:
                yield item
        break


async def call_safely(topic: str, status_topic: str, *args: Any, **kwargs: Any) -> Any:
    """
    Call the function registered on the event bus as `topic`. If nothing is registered yet, wait for the data source to
    announce itself on the status topic, then try again.

    Parameters
    ----------
    topic: str
        The name the data source registered its function under
    status_topic: str
        The event bus topic, on which the data source publishes True, when it is available
    *args: Any
        The arguments passed to the function
    **kwargs: Any
        The keyword arguments passed to the function

    Returns
    -------
    Any
        The result of the function
    """
    while "database not ready":
        try:
            result = await event_bus.call(topic, *args, **kwargs)
        except TopicNotRegisteredError:
            # The database is not yet ready, wait for it
            status: bool  # TODO: Replace with proper event
            async for status in event_bus.subscribe(status_topic):
                if status:
                    break
            continue
        else:
            return result


def describe_exit(exc: BaseException | None) -> str:
    """
    Describe why a stream ended, for the log. Some exceptions have no message, e.g. a TimeoutError raised by a
    connection, so their name is shown as well.

    Parameters
    ----------
    exc: BaseException or None
        The exception that ended the stream, or None if it ended without an error

    Returns
    -------
    str
        For example "TimeoutError: No reply within 2 s" or "closed" if there was no error.
    """
    if exc is None:
        return "closed"
    message = str(exc)
    if not message and isinstance(exc, TimeoutError):
        message = "No reply within the timeout of the connection"
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


@pipable_operator
async def timeout_with_reason(
    source: AsyncIterable[Any], timeout: float | None, reason: Callable[[], str]
) -> AsyncGenerator[Any, None]:
    """
    Raise a TimeoutError if the source does not produce the next item within `timeout`, like `pipe.timeout`. Unlike
    `pipe.timeout`, the error says why: `reason()` is called when the timeout expires. A TimeoutError raised by the
    source itself, e.g. by its connection, is passed on unchanged, so that the two can be told apart.

    Parameters
    ----------
    source: AsyncIterable
        The source stream
    timeout: float or None
        The maximum time in seconds between two items. None disables the timeout.
    reason: Callable
        Returns the message of the TimeoutError

    Yields
    -------
    Any
        The items of the source stream
    """
    async with streamcontext(source) as streamer:
        while True:
            deadline = asyncio.timeout(timeout)
            try:
                async with deadline:
                    item = await anext(streamer)
            except StopAsyncIteration:
                return
            except TimeoutError:
                if deadline.expired():
                    raise TimeoutError(reason()) from None
                raise
            yield item


@pipable_operator
async def retry(
    source: AsyncIterable[Any],
    exc_class: type[BaseException] | tuple[type[BaseException], ...],
    interval: float = 0,
    action: Callable[[BaseException], None] | None = None,
) -> AsyncGenerator[Any, None]:
    """
    Iterate the source again, when it raises `exc_class`.

    Parameters
    ----------
    source: AsyncIterable
        The source stream
    exc_class: BaseException type or tuple of BaseException types
        The exception class or classes to catch
    interval: float
        The minimum time in seconds between two retries. The first retry is not delayed.
    action: Callable, optional
        Called with the exception before each retry, e.g. to log it

    Yields
    ------
    Any
        The items of the source stream
    """
    timeout: float = 0
    loop = asyncio.get_event_loop()
    while True:
        try:
            async with streamcontext(source) as streamer:
                async for item in streamer:
                    yield item
        except exc_class as e:
            if action is not None:
                action(e)
            delay = timeout - loop.time()
            await asyncio.sleep(delay)
            timeout = loop.time() + interval
            continue
        else:
            return


@operator
async def with_context(
    context_manager: AsyncContextManager,
    create_stream: Callable[[Any], AsyncIterable[Any]],
    on_enter: Callable[[], Any] | None = None,
    on_exit: Callable[[Exception | None], Any] | None = None,
    on_error: Callable[[Exception], Any] | None = None,
) -> AsyncGenerator[Any, None]:
    """
    Enter a context and iterate a stream, that is created from its value, within it. The on_enter and on_exit callbacks
    can be used to log the status of the stream. If the context cannot be entered, e.g. because a connection cannot be
    established, neither on_enter nor on_exit are called, but on_error is called with the exception, which is then
    re-raised.

    Parameters
    ----------
    context_manager: AsyncContextManager
        The asynchronous context manager that needs to be entered
    create_stream: Callable[[Any], AsyncIterable]
        A function, that returns the stream. The parameter is the value returned by entering the context.
    on_enter: Callable
        A function to be called once the context has been entered
    on_exit: Callable[[Exception | None], Any]
        A function to be called once the stream has ended and is closed, but before the context is left. The parameter
        is the exception that ended the stream or None if there was no error. A stream, that is closed or cancelled
        from the outside (GeneratorExit or asyncio.CancelledError), ended without an error.
    on_error: Callable[[Exception], Any]
        A function to be called if entering the context fails. The parameter is the exception raised.

    Yields
    ------
    Any
        The items of the stream
    """
    async with AsyncExitStack() as stack:
        try:
            value = await stack.enter_async_context(context_manager)
        except Exception as exc:
            if on_error is not None:
                on_error(exc)
            raise
        exit_code = None
        try:
            # The stream is closed before on_exit is called, so that the items of the stream, e.g. the sensors of a
            # host, have shut down, when on_exit reports, that the stream has ended.
            async with streamcontext(create_stream(value)) as streamer:
                if on_enter is not None:
                    on_enter()
                async for item in streamer:
                    yield item
        except Exception as exc:
            exit_code = exc
            raise
        finally:
            if on_exit is not None:
                on_exit(exit_code)


@pipable_operator
async def context(
    source: AsyncIterable[Any],
    context_manager: AsyncContextManager,
    on_enter: Callable[[], Any] | None = None,
    on_exit: Callable[[Exception | None], Any] | None = None,
    on_error: Callable[[Exception], Any] | None = None,
) -> AsyncGenerator[Any, None]:
    """
    Iterate a stream, that does not need the value of the context, within a context, see with_context().

    Parameters
    ----------
    source: AsyncIterable
        The source stream. It is started, once the context is entered.
    context_manager: AsyncContextManager
        The asynchronous context manager that needs to be entered
    on_enter: Callable
        See with_context()
    on_exit: Callable[[Exception | None], Any]
        See with_context()
    on_error: Callable[[Exception], Any]
        See with_context()

    Yields
    ------
    Any
        The items of the source stream
    """
    async with streamcontext(with_context(context_manager, lambda _: source, on_enter, on_exit, on_error)) as streamer:
        async for item in streamer:
            yield item


@pipable_operator
async def finally_action(
    source: AsyncIterable[Any], func: Awaitable[Any] | Callable[[], Any]
) -> AsyncGenerator[Any, None]:
    """
    Run `func`, when the source stream ends, for whatever reason.

    Parameters
    ----------
    source: AsyncIterable
        The source stream
    func: Awaitable or Callable
        An awaitable, that is awaited, or a function, that is called without arguments

    Yields
    ------
    Any
        The items of the source stream
    """
    try:
        async with streamcontext(source) as streamer:
            async for item in streamer:
                yield item
    finally:
        if inspect.isawaitable(func):
            await func
        else:
            cast(Callable, func)()


@pipable_operator
async def catch(
    source: AsyncIterable[Any], exc_class: Type[BaseException], on_exc: Callable[[BaseException], Stream] | None = None
) -> AsyncGenerator[Any, None]:
    """
    End the source stream, when it raises `exc_class`, and continue with the stream returned by `on_exc`, if given.

    Parameters
    ----------
    source: AsyncIterable
        The source stream
    exc_class: BaseException type
        The exception to catch
    on_exc: Callable
        A function that takes the exception and returns a Stream.

    Yields
    ------
    Any
        The items of the source stream, then those of the `on_exc` stream
    """
    try:
        async with streamcontext(source) as streamer:
            async for item in streamer:
                yield item
    except exc_class as exc:
        if on_exc is not None:
            async with on_exc(exc).stream() as streamer:
                async for item in streamer:
                    yield item


def is_command(function: Callable[..., Any]) -> bool:
    """
    Check whether a function of a device can be called without using its result: a coroutine function or a plain method,
    e.g. one that only stores a parameter in the driver. Classes, class methods and generators are not commands.

    Parameters
    ----------
    function: Callable
        The function, bound to the device

    Returns
    -------
    bool
        True if the function is a command
    """
    if inspect.isasyncgenfunction(function) or inspect.isgeneratorfunction(function):
        return False
    return inspect.iscoroutinefunction(function) or (
        inspect.ismethod(function) and not inspect.isclass(function.__self__)
    )


def is_query(function: Callable[..., Any]) -> bool:
    """
    Check whether a function of a device can be read: a coroutine function or an async generator function. A function,
    that is annotated to return None, has nothing to read.

    Parameters
    ----------
    function: Callable
        The function, bound to the device

    Returns
    -------
    bool
        True if the function is a query
    """
    if inspect.isasyncgenfunction(function):
        return True
    # The annotation is a string, if the module of the driver postpones the evaluation of its annotations
    return inspect.iscoroutinefunction(function) and inspect.signature(function).return_annotation not in (None, "None")


def create_device_function(
    device: Any,
    func_call: FunctionCallConfig,
    is_valid: Callable[[Callable[..., Any]], bool] = inspect.iscoroutinefunction,
) -> tuple[partial, float]:
    """
    Create a function of a device with the arguments of a function call of the config. The function and its arguments
    are checked against the driver of the device, but the function is not called.

    Parameters
    ----------
    device: Any
        The driver of the device, that provides the function
    func_call: dict
        The function call as stored in the config: the name of the function, its optional args and kwargs and the
        timeout
    is_valid: Callable
        Checks whether the function, bound to the device, can be used for its purpose. By default, it must be a
        coroutine function.

    Returns
    -------
    tuple of partial and float
        The function call and the timeout

    Raises
    ------
    ConfigurationError
        If the device has no such public function, it cannot be used for its purpose, or does not accept the arguments
    """
    name = func_call["function"]
    function = None if name.startswith("_") else getattr(device, name, None)
    if function is None:
        raise ConfigurationError(f"Function '{name}' not found")
    if not is_valid(function):
        raise ConfigurationError(f"Function '{name}' cannot be used here")
    # The database may contain null instead of empty arguments
    args = func_call.get("args") or []
    kwargs = func_call.get("kwargs") or {}
    try:
        inspect.signature(function).bind(*args, **kwargs)
    except TypeError as exc:
        raise ConfigurationError(f"Invalid arguments for function '{name}': {exc}") from None
    return partial(function, *args, **kwargs), func_call["timeout"]
