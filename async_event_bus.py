"""
A lightweight event bus for asyncio, that delivers the events via asynchronous generators.
"""

import asyncio
import logging
from inspect import isasyncgen
from typing import Any, AsyncGenerator, Callable, Coroutine, cast


class EventRegisteredError(ValueError):
    """
    Raised if another function is already registered under the name
    """


class TopicNotRegisteredError(NameError):
    """
    Raised if no function is registered under the name, that was called
    """


class AsyncEventBus:
    """
    An event bus with two services: events are published to all subscribers of a name (`publish()`, `subscribe()`), and
    a function registered under a name can be called (`register()`, `call()`).
    """

    def __init__(self) -> None:
        self.__subscribers: dict[str, set[asyncio.Queue[Any]]] = {}
        self.__registered_calls: dict[str, Callable[[Any], Coroutine] | Callable[[Any], AsyncGenerator]] = {}
        self.__logger = logging.getLogger(__name__)

    async def subscribe(self, event_name: str) -> AsyncGenerator[Any, None]:
        """
        Yield the events published to `event_name`, starting with the first iteration.

        Parameters
        ----------
        event_name: str
            The name of the events to listen for.

        Yields
        -------
        Any
            The events
        """
        self.__logger.debug("Subscribing to topic '%s'", event_name)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        if self.__subscribers.get(event_name, None) is None:
            self.__subscribers[event_name] = {queue}
        else:
            self.__subscribers[event_name].add(queue)

        try:
            while "listening":
                event = await queue.get()
                yield event
        finally:
            self.__subscribers[event_name].remove(queue)
            if len(self.__subscribers[event_name]) == 0:
                del self.__subscribers[event_name]
            self.__logger.debug("Unsubscribed from topic '%s'", event_name)

    def publish(self, event_name: str, event: Any) -> None:
        """
        Send `event` to all current subscribers of `event_name`. Without a subscriber, it is dropped.

        Parameters
        ----------
        event_name: str
            The name of the event.
        event: Any
            The data to be published.
        """
        self.__logger.debug("Publishing to topic '%s': %s", event_name, event)
        listener_queues: set[asyncio.Queue[Any]] = self.__subscribers.get(event_name, set())
        for queue in listener_queues:
            queue.put_nowait(event)

    def has_subscribers(self, event_name: str) -> bool:
        """
        Parameters
        ----------
        event_name: str
            The event address.

        Returns
        -------
        bool
            True if an event published for `event_name` reaches a subscriber
        """
        return event_name in self.__subscribers

    def register(self, event_name: str, function: Callable[..., Coroutine] | Callable[..., AsyncGenerator]) -> None:
        """
        Register a function to be called via `call()`.

        Parameters
        ----------
        event_name: str
            The name to register the function under.
        function: Callable
            A coroutine function or an async generator function.

        Raises
        ------
        EventRegisteredError
            If a function is already registered under `event_name`.
        """
        if event_name in self.__registered_calls:
            raise EventRegisteredError(f"{event_name} is already registered")
        self.__logger.debug("Registering function as '%s'", event_name)
        self.__registered_calls[event_name] = function

    def unregister(self, event_name: str) -> None:
        """
        Unregister a function. Does nothing, if no function is registered under `event_name`.

        Parameters
        ----------
        event_name: str
            The name the function was registered under.
        """
        self.__logger.debug("Unregistering function call from '%s'", event_name)
        self.__registered_calls.pop(event_name, None)

    async def call(self, event_name: str, *args, ignore_unregistered: bool = False, **kwargs) -> Any:
        """
        Call a registered function.

        Parameters
        ----------
        event_name: str
            The name the function was registered under.
        ignore_unregistered: bool, default=False
            If True, return None instead of raising an error, if no function is registered.
        args: list
            The arguments passed to the function.
        kwargs: dict
            The keyword arguments passed to the function.

        Returns
        -------
        Any
            The result of a coroutine function, or the async generator of an async generator function.

        Raises
        ------
        TopicNotRegisteredError
            If no function is registered under `event_name`.
        """
        self.__logger.debug("Calling function '%s' with args: %s, kwargs: %s", event_name, args, kwargs)
        try:
            function = self.__registered_calls[event_name]
        except KeyError:
            if not ignore_unregistered:
                raise TopicNotRegisteredError(f"Function {event_name} is not registered.") from None
            return None
        # Call the function outside the try block, so that a KeyError raised by the function itself is not mistaken
        # for an unregistered topic.
        gen_or_func: Coroutine | AsyncGenerator = function(*args, **kwargs)
        if isasyncgen(gen_or_func):
            return gen_or_func
        return await cast(Coroutine, gen_or_func)


event_bus = AsyncEventBus()
