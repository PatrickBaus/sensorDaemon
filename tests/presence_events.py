"""Collect the presence events published on the event bus by the transports and sensors."""

import asyncio

from async_event_bus import event_bus
from data_types import PRESENCE_EVENT_TOPIC


async def collect_presence_events() -> tuple[asyncio.Task, list]:
    """
    Subscribe to the presence events and collect them in the background. Cancel the task to stop collecting.

    Returns
    -------
    tuple of asyncio.Task and list
        The collecting task and the list of the events received
    """
    events: list = []
    subscription = event_bus.subscribe(PRESENCE_EVENT_TOPIC)

    async def collect():
        async for event in subscription:
            events.append(event)

    collector = asyncio.create_task(collect())
    await asyncio.sleep(0)
    return collector, events
