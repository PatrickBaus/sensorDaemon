"""Tests for the MQTT client against a fake broker, that closes the connection at a bad moment."""

# The tests put the client into the states, that are only reached by bad timing.
# pylint: disable=protected-access

import asyncio
import gc
import socket
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from unittest.mock import Mock

import aiomqtt
import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from mqtt_client import MqttClient

CONNACK = b"\x20\x02\x00\x00"
TEST_TIMEOUT = 10  # in s, only reached if a test fails

Broker = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


async def reject_subscription(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Accept the connection, reject the subscription and close the connection right away."""
    await reader.read(1024)
    writer.write(CONNACK)
    subscribe = await reader.read(1024)
    writer.write(b"\x90\x03" + subscribe[2:4] + b"\x80")
    writer.close()


async def do_not_confirm(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Accept the connection and close it instead of confirming the first message."""
    await reader.read(1024)
    writer.write(CONNACK)
    await reader.read(1024)
    writer.close()


@asynccontextmanager
async def connected_client(broker: Broker) -> AsyncGenerator[MqttClient, None]:
    """A client connected to the broker."""
    async with asyncio.timeout(TEST_TIMEOUT), await asyncio.start_server(broker, "127.0.0.1", 0) as server:
        async with MqttClient("127.0.0.1", server.sockets[0].getsockname()[1]) as client:
            yield client


async def asyncio_errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    """Return the errors, that asyncio reports, because nobody has handled them."""
    await asyncio.sleep(0)  # Run the pending callbacks
    gc.collect()  # A future reports its exception, when it is deleted
    return [record.getMessage() for record in caplog.records if record.name == "asyncio"]


@pytest.mark.asyncio
async def test_the_broker_closes_the_connection_while_the_client_disconnects(caplog):
    """No traceback is logged, if the socket is closed, before the event loop can watch it."""
    async with connected_client(reject_subscription) as client:
        await client.subscribe("sensors/#")
    del client

    assert not await asyncio_errors(caplog)


@pytest.mark.asyncio
async def test_the_socket_is_closed_before_it_is_watched(caplog):
    """A socket, that is closed before the event loop gets to it, is not watched."""
    ours, theirs = socket.socketpair()
    with ours, theirs:
        MqttClient("broker.example")._on_socket_register_write(Mock(), None, ours)

    assert not await asyncio_errors(caplog)


@pytest.mark.asyncio
async def test_the_connection_is_lost_while_publishing(caplog):
    """The reason of a lost connection is not reported by asyncio as an exception, that was never retrieved."""
    async with connected_client(do_not_confirm) as client:
        with pytest.raises(aiomqtt.MqttError):
            await client.publish("sensors/test", payload="1", qos=2, timeout=0.1)
    del client

    assert not await asyncio_errors(caplog)


@pytest.mark.asyncio
async def test_the_connection_is_lost_while_the_client_connects(caplog):
    """aiomqtt drops the reason, if the connection is lost, before the client is ready. asyncio does not report it."""
    client = MqttClient("broker.example")
    client._connected.set_result(None)
    client._on_disconnect(Mock(), None, Mock(), ReasonCode(PacketTypes.DISCONNECT, "Unspecified error"))
    client._disconnected = asyncio.Future()

    assert not await asyncio_errors(caplog)


@pytest.mark.asyncio
async def test_an_error_when_sending_is_raised(caplog):
    """If sending fails, the client raises the error, where it waits for messages. Only the first error counts."""
    client = MqttClient("broker.example")
    paho = Mock()
    paho.loop_write.side_effect = [BrokenPipeError("first"), BrokenPipeError("second")]
    ours, theirs = socket.socketpair()
    with ours, theirs:
        client._on_socket_register_write(paho, None, ours)
        async with asyncio.timeout(TEST_TIMEOUT):
            while paho.loop_write.call_count < 2:
                await asyncio.sleep(0)
        asyncio.get_running_loop().remove_writer(ours)
    with pytest.raises(aiomqtt.MqttError) as error:
        await anext(client.messages)
    assert str(error.value.__cause__) == "first"
    del client, error

    assert not await asyncio_errors(caplog)
