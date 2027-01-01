"""While zapping, only the newest state of the box has to be handled."""

import asyncio
import json
from unittest.mock import MagicMock

import pytest

from lghorizon.lghorizon_mqtt_client import LGHorizonMqttClient


def zap(event: str, box: str = "box-1", source_type: str = "linear") -> dict:
    return {
        "type": "CPE.uiStatus",
        "source": box,
        "status": {
            "uiStatus": "mainUI",
            "playerState": {"sourceType": source_type, "source": {"eventId": event}},
        },
    }


def app(name: str, box: str = "box-1") -> dict:
    return {
        "type": "CPE.uiStatus",
        "source": box,
        "status": {"uiStatus": "apps", "appsState": {"appName": name}},
    }


def running(state: str, box: str = "box-1") -> dict:
    return {"source": box, "state": state, "deviceType": "STB"}


async def handled(messages: list[dict]) -> list[dict]:
    """Return the handled messages when all others arrive during the first one."""
    result: list[dict] = []
    started, release = asyncio.Event(), asyncio.Event()

    async def on_message(data: dict, topic: str) -> None:
        result.append(data)
        started.set()
        await release.wait()

    client = LGHorizonMqttClient(
        MagicMock(), MagicMock(), on_message, asyncio.get_running_loop()
    )
    worker = asyncio.create_task(client._message_worker())
    try:
        await client._message_queue.put(("hh/me", json.dumps(messages[0]).encode()))
        await started.wait()
        for message in messages[1:]:
            await client._message_queue.put(("hh/me", json.dumps(message).encode()))
        release.set()
        await asyncio.wait_for(client._message_queue.join(), timeout=2)
    finally:
        worker.cancel()
    return result


async def test_ten_quick_zaps_handle_the_first_and_the_last() -> None:
    zaps = [zap(f"event-{number}") for number in range(10)]

    assert await handled(zaps) == [zaps[0], zaps[-1]]


async def test_every_box_keeps_its_own_newest_message() -> None:
    messages = [zap("a"), zap("b"), zap("c", "box-2"), zap("d"), zap("e", "box-2")]

    assert await handled(messages) == [zap("a"), zap("d"), zap("e", "box-2")]


@pytest.mark.parametrize(
    "messages",
    [
        pytest.param([zap("a"), zap("b"), app("Launcher")], id="app-over-a-channel"),
        pytest.param(
            [zap("a"), zap("b"), zap("recording", source_type="nDVR")], id="recording"
        ),
        pytest.param(
            [zap("a"), zap("b"), running("ONLINE_STANDBY"), zap("c")],
            id="running-state-in-between",
        ),
        pytest.param(
            [zap("a"), {"type": "other", "source": "box-1"}, {"x": 1}, {"x": 1}],
            id="other-messages",
        ),
    ],
)
async def test_nothing_is_skipped(messages: list[dict]) -> None:
    assert await handled(messages) == messages


async def test_an_app_is_skipped_when_a_channel_follows() -> None:
    messages = [zap("a"), app("Netflix"), zap("b")]

    assert await handled(messages) == [zap("a"), zap("b")]


async def test_waiting_messages_survive_a_restart_of_the_worker() -> None:
    """A reconnect replaces the worker while messages can still be waiting."""
    result: list[dict] = []
    started = asyncio.Event()

    async def on_message(data: dict, topic: str) -> None:
        result.append(data)
        started.set()
        if len(result) == 1:
            await asyncio.Event().wait()

    client = LGHorizonMqttClient(
        MagicMock(), MagicMock(), on_message, asyncio.get_running_loop()
    )
    for message in (running("ONLINE_RUNNING"), zap("a")):
        await client._message_queue.put(("hh/me", json.dumps(message).encode()))
    first = asyncio.create_task(client._message_worker())
    await started.wait()
    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    second = asyncio.create_task(client._message_worker())
    await asyncio.sleep(0.01)
    second.cancel()

    assert result == [running("ONLINE_RUNNING"), zap("a")]
