"""The details of a programme are requested once, not for every box message."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from lghorizon.exceptions import LGHorizonApiConnectionError
from lghorizon.lghorizon_device_state_processor import (
    DETAILS_LIFETIME,
    MAX_CACHED_DETAILS,
    LGHorizonDeviceStateProcessor,
)
from lghorizon.lghorizon_models import (
    LGHorizonChannel,
    LGHorizonCustomer,
    LGHorizonDeviceState,
    LGHorizonUIStatusMessage,
)

MONOTONIC = "lghorizon.lghorizon_device_state_processor.monotonic"


@pytest.fixture
def auth(mock_auth, sample_replay_event_json):
    async def request(host: str, path: str):
        if "/intent" in path:
            return [{"intents": [{"url": "https://example.com/poster.png"}]}]
        event_id = path.split("/")[-1].split("?")[0]
        return {**sample_replay_event_json, "eventId": event_id, "title": event_id}

    config = MagicMock()
    config.get_service_url = MagicMock(side_effect=lambda name: f"https://{name}")
    mock_auth.get_service_config = AsyncMock(return_value=config)
    mock_auth.request = AsyncMock(side_effect=request)
    return mock_auth


@pytest.fixture
def processor(auth, sample_channel_json, sample_customer_json):
    return LGHorizonDeviceStateProcessor(
        auth,
        {"channel-1": LGHorizonChannel(sample_channel_json)},
        LGHorizonCustomer(sample_customer_json),
        "profile-1",
    )


async def send(
    processor, source_type: str = "linear", event_id: str = "event-1", position: int = 0
) -> LGHorizonDeviceState:
    device_state = LGHorizonDeviceState()
    payload = {
        "source": "device-1",
        "messageTimeStamp": 1700000000,
        "type": "CPE.uiStatus",
        "status": {
            "uiStatus": "mainUI",
            "playerState": {
                "sourceType": source_type,
                "speed": 1,
                "relativePosition": position,
                "source": {"channelId": "channel-1", "eventId": event_id},
            },
        },
    }
    await processor.process_ui_state(
        device_state, LGHorizonUIStatusMessage(payload, "some/topic")
    )
    return device_state


@pytest.mark.parametrize(
    ("source_type", "requests"), [("linear", 1), ("reviewBuffer", 1), ("replay", 2)]
)
async def test_ten_messages_about_one_programme(
    processor, auth, source_type: str, requests: int
) -> None:
    states = [
        await send(processor, source_type, position=second * 1000)
        for second in range(10)
    ]

    assert auth.request.await_count == requests
    assert {state.show_title for state in states} == {"event-1"}
    if source_type != "linear":
        assert [state.position for state in states] == list(range(10))


async def test_pausing_live_tv_reuses_the_details(processor, auth) -> None:
    await send(processor, "linear")
    await send(processor, "reviewBuffer")

    assert auth.request.await_count == 1


async def test_another_programme_is_requested(processor, auth) -> None:
    await send(processor)
    state = await send(processor, event_id="event-2")

    assert state.show_title == "event-2"
    assert auth.request.await_count == 2


async def test_details_expire(processor, auth) -> None:
    with patch(MONOTONIC) as clock:
        clock.return_value = 1000
        await send(processor)
        clock.return_value = 1000 + DETAILS_LIFETIME - 1
        await send(processor)
        assert auth.request.await_count == 1
        clock.return_value = 1000 + DETAILS_LIFETIME
        await send(processor)
        assert auth.request.await_count == 2


async def test_a_failure_is_not_kept(processor, auth) -> None:
    working = auth.request.side_effect
    auth.request.side_effect = LGHorizonApiConnectionError("down")
    with pytest.raises(LGHorizonApiConnectionError):
        await send(processor)

    auth.request.side_effect = working

    assert (await send(processor)).show_title == "event-1"


async def test_the_number_of_kept_details_is_limited(processor, auth) -> None:
    for number in range(MAX_CACHED_DETAILS + 5):
        await send(processor, event_id=f"event-{number}")

    assert len(processor._details) == MAX_CACHED_DETAILS
    auth.request.reset_mock()
    await send(processor, event_id=f"event-{MAX_CACHED_DETAILS + 4}")
    auth.request.assert_not_awaited()


async def test_an_empty_answer_is_not_kept(processor, auth) -> None:
    auth.request.side_effect = None
    auth.request.return_value = {}

    assert await processor._request_details("https://host", "/path") == {}
    assert await processor._request_details("https://host", "/path") == {}

    assert auth.request.await_count == 2
