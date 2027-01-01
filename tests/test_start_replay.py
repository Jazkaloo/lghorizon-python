"""Programmes that were on TV can be found and started."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from lghorizon.lghorizon_api import LGHorizonApi
from lghorizon.lghorizon_device import LGHorizonDevice
from lghorizon.lghorizon_models import (
    LGHorizonChannel,
    LGHorizonCustomer,
    LGHorizonEntitlements,
    LGHorizonEpgEvent,
    LGHorizonServicesConfig,
)

WEEK, TWO_DAYS = 604800, 172800
PRODUCTS = [
    {"entitlementId": "2000", "allowStartOver": True, "replayDuration": WEEK},
    {"entitlementId": "3000", "allowStartOver": False, "replayDuration": TWO_DAYS},
]


@pytest.mark.parametrize(
    ("products", "entitlements", "duration", "start_over"),
    [
        (PRODUCTS, ["2000", "3000"], WEEK, True),
        (PRODUCTS, ["3000"], TWO_DAYS, False),
        (PRODUCTS, ["4000"], 0, False),
        (None, ["2000"], 0, False),
    ],
)
def test_replay_depends_on_the_subscription(
    mock_auth, sample_channel_json, products, entitlements, duration, start_over
) -> None:
    channel = LGHorizonChannel({**sample_channel_json, "replayProducts": products})
    api = LGHorizonApi(mock_auth, "profile-1")
    api._entitlements = LGHorizonEntitlements(
        {"entitlements": [{"id": entitlement} for entitlement in entitlements]}
    )

    assert api.get_replay_duration(channel) == duration
    assert api.allows_start_over(channel) is start_over


async def test_get_epg_segment_uses_utc(mock_auth, sample_customer_json) -> None:
    mock_auth.request.return_value = {
        "entries": [
            {
                "channelId": "channel-1",
                "events": [
                    {
                        "id": "event-1",
                        "title": "Show",
                        "seriesName": "Pilot",
                        "startTime": 1798740600,
                        "endTime": 1798744200,
                    }
                ],
            }
        ]
    }
    api = LGHorizonApi(mock_auth, "profile-1")
    api._customer = LGHorizonCustomer(sample_customer_json)
    api._service_config = LGHorizonServicesConfig(
        {"epgPackager-lite": {"URL": "https://epg.example.com"}}
    )
    start = datetime(2026, 12, 31, 19, tzinfo=timezone(timedelta(hours=1)))

    epg = await api.get_epg_segment(start)

    mock_auth.request.assert_awaited_once_with(
        "https://epg.example.com", "/nl/nl/events/segments/20261231180000"
    )
    (event,) = epg.entries[0].events
    assert (event.title, event.episode_name) == ("Show", "Pilot")


@pytest.mark.parametrize(("args", "position"), [((), 0), ((60000,), 60000)])
async def test_play_replay(mock_auth, sample_customer_json, args, position) -> None:
    mqtt_client = MagicMock(client_id="client-1", publish_message=AsyncMock())
    device = LGHorizonDevice(
        sample_customer_json["assignedDevices"][0],
        mqtt_client,
        MagicMock(),
        mock_auth,
        {},
    )

    await device.play_replay("event-1", "channel-1", *args)

    topic, payload = mqtt_client.publish_message.await_args.args
    assert topic == "household-123/device-1"
    message = json.loads(payload)
    assert message["type"] == "CPE.pushToTV"
    assert message["status"] == {
        "sourceType": "replay",
        "source": {"eventId": "event-1", "channelId": "channel-1"},
        "relativePosition": position,
    }


@pytest.mark.parametrize(
    ("status", "warnings"),
    [
        ({"response": "failed", "error": {}}, 1),
        ({"response": "success"}, 0),
        (None, 0),
    ],
)
async def test_refusal_of_the_box_is_logged(mock_auth, caplog, status, warnings) -> None:
    api = LGHorizonApi(mock_auth, "profile-1")

    await api._on_mqtt_message(
        {"type": "CPE.pushToTV.rsp", "source": "device-1", "status": status},
        "household-123/client-1",
    )

    found = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(found) == warnings
    assert all("The box refused CPE.pushToTV" in message for message in found)


def test_replay_is_allowed_unless_the_guide_says_otherwise() -> None:
    event = LGHorizonEpgEvent({"id": "event-1"}, "channel-1")
    assert event.has_replay and event.has_start_over
    assert event.replay_available_from is None
    assert event.replay_available_until is None

    event = LGHorizonEpgEvent(
        {
            "id": "event-1",
            "hasReplayTV": False,
            "hasStartOver": False,
            "replayAvailabilityStart": 10,
            "replayAvailabilityEnd": 20,
        },
        "channel-1",
    )
    assert not event.has_replay and not event.has_start_over
    assert (event.replay_available_from, event.replay_available_until) == (10, 20)
