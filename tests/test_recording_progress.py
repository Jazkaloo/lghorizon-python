"""Planned recordings and the position where watching stopped."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from lghorizon.lghorizon_api import LGHorizonApi
from lghorizon.lghorizon_device import LGHorizonDevice
from lghorizon.lghorizon_models import (
    LGHorizonCustomer,
    LGHorizonRecordingSingle,
    LGHorizonRecordingState,
)

RECORDING = {
    "id": "rec-1",
    "title": "Show",
    "channelId": "channel-1",
    "recordingState": "recorded",
    "viewState": "partiallyWatched",
    "bookmark": 331,
    "expirationDate": "2027-10-15T19:30:00.000Z",
}


def test_planned_is_a_known_state() -> None:
    recording = LGHorizonRecordingSingle({**RECORDING, "recordingState": "planned"})

    assert recording.recording_state is LGHorizonRecordingState.PLANNED


def test_progress() -> None:
    recording = LGHorizonRecordingSingle(RECORDING)

    assert recording.bookmark == 331
    assert recording.view_state == "partiallyWatched"
    assert recording.expiration_date == "2027-10-15T19:30:00.000Z"


def test_progress_is_optional() -> None:
    recording = LGHorizonRecordingSingle({"id": "rec-1"})

    assert recording.bookmark is None
    assert recording.view_state is None
    assert recording.expiration_date is None


async def test_get_recording(
    mock_auth, sample_customer_json, sample_service_config
) -> None:
    mock_auth.request.return_value = RECORDING
    api = LGHorizonApi(mock_auth, "profile-1")
    api._customer = LGHorizonCustomer(sample_customer_json)
    api._service_config = sample_service_config

    recording = await api.get_recording("rec-1")

    assert recording.bookmark == 331
    host, path = mock_auth.request.await_args.args
    assert host == "https://recording.example.com"
    assert path == (
        "/customers/household-123/details/single/rec-1?profileId=profile-1&language=nl"
    )


@pytest.mark.parametrize(("args", "position"), [((), 0), ((331000,), 331000)])
async def test_play_recording_from_a_position(
    mock_auth, sample_customer_json, args: tuple, position: int
) -> None:
    mqtt_client = MagicMock(client_id="client-1", publish_message=AsyncMock())
    device = LGHorizonDevice(
        sample_customer_json["assignedDevices"][0],
        mqtt_client,
        MagicMock(),
        mock_auth,
        {},
    )

    await device.play_recording("rec-1", *args)

    payload = json.loads(mqtt_client.publish_message.await_args.args[1])
    assert payload["status"]["relativePosition"] == position
