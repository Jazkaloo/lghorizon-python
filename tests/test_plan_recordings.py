"""Recordings can be planned and cancelled in the cloud."""

import time
from unittest.mock import AsyncMock, MagicMock

from aiohttp import ClientError
import pytest

from lghorizon.exceptions import LGHorizonApiConnectionError
from lghorizon.lghorizon_api import LGHorizonApi
from lghorizon.lghorizon_models import (
    LGHorizonAuth,
    LGHorizonCustomer,
    LGHorizonEntitlements,
)

HOST = "https://recording.example.com"


@pytest.fixture
def api(mock_auth, sample_customer_json, sample_service_config):
    mock_auth.send = AsyncMock(return_value={"id": "event-1"})
    api = LGHorizonApi(mock_auth, "profile-1")
    api._customer = LGHorizonCustomer(sample_customer_json)
    api._service_config = sample_service_config
    api._entitlements = LGHorizonEntitlements({"features": ["PVR"]})
    return api


async def test_plan_one_programme(api, mock_auth) -> None:
    assert await api.plan_recording("event-1") == {"id": "event-1"}

    mock_auth.send.assert_awaited_once_with(
        "POST",
        HOST,
        "/customers/household-123/bookings/single",
        {"eventId": "event-1", "retentionLimit": 365},
    )


async def test_plan_a_series(api, mock_auth) -> None:
    await api.plan_series_recording("event-1", "channel-1")

    mock_auth.send.assert_awaited_once_with(
        "POST",
        HOST,
        "/customers/household-123/bookings/show",
        {"eventId": "event-1", "channelId": "channel-1", "retentionLimit": 365},
    )


async def test_cancel_only_touches_bookings(api, mock_auth) -> None:
    await api.cancel_planned_recording("event-1")

    mock_auth.send.assert_awaited_once_with(
        "DELETE", HOST, "/customers/household-123/bookings/single/event-1"
    )


async def test_planned_recordings(api, mock_auth) -> None:
    mock_auth.request.return_value = {
        "data": [{"id": "event-1", "type": "single", "title": "Show"}]
    }

    planned = await api.get_planned_recordings()

    assert [recording.title for recording in planned.recordings] == ["Show"]
    assert mock_auth.request.await_args.args[1].startswith(
        "/customers/household-123/bookings?"
    )


def answer(status: int = 200, body: str = "{}") -> MagicMock:
    return MagicMock(status=status, text=AsyncMock(return_value=body))


@pytest.fixture
def auth():
    auth = LGHorizonAuth(MagicMock(request=AsyncMock()), "nl")
    auth.access_token = "token"
    auth.token_expiry = int(time.time()) + 10 * 86400
    auth.fetch_access_token = AsyncMock()
    return auth


@pytest.mark.parametrize(
    ("body", "expected"), [('{"a": 1}', {"a": 1}), ("", None), ("OK", None)]
)
async def test_send_returns_the_answer(auth, body: str, expected) -> None:
    auth.websession.request.return_value = answer(body=body)

    assert await auth.send("POST", HOST, "/path", {"b": 2}) == expected

    call = auth.websession.request.await_args
    assert call.args == ("POST", f"{HOST}/path")
    assert call.kwargs["json"] == {"b": 2}


@pytest.mark.parametrize("error", [ClientError("down"), TimeoutError()])
async def test_a_change_is_not_repeated_after_a_failure(auth, error) -> None:
    auth.websession.request.side_effect = error

    with pytest.raises(LGHorizonApiConnectionError):
        await auth.send("POST", HOST, "/path")

    assert auth.websession.request.await_count == 1


async def test_a_refusal_tells_why(auth) -> None:
    auth.websession.request.return_value = answer(409, "already planned")

    with pytest.raises(LGHorizonApiConnectionError, match="409.*already planned"):
        await auth.send("POST", HOST, "/path")

    assert auth.websession.request.await_count == 1


async def test_an_expired_token_is_renewed_once(auth) -> None:
    auth.websession.request.side_effect = [answer(401), answer()]
    assert await auth.send("POST", HOST, "/path") == {}
    auth.fetch_access_token.assert_awaited_once()

    auth.websession.request.side_effect = [answer(401), answer(401)]
    with pytest.raises(LGHorizonApiConnectionError, match="401"):
        await auth.send("POST", HOST, "/path")
