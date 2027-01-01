"""The state of the box is requested again after a lost connection."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from lghorizon.lghorizon_api import LGHorizonApi
from lghorizon.lghorizon_device import LGHorizonDevice


@pytest.fixture
def mqtt_client():
    client = MagicMock(client_id="client-1")
    client.events = []
    client.subscribe = AsyncMock(
        side_effect=lambda topic: client.events.append("subscribe")
    )
    client.publish_message = AsyncMock(
        side_effect=lambda topic, payload: client.events.append(
            json.loads(payload).get("type", "register")
        )
    )
    return client


@pytest.fixture
def api(mock_auth, mqtt_client, sample_customer_json):
    api = LGHorizonApi(mock_auth, "profile-1")
    api._mqtt_client = mqtt_client
    device = LGHorizonDevice(
        sample_customer_json["assignedDevices"][0],
        mqtt_client,
        MagicMock(),
        mock_auth,
        {},
    )
    api._devices = {device.device_id: device}
    return api


async def test_state_is_requested_after_subscribing_again(api, mqtt_client) -> None:
    await api._on_mqtt_connected()
    await api._devices["device-1"].set_callback(AsyncMock())
    mqtt_client.events.clear()

    await api._on_mqtt_connected()

    events = mqtt_client.events
    assert events[-3:] == ["register", "CPE.getUiStatus", "CPE.capacity"]
    assert set(events[:-3]) == {"subscribe"}


async def test_nothing_is_requested_for_a_device_that_is_not_in_use(
    api, mqtt_client
) -> None:
    await api._on_mqtt_connected()
    await api._on_mqtt_connected()

    mqtt_client.publish_message.assert_not_awaited()


async def test_the_first_connection_does_not_request_the_state_twice(
    api, mqtt_client
) -> None:
    """The connection can be confirmed after the device already asked for it."""
    await api._devices["device-1"].set_callback(AsyncMock())
    await api._on_mqtt_connected()

    assert mqtt_client.events.count("CPE.getUiStatus") == 1
