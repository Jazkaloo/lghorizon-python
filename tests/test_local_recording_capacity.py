"""The used space of the local disk reaches the device."""

from unittest.mock import MagicMock

import pytest

from lghorizon.lghorizon_api import LGHorizonApi
from lghorizon.lghorizon_device import LGHorizonDevice


@pytest.fixture
def api(mock_auth, sample_customer_json):
    api = LGHorizonApi(mock_auth, "profile-1")
    device = LGHorizonDevice(
        sample_customer_json["assignedDevices"][0],
        MagicMock(),
        MagicMock(),
        mock_auth,
        {},
    )
    api._devices = {device.device_id: device}
    return api


LOCAL_TOPIC = "household-123/device-1/localRecordings/capacity"


@pytest.mark.parametrize(
    ("topic", "message", "expected"),
    [
        pytest.param(
            "household-123/client-1",
            {"type": "CPE.capacity", "source": "device-1", "used": 50},
            50,
            id="answer-with-type-and-source",
        ),
        pytest.param(
            LOCAL_TOPIC, {"CPE.capacity": {}, "used": 50}, 50, id="old-form-with-key"
        ),
        pytest.param(LOCAL_TOPIC, {"used": 0}, 0, id="empty-disk"),
        pytest.param(LOCAL_TOPIC, {"type": "CPE.capacity"}, None, id="without-used"),
        pytest.param(
            "household-123/device-2/localRecordings/capacity",
            {"used": 50},
            None,
            id="another-device",
        ),
        pytest.param(
            "household-123/device-1/networkRecordings/capacity",
            {"type": "CPE.capacity", "source": "device-1", "used": 50},
            None,
            id="cloud-recordings",
        ),
    ],
)
async def test_capacity(api, topic: str, message: dict, expected: int | None) -> None:
    await api._on_mqtt_message(message, topic)

    assert api._devices["device-1"].local_recording_capacity == expected
