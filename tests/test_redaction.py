"""Secrets of the customer must not end up in the log."""

import json
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from lghorizon.lghorizon_models import LGHorizonAuth, _redact_sensitive
from lghorizon.lghorizon_mqtt_client import _payload_for_log

SECRETS = ("1234", "claims-secret", "adult-secret", "refresh-secret")

CUSTOMER = {
    "customerId": "customer-1",
    "pin": "1234",
    "claimsToken": "claims-secret",
    "hasPin": True,
    "profiles": [
        {"name": "Main", "options": {"adult_pin": "adult-secret", "lang": "nl"}},
        {"name": "Kids", "pin": None, "refreshToken": "refresh-secret"},
    ],
}


def test_redacts_secrets_at_any_depth_and_keeps_the_rest() -> None:
    original = json.dumps(CUSTOMER)

    redacted = _redact_sensitive(CUSTOMER)

    text = json.dumps(redacted)
    assert not [secret for secret in SECRETS if secret in text]
    assert redacted["customerId"] == "customer-1"
    assert redacted["hasPin"] is True
    assert redacted["profiles"][0]["options"]["lang"] == "nl"
    assert redacted["profiles"][1]["pin"] is None
    assert json.dumps(CUSTOMER) == original


def test_redacts_a_list_at_the_top() -> None:
    assert _redact_sensitive([{"pin": 1234}, "text", 1]) == [
        {"pin": "***REDACTED***"},
        "text",
        1,
    ]


@pytest.mark.parametrize("key", ["title", "mapping", "shopping", "tokenType", "pinned"])
def test_keeps_ordinary_keys(key: str) -> None:
    assert _redact_sensitive({key: "value"}) == {key: "value"}


def test_mqtt_payload_is_logged_without_secrets() -> None:
    text = _payload_for_log(json.dumps(CUSTOMER).encode())

    assert not [secret for secret in SECRETS if secret in text]
    assert "customer-1" in text


def test_mqtt_payload_without_secrets_is_logged_as_received() -> None:
    assert _payload_for_log(b'{"type":"CPE.uiStatus"}') == '{"type":"CPE.uiStatus"}'


@pytest.fixture
def auth() -> LGHorizonAuth:
    response = MagicMock(json=AsyncMock(return_value=CUSTOMER))
    session = MagicMock(request=AsyncMock(return_value=response))
    return LGHorizonAuth(session, "nl")


async def test_response_is_logged_without_secrets(
    auth: LGHorizonAuth, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.DEBUG, logger="lghorizon"):
        result = await auth._get_json("https://example.com/customer", {}, None)

    assert result == CUSTOMER
    assert "customer-1" in caplog.text
    assert not [secret for secret in SECRETS if secret in caplog.text]


async def test_response_is_not_formatted_when_debug_is_off(
    auth: LGHorizonAuth, caplog: pytest.LogCaptureFixture
) -> None:
    with (
        caplog.at_level(logging.INFO, logger="lghorizon"),
        patch("lghorizon.lghorizon_models._redact_sensitive") as redact,
    ):
        await auth._get_json("https://example.com/customer", {}, None)

    redact.assert_not_called()
