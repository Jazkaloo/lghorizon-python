"""LG Horizon API client."""

import asyncio
import logging
from typing import Any, Dict, cast, Callable, Optional
from datetime import date as date_type, datetime, timezone

from aiohttp import ClientResponseError

from .exceptions import LGHorizonApiConnectionError, LGHorizonApiError
from .lghorizon_device import LGHorizonDevice
from .lghorizon_models import LGHorizonChannel
from .lghorizon_models import LGHorizonAuth, _redact_sensitive
from .lghorizon_models import LGHorizonCustomer
from .lghorizon_mqtt_client import LGHorizonMqttClient
from .lghorizon_models import LGHorizonServicesConfig
from .lghorizon_models import LGHorizonEntitlements
from .lghorizon_models import LGHorizonProfile
from .lghorizon_models import LGHorizonMessageType
from .lghorizon_message_factory import LGHorizonMessageFactory
from .lghorizon_models import LGHorizonStatusMessage, LGHorizonUIStatusMessage
from .lghorizon_models import LGHorizonRunningState
from .lghorizon_models import (
    LGHorizonRecordingList,
    LGHorizonRecordingSingle,
    LGHorizonRecordingQuota,
    LGHorizonShowRecordingList,
    LGHorizonEpg,
    LGHorizonEpgEntry,
    LGHorizonEventDetail,
    LGHorizonReplayChannel,
    LGHorizonManagedRecordingList,
)
from .lghorizon_recording_factory import LGHorizonRecordingFactory
from .lghorizon_device_state_processor import LGHorizonDeviceStateProcessor


_LOGGER = logging.getLogger(__name__)

# How long a recording is kept when the customer data does not tell
DEFAULT_RETENTION_DAYS = 365


def _is_not_found(error: LGHorizonApiConnectionError) -> bool:
    """Return whether the connection error was caused by an HTTP 404."""
    cause = error.__cause__
    return isinstance(cause, ClientResponseError) and cause.status == 404


class LGHorizonApi:
    """LG Horizon API client."""

    _mqtt_client: LGHorizonMqttClient | None
    auth: LGHorizonAuth
    _service_config: LGHorizonServicesConfig
    _customer: LGHorizonCustomer
    _channels: Dict[str, LGHorizonChannel]
    _entitlements: LGHorizonEntitlements
    _profile_id: Optional[str]
    _device_state_processor: LGHorizonDeviceStateProcessor | None
    _token_refresh_task: asyncio.Task | None

    def __init__(self, auth: LGHorizonAuth, profile_id: Optional[str]) -> None:
        """Initialize LG Horizon API client.

        Args:
            auth: The authentication object for API requests.
            profile_id: The ID of the user profile to use (optional).
        """
        self.auth = auth
        self._profile_id = profile_id
        self._channels = {}
        self._devices: Dict[str, LGHorizonDevice] = {}
        self._message_factory = LGHorizonMessageFactory()
        self._recording_factory = LGHorizonRecordingFactory()
        self._device_state_processor = None
        self._mqtt_client = None
        self._token_refresh_task = None
        self._initialized = False
        self._was_connected = False

    async def initialize(self) -> None:
        """Initialize the API client."""
        try:
            await self._initialize()
        except Exception:
            await self.disconnect()
            raise

    async def _initialize(self) -> None:
        self._service_config = await self.auth.get_service_config()
        self._customer = await self._get_customer_info()
        if not self._profile_id:
            if not self._customer.profiles:
                raise LGHorizonApiError("No profiles found for this account")
            self._profile_id = next(iter(self._customer.profiles))
        await self._refresh_entitlements()
        await self._refresh_channels()
        self._mqtt_client = await self._create_mqtt_client()
        await self._mqtt_client.connect()
        await self._register_devices()
        self._device_state_processor = LGHorizonDeviceStateProcessor(
            self.auth, self._channels, self._customer, self._profile_id
        )
        self._initialized = True
        self._token_refresh_task = asyncio.create_task(self._token_refresh_loop())

    async def set_token_refresh_callback(
        self, token_refresh_callback: Callable[[str], None]
    ) -> None:
        """Set the token refresh callback."""
        self.auth.token_refresh_callback = token_refresh_callback

    async def get_devices(self) -> dict[str, LGHorizonDevice]:
        """Get devices."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._devices

    async def get_profiles(self) -> dict[str, LGHorizonProfile]:
        """Get profile IDs."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._customer.profiles

    @property
    def has_cloud_recording(self) -> bool:
        """Return whether the account supports cloud recording."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._customer.has_cloud_recording

    @property
    def has_pvr(self) -> bool:
        """Return whether the account has PVR (cloud recording) entitlement."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._entitlements.has_pvr

    @property
    def has_local_dvr(self) -> bool:
        """Return whether the account has local DVR entitlement."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._entitlements.has_local_dvr

    @property
    def has_recording(self) -> bool:
        """Return whether the account supports any recording (cloud or local)."""
        if not self._initialized:
            raise RuntimeError("LGHorizonApi not initialized")

        return self._entitlements.has_recording

    async def get_profile_channels(
        self, profile_id: Optional[str] = None
    ) -> Dict[str, LGHorizonChannel]:
        """Returns channels to display based on profile."""
        # Attempt to retrieve the profile by the given profile_id
        if not profile_id:
            profile_id = self._profile_id
        profile = self._customer.profiles.get(profile_id)

        # If the specified profile is not found, and there are other profiles available,
        # default to the first profile in the customer's list if available.
        if not profile and self._customer.profiles:
            _LOGGER.debug(
                "Profile with ID '%s' not found. Defaulting to first available profile.",
                profile_id,
            )
            profile = list(self._customer.profiles.values())[0]

        # If a profile is found and it has favorite channels, filter the main channels list.
        if profile and profile.favorite_channels:
            _LOGGER.debug("Returning favorite channels for profile '%s'.", profile.name)
            # Use a set for faster lookup of favorite channel IDs
            profile_channel_ids = set(profile.favorite_channels)
            channels = {
                channel.id: channel
                for channel in self._channels.values()
                if channel.id in profile_channel_ids
            }
        else:
            # If no profile is found (even after defaulting) or the profile has no favorite channels,
            # return all available channels.
            _LOGGER.debug("No specific profile channels found, returning all channels.")
            channels = dict(self._channels)

        # Deduplicate by channel number for display purposes:
        # keep the last entry per logicalChannelNumber (typically HD over SD)
        seen_numbers: dict[str, str] = {}
        for channel in channels.values():
            ch_num = str(channel.channel_number)
            if ch_num in seen_numbers:
                _LOGGER.debug(
                    "Duplicate channel number %s: preferring %s over %s",
                    ch_num, channel.id, seen_numbers[ch_num],
                )
            seen_numbers[ch_num] = channel.id

        return {
            cid: channels[cid]
            for cid in seen_numbers.values()
        }

    async def _register_devices(self) -> None:
        """Register devices."""
        _LOGGER.debug("Registering devices...")
        self._devices = {}
        channels = await self.get_profile_channels(self._profile_id)
        for raw_box in self._customer.assigned_devices:
            _LOGGER.debug("Creating box for device: %s", _redact_sensitive(raw_box))
            if self._device_state_processor is None:
                self._device_state_processor = LGHorizonDeviceStateProcessor(
                    self.auth, self._channels, self._customer, self._profile_id
                )
            try:
                device = LGHorizonDevice(
                    raw_box,
                    self._mqtt_client,
                    self._device_state_processor,
                    self.auth,
                    channels,
                )
            except (KeyError, TypeError):
                _LOGGER.warning(
                    "Skipping device without deviceId or hashedCPEId: %s",
                    _redact_sensitive(raw_box),
                )
                continue
            self._devices[device.device_id] = device

    async def disconnect(self) -> None:
        """Disconnect the client."""
        if self._token_refresh_task:
            self._token_refresh_task.cancel()
            await asyncio.gather(self._token_refresh_task, return_exceptions=True)
            self._token_refresh_task = None
        if self._mqtt_client:
            await self._mqtt_client.disconnect()
        self._initialized = False

    async def _token_refresh_loop(self) -> None:
        """Background task to periodically refresh the access token.

        Runs every hour and proactively refreshes the token when it is
        approaching expiry.  This keeps the session alive even when no
        explicit API calls are being made (e.g. idle Home Assistant).
        """
        _LOGGER.debug("Token auto-refresh loop started")
        try:
            while True:
                _LOGGER.debug(
                    "Token auto-refresh: sleeping 1 hour before next check"
                )
                await asyncio.sleep(3600)  # check every hour
                _LOGGER.debug(
                    "Token auto-refresh: woke up, checking token expiry "
                    "(expiry=%s, expiring=%s)",
                    self.auth.token_expiry,
                    self.auth.is_token_expiring(),
                )
                if self.auth.is_token_expiring():
                    _LOGGER.debug(
                        "Token auto-refresh: token expiring soon, refreshing proactively"
                    )
                    try:
                        await self.auth.fetch_access_token()
                        _LOGGER.debug(
                            "Token auto-refresh: token refreshed successfully "
                            "(new expiry=%s)",
                            self.auth.token_expiry,
                        )
                    except Exception as ex:
                        _LOGGER.error(
                            "Token auto-refresh: background refresh failed: %s", ex
                        )
                else:
                    _LOGGER.debug(
                        "Token auto-refresh: token still valid, no refresh needed"
                    )
        except asyncio.CancelledError:
            _LOGGER.debug("Token auto-refresh loop stopped")

    async def _create_mqtt_client(self) -> LGHorizonMqttClient:
        """Create and configure the MQTT client.

        Returns: An initialized LGHorizonMqttClient instance.
        """
        mqtt_client = await LGHorizonMqttClient.create(
            self.auth,
            self._on_mqtt_connected,
            self._on_mqtt_message,
        )
        return mqtt_client

    async def _on_mqtt_connected(self):
        """MQTT connected callback."""
        await self._mqtt_client.subscribe("#")
        await self._mqtt_client.subscribe(self.auth.household_id)
        # await self._mqtt_client.subscribe(self.auth.household_id + "/#")
        # await self._mqtt_client.subscribe(self.auth.household_id + "/+/#")
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/" + self._mqtt_client.client_id
        )
        await self._mqtt_client.subscribe(self.auth.household_id + "/+/status")
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/+/networkRecordings"
        )
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/+/networkRecordings/capacity"
        )
        await self._mqtt_client.subscribe(self.auth.household_id + "/+/localRecordings")
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/+/localRecordings/capacity"
        )
        await self._mqtt_client.subscribe(self.auth.household_id + "/watchlistService")
        await self._mqtt_client.subscribe(self.auth.household_id + "/purchaseService")
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/personalizationService"
        )
        await self._mqtt_client.subscribe(self.auth.household_id + "/recordingStatus")
        await self._mqtt_client.subscribe(
            self.auth.household_id + "/recordingStatus/lastUserAction"
        )
        # At the first connection every device requests its own state
        if self._was_connected:
            for device in self._devices.values():
                await device.refresh()
        self._was_connected = True

    @staticmethod
    def _is_local_capacity_message(message: dict, topic: str) -> bool:
        """Return whether the message holds the used space of a local disk."""
        if topic.endswith("/networkRecordings/capacity"):
            return False
        return (
            topic.endswith("/localRecordings/capacity")
            or message.get("type") == "CPE.capacity"
            or "CPE.capacity" in message
        )

    async def _on_mqtt_message(self, mqtt_message: dict, mqtt_topic: str):
        """MQTT message callback."""
        message_type = mqtt_message.get("type")
        if isinstance(message_type, str) and message_type.endswith(".rsp"):
            status = mqtt_message.get("status")
            if isinstance(status, dict) and status.get("response") == "failed":
                _LOGGER.warning(
                    "The box refused %s: %s",
                    message_type.removesuffix(".rsp"),
                    status.get("error"),
                )
            return

        # Route capacity responses directly to the device
        if self._is_local_capacity_message(mqtt_message, mqtt_topic):
            device = self._devices.get(mqtt_message.get("source"))
            if device is None:
                # Topic: <household>/<device>/localRecordings/capacity
                levels = mqtt_topic.split("/")
                device = self._devices.get(levels[1]) if len(levels) > 1 else None
            if device:
                await device.update_local_recording_capacity(mqtt_message)
            return

        message = await self._message_factory.create_message(mqtt_topic, mqtt_message)
        match message.message_type:
            case LGHorizonMessageType.STATUS:
                status_message = cast(LGHorizonStatusMessage, message)
                device = self._devices.get(status_message.source, None)
                if not device:
                    return
                await device.handle_status_message(status_message)
            case LGHorizonMessageType.UI_STATUS:
                ui_status_message = cast(LGHorizonUIStatusMessage, message)
                device = self._devices.get(ui_status_message.source, None)
                if not device:
                    return
                if (
                    not device.device_state.state
                    == LGHorizonRunningState.ONLINE_RUNNING
                ):
                    return
                await device.handle_ui_status_message(ui_status_message)

    async def _get_customer_info(self) -> LGHorizonCustomer:
        service_url = self._service_config.get_service_url(
            "personalizationService"
        )
        result = await self.auth.request(
            service_url,
            f"/v1/customer/{self.auth.household_id}?with=profiles%2Cdevices",
        )
        return LGHorizonCustomer(result)

    async def _refresh_entitlements(self) -> Any:
        """Retrieve entitlements."""
        _LOGGER.debug("Retrieving entitlements...")
        service_url = self._service_config.get_service_url("purchaseService")
        result = await self.auth.request(
            service_url,
            f"/v2/customers/{self.auth.household_id}/entitlements?enableDaypass=true",
        )
        self._entitlements = LGHorizonEntitlements(result)

    async def _refresh_channels(self):
        """Retrieve channels."""
        _LOGGER.debug("Retrieving channels...")
        service_url = self._service_config.get_service_url("linearService")
        lang = self._customer.get_profile_lang(self._profile_id)
        channels_json = await self.auth.request(
            service_url,
            f"/v2/channels?cityId={self._customer.city_id}&language={lang}&productClass=Orion-DASH",
        )
        for channel_json in channels_json:
            channel = LGHorizonChannel(channel_json)
            try:
                _ = (channel.id, channel.channel_number, channel.title)
            except (KeyError, TypeError):
                _LOGGER.warning(
                    "Skipping channel without id, number or name: %s", channel_json
                )
                continue
            common_entitlements = list(
                set(self._entitlements.entitlement_ids) & set(channel.linear_products)
            )

            if len(common_entitlements) == 0:
                continue

            self._channels[channel.id] = channel

    async def get_all_recordings(self) -> LGHorizonRecordingList:
        """Retrieve all recordings."""
        if not self._entitlements.has_recording:
            return LGHorizonRecordingList([])
        _LOGGER.debug("Retrieving recordings...")
        service_url = self._service_config.get_service_url("recordingService")
        lang = self._customer.get_profile_lang(self._profile_id)
        recordings_json = await self.auth.request(
            service_url,
            f"/customers/{self.auth.household_id}/recordings?isAdult=false&offset=0&limit=100&sort=time&sortOrder=desc&profileId={self._profile_id}&language={lang}",
        )
        recordings = await self._recording_factory.create_recordings(recordings_json)
        return recordings

    async def get_show_recordings(
        self, show_id: str, channel_id: str
    ) -> LGHorizonShowRecordingList:  # type: ignore[valid-type]
        """Retrieve all recordings."""
        if not self._entitlements.has_recording:
            return LGHorizonShowRecordingList(None, None, [])
        _LOGGER.debug("Retrieving recordings fro show...")
        service_url = self._service_config.get_service_url("recordingService")
        lang = self._customer.get_profile_lang(self._profile_id)
        episodes_json = await self.auth.request(
            service_url,
            f"/customers/{self.auth.household_id}/episodes/shows/{show_id}?source=recording&isAdult=false&offset=0&limit=100&profileId={self._profile_id}&language={lang}&channelId={channel_id}&sort=time&sortOrder=asc",
        )
        recordings = await self._recording_factory.create_episodes(episodes_json)
        return recordings

    async def get_recording(self, recording_id: str) -> LGHorizonRecordingSingle:
        """Retrieve the current details of one recording."""
        service_url = self._service_config.get_service_url("recordingService")
        lang = self._customer.get_profile_lang(self._profile_id)
        recording_json = await self.auth.request(
            service_url,
            f"/customers/{self.auth.household_id}/details/single/{recording_id}?profileId={self._profile_id}&language={lang}",
        )
        return LGHorizonRecordingSingle(recording_json)

    @property
    def _retention_days(self) -> int:
        """Return how many days a recording is kept."""
        return self._customer.recording_retention_period or DEFAULT_RETENTION_DAYS

    def _customer_recordings_path(self, path: str) -> str:
        """Return a path of the recording service for this customer."""
        return f"/customers/{self.auth.household_id}/{path}"

    async def plan_recording(self, event_id: str) -> Any:
        """Record one programme from the guide in the cloud."""
        return await self.auth.send(
            "POST",
            self._service_config.get_service_url("recordingService"),
            self._customer_recordings_path("bookings/single"),
            {"eventId": event_id, "retentionLimit": self._retention_days},
        )

    async def plan_series_recording(self, event_id: str, channel_id: str) -> Any:
        """Record the series of a programme on this channel in the cloud."""
        return await self.auth.send(
            "POST",
            self._service_config.get_service_url("recordingService"),
            self._customer_recordings_path("bookings/show"),
            {
                "eventId": event_id,
                "channelId": channel_id,
                "retentionLimit": self._retention_days,
            },
        )

    async def cancel_planned_recording(self, event_id: str) -> Any:
        """Cancel one planned recording. This cannot delete what was recorded."""
        return await self.auth.send(
            "DELETE",
            self._service_config.get_service_url("recordingService"),
            self._customer_recordings_path(f"bookings/single/{event_id}"),
        )

    async def get_planned_recordings(self) -> LGHorizonRecordingList:
        """Retrieve the planned recordings; a series is one item."""
        if not self._entitlements.has_recording:
            return LGHorizonRecordingList([])
        lang = self._customer.get_profile_lang(self._profile_id)
        planned_json = await self.auth.request(
            self._service_config.get_service_url("recordingService"),
            self._customer_recordings_path(
                f"bookings?isAdult=false&offset=0&limit=100&language={lang}"
            ),
        )
        return await self._recording_factory.create_recordings(planned_json)

    async def get_recording_quota(self) -> LGHorizonRecordingQuota:
        """Refresh recording quota."""
        _LOGGER.debug("Refreshing recording quota...")
        if not self._entitlements.has_recording:
            return LGHorizonRecordingQuota({})
        service_url = self._service_config.get_service_url("recordingService")
        quota_json = await self.auth.request(
            service_url,
            f"/customers/{self.auth.household_id}/quota",
        )
        return LGHorizonRecordingQuota(quota_json)

    async def get_epg(self, epg_date: date_type | None = None, language: str | None = None) -> LGHorizonEpg:
        """Retrieve the EPG (Electronic Program Guide) for a given date.

        Fetches all 4 six-hour segments (00, 06, 12, 18) and merges the entries.

        Args:
            epg_date: The date to fetch EPG for. Defaults to today.
            language: Language code for the EPG data. Defaults to profile language.

        Returns:
            An LGHorizonEpg containing all channel entries with their events.
        """
        if epg_date is None:
            from datetime import date as _date
            epg_date = _date.today()

        if language is None:
            language = self._customer.get_profile_lang(self._profile_id)
        base_country_code = self.auth.country_code[0:2]
        epg_base = self._service_config.get_service_url("epgPackager-lite")
        date_str = epg_date.strftime("%Y%m%d")

        # Merge entries from all 4 segments (00, 06, 12, 18)
        all_entries: dict[str, list] = {}  # channel_id -> events
        for segment in ("00", "06", "12", "18"):
            path = f"/{base_country_code}/{language}/events/segments/{date_str}{segment}0000"
            try:
                result = await self.auth.request(epg_base, path)
            except LGHorizonApiConnectionError as ex:
                if _is_not_found(ex):
                    _LOGGER.debug(
                        "EPG segment %s%s0000 not available", date_str, segment
                    )
                else:
                    _LOGGER.warning(
                        "Failed to fetch EPG segment %s%s0000: %s",
                        date_str,
                        segment,
                        ex,
                    )
                continue
            for entry in result.get("entries", []):
                ch_id = entry.get("channelId", "")
                if ch_id not in all_entries:
                    all_entries[ch_id] = []
                all_entries[ch_id].extend(entry.get("events", []))

        # Build merged EpgEntry objects
        entries = [
            LGHorizonEpgEntry({"channelId": ch_id, "events": events})
            for ch_id, events in all_entries.items()
        ]
        return LGHorizonEpg(entries)

    async def get_epg_segment(self, start: datetime) -> LGHorizonEpg:
        """Retrieve one part of the guide.

        Args:
            start: The start of the part: 00, 06, 12 or 18 hours UTC.

        Raises:
            LGHorizonApiConnectionError: The part is not available.
        """
        start = start.astimezone(timezone.utc)
        language = self._customer.get_profile_lang(self._profile_id)
        result = await self.auth.request(
            self._service_config.get_service_url("epgPackager-lite"),
            f"/{self.auth.country_code[0:2]}/{language}/events/segments/{start:%Y%m%d%H}0000",
        )
        return LGHorizonEpg(
            [LGHorizonEpgEntry(entry) for entry in result.get("entries", [])]
        )

    def get_replay_duration(self, channel: LGHorizonChannel) -> int:
        """Return how many seconds back the customer can watch, 0 for no replay."""
        return channel.replay_duration(self._entitlements.entitlement_ids)

    def allows_start_over(self, channel: LGHorizonChannel) -> bool:
        """Return whether the customer can start the current programme over."""
        return channel.allows_start_over(self._entitlements.entitlement_ids)

    async def get_event_detail(self, event_id: str, language: str | None = None) -> LGHorizonEventDetail:
        """Retrieve detailed program information for a specific event.

        Args:
            event_id: The event ID (crid) to look up.
            language: Language code for the response. Defaults to profile language.

        Returns:
            An LGHorizonEventDetail with full program information.
        """
        linear_url = self._service_config.get_service_url("linearService")
        if language is None:
            language = self._customer.get_profile_lang(self._profile_id)
        result = await self.auth.request(
            linear_url,
            f"/v2/replayEvent/{event_id}?returnLinearContent=true&forceLinearResponse=true&language={language}",
        )
        return LGHorizonEventDetail(result)

    async def get_replay_channels(self, language: str | None = None) -> list[LGHorizonReplayChannel]:
        """Retrieve channels that support replay/catch-up TV.

        Args:
            language: Language code for channel names. Defaults to profile language.

        Returns:
            A list of LGHorizonReplayChannel objects.
        """
        replay_url = self._service_config.get_service_url("replayCatalogService")
        if language is None:
            language = self._customer.get_profile_lang(self._profile_id)
        result = await self.auth.request(replay_url, f"/channels?language={language}")
        return [
            LGHorizonReplayChannel(ch)
            for ch in result.get("replayChannels", [])
        ]

    async def get_managed_recordings(self, limit: int = 500, offset: int = 0) -> LGHorizonManagedRecordingList:
        """Retrieve recordings from the recording management service.

        This provides more detailed recording information than get_all_recordings(),
        including disk space usage, delete times, booking times, and retention periods.

        Args:
            limit: Maximum number of recordings to return (default: 500).
            offset: Offset for pagination (default: 0).

        Returns:
            An LGHorizonManagedRecordingList with detailed recording information.
        """
        rec_url = self._service_config.get_service_url("recordingManagementService")
        result = await self.auth.request(
            rec_url,
            f"/customers/{self.auth.household_id}/recordings?limit={limit}&offset={offset}",
        )
        return LGHorizonManagedRecordingList(result)


__all__ = ["LGHorizonApi", "LGHorizonAuth"]
