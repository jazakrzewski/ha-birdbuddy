"""Tests for the Bird Buddy live view: requests, signaling relay, and camera."""

import asyncio
import base64
import json
from unittest.mock import AsyncMock, MagicMock, patch

from homeassistant.components.camera.webrtc import DATA_WEBRTC_PROVIDERS, WebRTCError
from homeassistant.exceptions import HomeAssistantError
import pytest

from custom_components.birdbuddy import camera as camera_module, live_view
from custom_components.birdbuddy.camera import BirdBuddyLiveCamera, go2rtc_source
from custom_components.birdbuddy.device import BirdBuddyDevice
from custom_components.birdbuddy.live_relay import FeederMessages, prepare_offer
from custom_components.birdbuddy.live_view import LiveView, LiveViewError

_CONFIG = {
    "wssUrl": "wss://example.invalid/?X-Amz-ClientId=v%2F1&X-Amz-Signature=s",
    "iceServers": [
        {"urls": ["stun:a"], "username": None, "credential": None, "ttl": 1},
        {"urls": ["turn:b"], "username": "u", "credential": "c", "ttl": 300},
    ],
}


def _watching(state, config=None, *, other=False):
    """Build a start result in the given state."""
    return {
        "__typename": "WatchingActiveResult",
        "watching": {
            "state": state,
            "createdByDifferentSession": other,
            "webRtcConfig": config,
        },
    }


class _Client:
    """A Bird Buddy client that answers live view requests from a script."""

    def __init__(self, *script: dict | Exception) -> None:
        """Remember the answers to give while starting."""
        self.script = list(script) or [
            _watching("REQUESTED"),
            _watching("ACTIVE", _CONFIG),
        ]
        self.calls = []
        self.state = "ACTIVE"

    async def _make_request(self, query, variables=None):
        """Answer one request."""
        operation = query.split()[1].split("(")[0]
        self.calls.append(operation)
        if operation in ("start", "poll"):
            answer = self.script.pop(0) if len(self.script) > 1 else self.script[0]
            if isinstance(answer, Exception):
                raise answer
            return {"field": answer}
        return {"field": {"state": self.state}}


def _live(client):
    """Build a live view that uses a stand-in client."""
    return LiveView(client, "f1")


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    """Shorten every wait."""
    monkeypatch.setattr(live_view, "POLL_SECONDS", 0)
    monkeypatch.setattr(camera_module, "IDLE_SECONDS", 0.05)
    monkeypatch.setattr(camera_module, "KEEP_SECONDS", 0.02)


@pytest.fixture(autouse=True)
def no_state_writes(monkeypatch):
    """Skip state writes, because these cameras are not added to a platform."""
    monkeypatch.setattr(BirdBuddyLiveCamera, "async_write_ha_state", MagicMock())


@pytest.fixture
def provider(hass):
    """Register a stand-in for go2rtc."""
    go2rtc = MagicMock(domain="go2rtc")
    go2rtc.async_handle_async_webrtc_offer = AsyncMock()
    go2rtc.async_on_webrtc_candidate = AsyncMock()
    hass.data[DATA_WEBRTC_PROVIDERS] = {go2rtc}
    return go2rtc


def _camera(hass, client):
    """Build a live view camera with a stand-in relay."""
    device = BirdBuddyDevice({"__typename": "FeederForOwner", "id": "f1", "name": "BB"})
    camera = BirdBuddyLiveCamera(hass, device, MagicMock(client=client))
    camera.hass = hass
    camera._relay = MagicMock(
        start=AsyncMock(return_value="ws://127.0.0.1:1/x"), stop=AsyncMock()
    )
    return camera


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (
            {"__typename": "WatchingFailedResult", "failedReason": "DEEP_SLEEP"},
            "asleep",
        ),
        ({"__typename": "WatchingFailedResult", "failedReason": "NEW"}, "NEW"),
        (_watching("ACTIVE", _CONFIG, other=True), "Bird Buddy app"),
        (RuntimeError("secret"), "returned an error"),
    ],
)
async def test_refused_start_stops_nothing(answer, message):
    """A view this entity did not start is reported and left alone."""
    client = _Client(answer)
    with pytest.raises(LiveViewError, match=message):
        await _live(client).start()
    assert client.calls == ["start"]


async def test_start_survives_server_hiccups():
    """A few failed polls do not end the start."""
    client = _Client(
        _watching("REQUESTED"), RuntimeError(), _watching("ACTIVE", _CONFIG)
    )
    assert await _live(client).start() == _CONFIG


async def test_failed_start_is_stopped():
    """A view that was requested but never came up is stopped."""
    client = _Client(_watching("REQUESTED"), RuntimeError())
    with pytest.raises(LiveViewError, match="not answering"):
        await _live(client).start()
    assert client.calls[-1] == "stop"


def test_go2rtc_source():
    """The source names the client and only the filled-in server fields."""
    assert go2rtc_source(_CONFIG, "ws://127.0.0.1:1/x") == (
        "webrtc:ws://127.0.0.1:1/x#format=kinesis#client_id=v/1#ice_servers="
        '[{"urls":["stun:a"]},{"urls":["turn:b"],"username":"u","credential":"c"}]'
    )


def test_prepare_offer_adds_trickle():
    """An offer is marked for trickle ICE; other messages pass unchanged."""
    offer = {"type": "offer", "sdp": "v=0\r\nm=video 9\r\nm=audio 9\r\n"}
    payload = base64.b64encode(json.dumps(offer).encode()).decode()
    message = {"action": "SDP_OFFER", "messagePayload": payload}
    result = json.loads(prepare_offer(json.dumps(message)))
    sdp = json.loads(base64.b64decode(result["messagePayload"]))["sdp"]
    assert sdp == "v=0\r\na=ice-options:trickle\r\nm=video 9\r\nm=audio 9\r\n"
    candidate = '{"action": "ICE_CANDIDATE"}'
    assert prepare_offer(candidate) == candidate


def test_feeder_messages_order():
    """Empty messages are dropped and early candidates wait for the answer."""
    messages = FeederMessages()
    candidate = '{"messageType": "ICE_CANDIDATE"}'
    answer = '{"messageType": "SDP_ANSWER"}'
    assert messages.accept("") == []
    assert messages.accept(candidate) == []
    assert messages.accept(answer) == [answer, candidate]
    assert messages.accept(candidate) == [candidate]


async def test_idle_camera_leaves_feeder_alone(hass):
    """Asking for a picture or the stream address never starts a live view."""
    client = _Client()
    camera = _camera(hass, client)
    assert await camera.stream_source() is None
    assert (await camera.async_camera_image()).startswith(b"<svg")
    assert client.calls == []


async def test_view_and_close(hass, provider):
    """Closing the only viewer stops the live view after the grace period."""
    client = _Client()
    camera = _camera(hass, client)
    await camera.async_handle_async_webrtc_offer("offer", "s1", MagicMock())
    provider.async_handle_async_webrtc_offer.assert_awaited_once()
    assert camera.is_streaming
    with pytest.raises(HomeAssistantError, match="another screen"):
        await camera.async_handle_async_webrtc_offer("offer", "s2", MagicMock())

    camera.close_webrtc_session("s1")
    assert "stop" not in client.calls
    await asyncio.sleep(0.15)
    assert client.calls.count("stop") == 1
    assert not camera.is_streaming


async def test_time_limit(hass, provider):
    """The limit ends the view, tells the viewer, and refuses a quick retry."""
    client = _Client()
    camera = _camera(hass, client)
    send = MagicMock()
    with patch.object(camera_module, "MAX_VIEW_SECONDS", 0):
        await camera.async_handle_async_webrtc_offer("offer", "s1", send)
        await asyncio.sleep(0.1)
    assert client.calls.count("stop") == 1
    assert isinstance(send.call_args.args[0], WebRTCError)
    with pytest.raises(HomeAssistantError, match="battery"):
        await camera.async_handle_async_webrtc_offer("offer", "s2", MagicMock())


async def test_removal_stops_view(hass, provider):
    """Unloading the integration ends an open live view."""
    client = _Client()
    camera = _camera(hass, client)
    await camera.async_handle_async_webrtc_offer("offer", "s1", MagicMock())
    await camera._shut_down()
    assert client.calls.count("stop") == 1
