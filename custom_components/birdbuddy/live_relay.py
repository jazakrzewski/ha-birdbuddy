"""Signaling relay between go2rtc and Amazon, reachable from this machine only.

It carries connection messages, never video. It is needed because:
- go2rtc 1.11.0 gives up on Amazon's empty keep-alive messages (pull request 2901).
- go2rtc does not tell the feeder it may answer right away, which can delay the start
  by about 10 seconds (pull request 2920). Dashboards give up after 20 seconds.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
import secrets

from aiohttp import ClientSession, ClientWebSocketResponse, WSMsgType, web
from yarl import URL

from .const import LOGGER


def prepare_offer(text: str) -> str:
    """Mark an offer so that the feeder can answer before listing its addresses."""
    message = json.loads(text)
    if message.get("action") != "SDP_OFFER":
        return text
    offer = json.loads(base64.b64decode(message["messagePayload"]))
    if not re.search(r"a=ice-options:.*trickle", offer["sdp"]):
        offer["sdp"] = re.sub(
            r"^m=", "a=ice-options:trickle\r\nm=", offer["sdp"], count=1, flags=re.M
        )
    message["messagePayload"] = base64.b64encode(json.dumps(offer).encode()).decode()
    return json.dumps(message)


class FeederMessages:
    """Drops empty messages, and holds back addresses that arrive before the answer."""

    def __init__(self) -> None:
        """Start before the answer."""
        self._answered = False
        self._early: list[str] = []

    def accept(self, text: str) -> list[str]:
        """Return the messages go2rtc should get now."""
        if not text.strip():
            return []
        try:
            kind = json.loads(text).get("messageType")
        except (ValueError, AttributeError):
            return []
        if kind == "ICE_CANDIDATE" and not self._answered:
            self._early.append(text)
            return []
        if kind != "SDP_ANSWER":
            return [text]
        self._answered = True
        ready, self._early = [text, *self._early], []
        return ready


class SignalingRelay:
    """Listens on 127.0.0.1 with a random path while a live view is open."""

    def __init__(self, session: ClientSession) -> None:
        """Remember the HTTP session."""
        self._session = session
        self._runner: web.AppRunner | None = None
        self._target = ""

    async def start(self, target: str) -> str:
        """Start relaying to the signed address and return the local address."""
        self._target = target
        path = "/" + secrets.token_hex(16)
        app = web.Application()
        app.router.add_get(path, self._handle)
        self._runner = web.AppRunner(app, access_log=None, shutdown_timeout=1)
        await self._runner.setup()
        await web.TCPSite(self._runner, "127.0.0.1", 0).start()
        return f"ws://127.0.0.1:{self._runner.addresses[0][1]}{path}"

    async def stop(self) -> None:
        """Stop listening."""
        runner, self._runner = self._runner, None
        if runner:
            await runner.cleanup()

    async def _handle(self, request: web.Request) -> web.WebSocketResponse:
        """Connect go2rtc to the feeder's signaling."""
        down = web.WebSocketResponse()
        await down.prepare(request)
        try:
            # encoded=True keeps the address exactly as Amazon signed it
            async with self._session.ws_connect(URL(self._target, encoded=True)) as up:
                await self._pump(down, up)
        except Exception as err:  # noqa: BLE001
            # The error's text could hold the signed address, so log its type only
            LOGGER.debug("Signaling ended with %s", type(err).__name__)
        finally:
            await down.close()
        return down

    async def _pump(
        self, down: web.WebSocketResponse, up: ClientWebSocketResponse
    ) -> None:
        """Pass messages both ways until either side closes."""
        messages = FeederMessages()

        async def to_feeder() -> None:
            async for message in down:
                if message.type is WSMsgType.TEXT:
                    await up.send_str(prepare_offer(message.data))

        async def to_go2rtc() -> None:
            async for message in up:
                if message.type is WSMsgType.TEXT:
                    for text in messages.accept(message.data):
                        await down.send_str(text)

        tasks = [asyncio.ensure_future(to_feeder()), asyncio.ensure_future(to_go2rtc())]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
