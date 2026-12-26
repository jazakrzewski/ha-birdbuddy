"""Starts, keeps and stops a feeder's live view."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from birdbuddy.client import BirdBuddy

from .const import LOGGER

# How long to wait for the feeder to start, and how often to ask.
START_SECONDS = 60
POLL_SECONDS = 1.5
# Failed requests in a row that are tolerated while starting or watching.
MAX_FAILURES = 4

_WATCHING = """
  id state createdByDifferentSession
  webRtcConfig { wssUrl iceServers { urls username credential ttl } }"""
_OUTCOME = f"""
  __typename
  ... on WatchingActiveResult {{ watching {{ {_WATCHING} }} }}
  ... on WatchingStartInProgressResult {{ watching {{ {_WATCHING} }} }}
  ... on WatchingFailedResult {{ failedReason }}"""

START = f"""mutation start($in: StartWatchingInput!) {{
  watchingStartV2(startWatchingInput: $in) {{ {_OUTCOME} }} }}"""
CHECK = f"""mutation poll($in: StartWatchingInput!) {{
  watchingStartCheck(startWatchingInput: $in) {{ {_OUTCOME} }} }}"""
KEEP = "mutation keep { watchingActiveKeep { id state } }"
STOP = "mutation stop { watchingActiveStop { id state } }"
COOLDOWN = "mutation cooldown { watchingCooldown { __typename } }"

_ENDED = ("ENDED", "ENDING", "FAILED", "TIMEOUT")
_REASONS = {
    "DEEP_SLEEP": "The feeder is asleep for the night. Try again after sunrise.",
    "OFFLINE": "The feeder is offline.",
    "OFF_GRID": "The feeder is in off-grid mode, which has no live view.",
}


class LiveViewError(Exception):
    """The live view did not start. The message is safe to show to the viewer."""


class LiveView:
    """One feeder's live view."""

    def __init__(self, client: BirdBuddy, feeder_id: str) -> None:
        """Initialize without contacting the feeder.

        Args:
            client: The authenticated Bird Buddy API client.
            feeder_id: The feeder to watch.
        """
        self._client = client
        self._variables = {"in": {"feederId": feeder_id}}
        self._ours = False

    async def _call(self, query: str, variables: dict | None = None) -> dict[str, Any]:
        """Run one request and return its only field.

        Args:
            query: The GraphQL request.
            variables: The request's variables, if it has any.

        Returns:
            The content of the requested field.
        """
        data = await self._client._make_request(query=query, variables=variables)
        return next(iter(data.values()))

    async def start(self) -> dict[str, Any]:
        """Start a live view.

        Returns:
            The WebRTC details of the running live view.

        Raises:
            LiveViewError: If the live view did not start.
        """
        self._ours = False
        try:
            return await self._start()
        except BaseException as err:
            # Only stop a view this entity started, never one open in the app
            if self._ours:
                await self.stop()
            if isinstance(err, LiveViewError) or not isinstance(err, Exception):
                raise
            LOGGER.debug("Live view failed with %s", type(err).__name__)
            msg = "Bird Buddy's server returned an error."
            raise LiveViewError(msg) from err

    async def _start(self) -> dict[str, Any]:
        """Ask for a live view and wait until the feeder is streaming.

        Returns:
            The WebRTC details of the running live view.

        Raises:
            LiveViewError: If the feeder took too long.
        """
        deadline = time.monotonic() + START_SECONDS
        result = await self._call(START, self._variables)
        while (config := self._config_from(result)) is None:
            if time.monotonic() > deadline:
                msg = "The feeder took too long to start its live view."
                raise LiveViewError(msg)
            result = await self._check()
        return config

    def _config_from(self, result: dict[str, Any]) -> dict[str, Any] | None:
        """Read the WebRTC details from a start result.

        Args:
            result: The outcome Bird Buddy reported.

        Returns:
            The WebRTC details, or None while the feeder is still starting.

        Raises:
            LiveViewError: If the live view was refused.
        """
        if result.get("__typename") == "WatchingFailedResult":
            reason = str(result.get("failedReason"))
            msg = _REASONS.get(reason, f"Bird Buddy refused the live view: {reason}")
            raise LiveViewError(msg)
        watching = result.get("watching") or {}
        if watching.get("createdByDifferentSession"):
            self._ours = False
            msg = "The live view is already open in the Bird Buddy app."
            raise LiveViewError(msg)
        self._ours = True
        state = watching.get("state")
        if state in _ENDED:
            msg = "The feeder did not start its live view."
            raise LiveViewError(msg)
        return watching.get("webRtcConfig") if state == "ACTIVE" else None

    async def _check(self) -> dict[str, Any]:
        """Ask again after a pause, tolerating a few server hiccups.

        Returns:
            The outcome Bird Buddy reported.

        Raises:
            LiveViewError: If the server keeps failing.
        """
        for _ in range(MAX_FAILURES + 1):
            await asyncio.sleep(POLL_SECONDS)
            try:
                return await self._call(CHECK, self._variables)
            except Exception as err:  # noqa: BLE001
                LOGGER.debug("Asking again after %s", type(err).__name__)
        msg = "Bird Buddy's server is not answering."
        raise LiveViewError(msg)

    async def keep(self) -> bool:
        """Tell Bird Buddy somebody is still watching.

        Returns:
            False once the live view has ended.
        """
        return (await self._call(KEEP)).get("state") not in _ENDED

    async def stop(self) -> None:
        """End the live view, so the feeder can detect birds and sleep again."""
        for query in (STOP, STOP, COOLDOWN):
            try:
                await self._call(query)
            except Exception as err:  # noqa: BLE001
                LOGGER.debug("Stopping failed with %s", type(err).__name__)
            else:
                return
        LOGGER.warning("Could not confirm that the Bird Buddy live view ended")
