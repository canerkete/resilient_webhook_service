"""Polling catch-up for webhooks that never arrived.

Webhook delivery is best-effort. Senders retry a handful of times over a few
minutes and then drop the event permanently; a deploy, a 30-second outage or a
misrouted DNS record is enough to lose it. If the only way an event can reach
you is the webhook, your delivery guarantee is the sender's retry policy.

So the service periodically asks the upstream what happened in the last window,
compares against what it has stored, and ingests the difference. Recovered
events go through the same pipeline, so they are deduplicated identically and
a late webhook arriving afterwards is suppressed rather than double-processed.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Protocol

from .models import Event, IngestPath, utcnow
from .pipeline import Pipeline


class CatchUpSource(Protocol):
    """Upstreams differ; all that is needed is 'what happened since T'."""

    name: str

    async def fetch_since(self, since) -> list[Event]: ...


class HttpCatchUpSource:
    """Generic catch-up source: GET a "list events since T" endpoint.

    Most providers expose one (Close.io `/event/`, Stripe `/v1/events`, GitHub
    `/repos/../events`); they differ only in the query parameter and where the
    array sits in the response, so both are configurable rather than hardcoded.
    """

    def __init__(
        self,
        url: str,
        name: str = "http-catch-up",
        since_param: str = "since",
        items_key: str = "data",
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
    ):
        self.url = url
        self.name = name
        self.since_param = since_param
        self.items_key = items_key
        self.headers = headers or {}
        self.timeout = timeout

    async def fetch_since(self, since) -> list[Event]:
        import httpx  # imported here so the core has no hard HTTP dependency

        async with httpx.AsyncClient(timeout=self.timeout) as client:
            response = await client.get(
                self.url,
                params={self.since_param: since.isoformat()},
                headers=self.headers,
            )
            response.raise_for_status()
            body = response.json()

        items = body.get(self.items_key, []) if isinstance(body, dict) else body
        events = []
        for item in items:
            try:
                events.append(Event.from_payload(self.name, item))
            except ValueError:
                continue  # an event with no stable id cannot be deduplicated
        return events


class Reconciler:
    def __init__(
        self,
        pipeline: Pipeline,
        source: CatchUpSource,
        interval_seconds: int,
        lookback_seconds: int,
    ):
        self.pipeline = pipeline
        self.source = source
        self.interval = interval_seconds
        self.lookback = lookback_seconds
        self.runs = 0
        self.recovered = 0
        self.last_error = ""

    async def run_once(self) -> int:
        """One catch-up sweep. Returns how many events were recovered."""
        self.runs += 1
        try:
            since = utcnow() - timedelta(seconds=self.lookback)
            candidates: list[Event] = await self.source.fetch_since(since)
        except Exception as exc:  # noqa: BLE001 - upstream being down is expected
            self.last_error = f"{type(exc).__name__}: {exc}"
            return 0

        if not candidates:
            return 0

        # One query instead of one per event: the window is mostly events we
        # already have, and the point of reconciling is to be cheap enough to
        # run often.
        known = await self.pipeline.store.known_ids([e.event_id for e in candidates])
        missing = [e for e in candidates if e.event_id not in known]

        recovered = 0
        for event in missing:
            result = await self.pipeline.ingest(event, IngestPath.RECONCILER)
            if result.accepted:
                recovered += 1

        self.recovered += recovered
        return recovered

    async def run_forever(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.interval)
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - never kill the loop
                self.last_error = f"{type(exc).__name__}: {exc}"

    def stats(self) -> dict:
        return {
            "source": self.source.name,
            "runs": self.runs,
            "recovered": self.recovered,
            "interval_seconds": self.interval,
            "lookback_seconds": self.lookback,
            "last_error": self.last_error or None,
        }
