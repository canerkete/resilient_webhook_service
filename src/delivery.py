"""Downstream delivery: retry with exponential backoff, then dead-letter.

A sink is anything with `name` and `async send(event)`. Raising from `send`
means "failed, retry me". Swap in Slack, Discord, an internal API or a queue
without touching the pipeline.
"""

from __future__ import annotations

import asyncio
import random
from typing import Any, Protocol

import httpx

from .models import Event


class Sink(Protocol):
    name: str

    async def send(self, event: Event) -> None: ...


class StdoutSink:
    """Default sink so the service does something useful with no configuration."""

    name = "stdout"

    async def send(self, event: Event) -> None:
        print(f"[{self.name}] {event.type} {event.event_id}", flush=True)


class HttpSink:
    """POST the event to a URL — Slack/Discord/Teams webhooks all fit this."""

    def __init__(self, name: str, url: str, timeout: float = 10.0):
        self.name = name
        self.url = url
        self.timeout = timeout

    async def send(self, event: Event) -> None:
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            response = await client.post(
                self.url,
                json={
                    "event_id": event.event_id,
                    "source": event.source,
                    "type": event.type,
                    "occurred_at": event.occurred_at.isoformat(),
                    "payload": event.payload,
                },
            )
            response.raise_for_status()


class DeliveryOutcome:
    def __init__(self, sink: str, ok: bool, attempts: int, last_error: str = ""):
        self.sink = sink
        self.ok = ok
        self.attempts = attempts
        self.last_error = last_error


async def deliver_with_retry(
    sink: Sink,
    event: Event,
    max_attempts: int,
    base_backoff: float,
    max_backoff: float,
    sleep=asyncio.sleep,
) -> DeliveryOutcome:
    """Try `sink.send` until it succeeds or attempts run out.

    Backoff is exponential with full jitter. The jitter is not decoration: when
    a downstream comes back from an outage, un-jittered clients all retry on the
    same schedule and knock it straight back over.
    """
    last_error = ""
    for attempt in range(1, max_attempts + 1):
        try:
            await sink.send(event)
            return DeliveryOutcome(sink.name, True, attempt)
        except Exception as exc:  # noqa: BLE001 - any sink failure is retryable
            last_error = f"{type(exc).__name__}: {exc}"
            if attempt == max_attempts:
                break
            delay = min(base_backoff * (2 ** (attempt - 1)), max_backoff)
            await sleep(random.uniform(0, delay))

    return DeliveryOutcome(sink.name, False, max_attempts, last_error)
