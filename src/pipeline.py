"""The ingest path, shared by the HTTP endpoint and the reconciler.

    cache check -> database claim -> fan out to sinks -> record outcome

Both entry points run this same function, which is why the reconciler cannot
introduce duplicates: an event it recovers is claimed against the same table a
webhook would have claimed it against.
"""

from __future__ import annotations

import json
from datetime import datetime

from .cache import DedupeCache
from .config import Settings
from .delivery import Sink, deliver_with_retry
from .models import Event, IngestPath, IngestResult, IngestStatus
from .store import EventStore


class Pipeline:
    def __init__(
        self,
        store: EventStore,
        sinks: list[Sink],
        settings: Settings,
        cache: DedupeCache | None = None,
    ):
        self.store = store
        self.sinks = sinks
        self.settings = settings
        self.cache = cache or DedupeCache(
            settings.DEDUPE_CACHE_TTL_SECONDS, settings.DEDUPE_CACHE_MAX_ENTRIES
        )
        self.counters = {
            "received": 0,
            "duplicates_suppressed": 0,
            "delivered": 0,
            "dead_lettered": 0,
            "recovered_by_reconciler": 0,
        }

    async def ingest(self, event: Event, path: IngestPath) -> IngestResult:
        self.counters["received"] += 1

        if await self.cache.seen(event.event_id):
            self.counters["duplicates_suppressed"] += 1
            return IngestResult(IngestStatus.DUPLICATE_CACHE, event.event_id, path)

        # Atomic: claims the id and tells us whether we were first.
        if not await self.store.claim(event, path):
            await self.cache.remember(event.event_id)
            self.counters["duplicates_suppressed"] += 1
            return IngestResult(IngestStatus.DUPLICATE_DB, event.event_id, path)

        await self.cache.remember(event.event_id)
        if path is IngestPath.RECONCILER:
            self.counters["recovered_by_reconciler"] += 1

        # The event is durable now, so a sink failure can never lose it.
        failures, attempts = [], 0
        for sink in self.sinks:
            outcome = await deliver_with_retry(
                sink,
                event,
                self.settings.DELIVERY_MAX_ATTEMPTS,
                self.settings.DELIVERY_BASE_BACKOFF_SECONDS,
                self.settings.DELIVERY_MAX_BACKOFF_SECONDS,
            )
            attempts = max(attempts, outcome.attempts)
            await self.store.record_delivery(
                event.event_id,
                outcome.sink,
                "delivered" if outcome.ok else "dead_lettered",
                outcome.attempts,
                outcome.last_error,
            )
            if not outcome.ok:
                failures.append(outcome)
                await self.store.dead_letter(
                    event, outcome.sink, outcome.attempts, outcome.last_error
                )

        if failures:
            self.counters["dead_lettered"] += 1
            return IngestResult(
                IngestStatus.DEAD_LETTERED,
                event.event_id,
                path,
                attempts,
                detail="; ".join(f"{f.sink}: {f.last_error}" for f in failures),
            )

        self.counters["delivered"] += 1
        return IngestResult(IngestStatus.DELIVERED, event.event_id, path, attempts)

    async def replay_dead_letters(self) -> dict[str, int]:
        """Re-attempt everything a sink previously refused.

        This is why dead-lettering is not the same as dropping: once the sink is
        healthy the parked events are still on disk with their full payload and
        can be pushed through without asking the upstream for anything.
        """
        by_name = {sink.name: sink for sink in self.sinks}
        replayed = failed = 0

        for row in await self.store.list_dead_letters():
            sink = by_name.get(row["sink"])
            stored = await self.store.get_event(row["event_id"])
            if sink is None or stored is None:
                failed += 1
                continue

            event = Event(
                event_id=stored["event_id"],
                source=stored["source"],
                type=stored["type"],
                occurred_at=datetime.fromisoformat(stored["occurred_at"]),
                payload=json.loads(stored["payload"]),
            )
            outcome = await deliver_with_retry(
                sink,
                event,
                self.settings.DELIVERY_MAX_ATTEMPTS,
                self.settings.DELIVERY_BASE_BACKOFF_SECONDS,
                self.settings.DELIVERY_MAX_BACKOFF_SECONDS,
            )
            await self.store.record_delivery(
                event.event_id,
                outcome.sink,
                "delivered" if outcome.ok else "dead_lettered",
                outcome.attempts,
                outcome.last_error,
            )
            if outcome.ok:
                await self.store.clear_dead_letter(event.event_id, outcome.sink)
                self.counters["dead_lettered"] -= 1
                self.counters["delivered"] += 1
                replayed += 1
            else:
                failed += 1

        return {"replayed": replayed, "still_failing": failed}

    def metrics(self) -> dict:
        return {**self.counters, "cache": self.cache.stats()}
