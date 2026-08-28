"""In-memory TTL cache in front of the deduplication table.

This cache is an optimisation, never the guarantee. It is per-process, so two
replicas do not share it, and it is empty after a restart — exactly the moments
when duplicates are most likely. The database primary key is what actually
enforces exactly-once; this only keeps the common case off the disk.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict


class DedupeCache:
    def __init__(self, ttl_seconds: int, max_entries: int, clock=None):
        self._ttl = ttl_seconds
        self._max = max_entries
        self._clock = clock or asyncio.get_event_loop
        self._entries: OrderedDict[str, float] = OrderedDict()
        self._lock = asyncio.Lock()
        self.hits = 0
        self.misses = 0

    def _now(self) -> float:
        loop = self._clock
        return loop().time() if callable(loop) else loop.time()

    async def seen(self, event_id: str) -> bool:
        async with self._lock:
            self._evict_expired()
            if event_id in self._entries:
                self.hits += 1
                self._entries.move_to_end(event_id)
                return True
            self.misses += 1
            return False

    async def remember(self, event_id: str) -> None:
        async with self._lock:
            self._entries[event_id] = self._now()
            self._entries.move_to_end(event_id)
            while len(self._entries) > self._max:
                self._entries.popitem(last=False)  # oldest out first

    def _evict_expired(self) -> None:
        cutoff = self._now() - self._ttl
        while self._entries:
            oldest_id, ts = next(iter(self._entries.items()))
            if ts >= cutoff:
                break
            del self._entries[oldest_id]

    def stats(self) -> dict:
        looked_up = self.hits + self.misses
        return {
            "entries": len(self._entries),
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": round(self.hits / looked_up, 4) if looked_up else 0.0,
            "ttl_seconds": self._ttl,
        }
