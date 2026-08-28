"""Durable event log.

`claim()` is the load-bearing method. It inserts the event id and reports
whether the row was new, so "have I already handled this?" and "mark it
handled" happen in one atomic statement. Checking first and inserting second
would leave a window where two concurrent deliveries of the same event both
see "not seen yet" and both get processed.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import aiosqlite

from .models import Event, IngestPath, utcnow

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id    TEXT PRIMARY KEY,      -- the exactly-once guarantee lives here
    source      TEXT NOT NULL,
    type        TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    ingest_path TEXT NOT NULL,
    payload     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_occurred ON events(occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_path     ON events(ingest_path);

CREATE TABLE IF NOT EXISTS deliveries (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id     TEXT NOT NULL,
    sink         TEXT NOT NULL,
    status       TEXT NOT NULL,        -- delivered | dead_lettered
    attempts     INTEGER NOT NULL,
    last_error   TEXT,
    completed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_event  ON deliveries(event_id);
CREATE INDEX IF NOT EXISTS idx_deliveries_status ON deliveries(status);

CREATE TABLE IF NOT EXISTS dead_letters (
    event_id   TEXT NOT NULL,
    sink       TEXT NOT NULL,
    attempts   INTEGER NOT NULL,
    last_error TEXT,
    payload    TEXT NOT NULL,
    failed_at  TEXT NOT NULL,
    PRIMARY KEY (event_id, sink)
);
"""


class EventStore:
    def __init__(self, path: Path | str):
        self.path = str(path)
        self._db: aiosqlite.Connection | None = None

    async def connect(self) -> "EventStore":
        self._db = await aiosqlite.connect(self.path)
        self._db.row_factory = aiosqlite.Row
        # WAL lets the reconciler read while the webhook path writes.
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.executescript(SCHEMA)
        await self._db.commit()
        return self

    async def close(self) -> None:
        if self._db:
            await self._db.close()
            self._db = None

    @property
    def db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("EventStore.connect() was never awaited")
        return self._db

    async def claim(self, event: Event, path: IngestPath) -> bool:
        """Insert the event. True if it was new, False if already recorded."""
        cursor = await self.db.execute(
            "INSERT OR IGNORE INTO events "
            "(event_id, source, type, occurred_at, received_at, ingest_path, payload) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                event.event_id,
                event.source,
                event.type,
                event.occurred_at.isoformat(),
                utcnow().isoformat(),
                path.value,
                event.payload_json(),
            ),
        )
        await self.db.commit()
        return cursor.rowcount == 1

    async def record_delivery(
        self, event_id: str, sink: str, status: str, attempts: int, last_error: str = ""
    ) -> None:
        await self.db.execute(
            "INSERT INTO deliveries (event_id, sink, status, attempts, last_error, completed_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (event_id, sink, status, attempts, last_error or None, utcnow().isoformat()),
        )
        await self.db.commit()

    async def dead_letter(
        self, event: Event, sink: str, attempts: int, last_error: str
    ) -> None:
        """Park an event a sink refused. Nothing is dropped silently — the row
        stays queryable so it can be replayed once the sink is healthy."""
        await self.db.execute(
            "INSERT OR REPLACE INTO dead_letters "
            "(event_id, sink, attempts, last_error, payload, failed_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                event.event_id,
                sink,
                attempts,
                last_error,
                event.payload_json(),
                utcnow().isoformat(),
            ),
        )
        await self.db.commit()

    async def known_ids(self, event_ids: list[str]) -> set[str]:
        """Which of these have we already stored? Used by the reconciler to
        narrow a catch-up window to the genuinely missing events."""
        if not event_ids:
            return set()
        found: set[str] = set()
        for i in range(0, len(event_ids), 500):  # stay under SQLite's variable cap
            chunk = event_ids[i : i + 500]
            placeholders = ",".join("?" * len(chunk))
            async with self.db.execute(
                f"SELECT event_id FROM events WHERE event_id IN ({placeholders})", chunk
            ) as cur:
                async for row in cur:
                    found.add(row["event_id"])
        return found

    async def list_dead_letters(self) -> list[dict]:
        async with self.db.execute(
            "SELECT event_id, sink, attempts, last_error, payload FROM dead_letters"
        ) as cur:
            return [dict(row) async for row in cur]

    async def clear_dead_letter(self, event_id: str, sink: str) -> None:
        await self.db.execute(
            "DELETE FROM dead_letters WHERE event_id = ? AND sink = ?", (event_id, sink)
        )
        await self.db.commit()

    async def get_event(self, event_id: str) -> dict | None:
        async with self.db.execute(
            "SELECT event_id, source, type, occurred_at, payload FROM events WHERE event_id = ?",
            (event_id,),
        ) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None

    async def counts(self) -> dict[str, Any]:
        async def scalar(sql: str, *args) -> int:
            async with self.db.execute(sql, args) as cur:
                row = await cur.fetchone()
                return row[0] if row else 0

        return {
            "events_total": await scalar("SELECT COUNT(*) FROM events"),
            "events_via_webhook": await scalar(
                "SELECT COUNT(*) FROM events WHERE ingest_path = ?", IngestPath.WEBHOOK.value
            ),
            "events_via_reconciler": await scalar(
                "SELECT COUNT(*) FROM events WHERE ingest_path = ?",
                IngestPath.RECONCILER.value,
            ),
            "deliveries_ok": await scalar(
                "SELECT COUNT(*) FROM deliveries WHERE status = 'delivered'"
            ),
            "dead_letters": await scalar("SELECT COUNT(*) FROM dead_letters"),
        }

    async def recent(self, limit: int = 20) -> list[dict]:
        async with self.db.execute(
            "SELECT event_id, source, type, occurred_at, received_at, ingest_path "
            "FROM events ORDER BY received_at DESC LIMIT ?",
            (limit,),
        ) as cur:
            return [dict(row) async for row in cur]
