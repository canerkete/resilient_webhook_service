"""Event and result types shared by the ingest path and the reconciler."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Event:
    """One upstream occurrence.

    `event_id` is the deduplication key and must be stable across redeliveries:
    if the upstream sends the same occurrence twice it has to carry the same id
    both times, or no amount of downstream logic can tell a retry from a genuine
    second event.
    """

    event_id: str
    source: str
    type: str
    occurred_at: datetime
    payload: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_payload(cls, source: str, body: dict[str, Any]) -> "Event":
        event_id = body.get("id") or body.get("event_id")
        if not event_id:
            raise ValueError("payload has no 'id' / 'event_id' field to deduplicate on")

        raw_ts = body.get("occurred_at") or body.get("timestamp")
        if isinstance(raw_ts, str):
            occurred_at = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        elif isinstance(raw_ts, (int, float)):
            occurred_at = datetime.fromtimestamp(raw_ts, tz=timezone.utc)
        else:
            occurred_at = utcnow()

        return cls(
            event_id=str(event_id),
            source=source,
            type=str(body.get("type", "unknown")),
            occurred_at=occurred_at,
            payload=body,
        )

    def payload_json(self) -> str:
        return json.dumps(self.payload, default=str, separators=(",", ":"))


class IngestPath(str, Enum):
    """How an event reached us — the whole point of the experiments is to show
    how much traffic each path is responsible for."""

    WEBHOOK = "webhook"
    RECONCILER = "reconciler"


class IngestStatus(str, Enum):
    DELIVERED = "delivered"          # accepted, and every sink took it
    DEAD_LETTERED = "dead_lettered"  # accepted, but a sink exhausted its retries
    DUPLICATE_CACHE = "duplicate_cache"  # suppressed without touching the database
    DUPLICATE_DB = "duplicate_db"        # suppressed by the primary key
    REJECTED = "rejected"                # bad signature or unparseable body


@dataclass
class IngestResult:
    status: IngestStatus
    event_id: str
    path: IngestPath
    attempts: int = 0
    detail: str = ""

    @property
    def is_duplicate(self) -> bool:
        return self.status in (IngestStatus.DUPLICATE_CACHE, IngestStatus.DUPLICATE_DB)

    @property
    def accepted(self) -> bool:
        return self.status in (IngestStatus.DELIVERED, IngestStatus.DEAD_LETTERED)
