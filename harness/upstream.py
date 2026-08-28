"""A fake upstream that misbehaves on purpose.

Real webhook senders drop events during outages and redeliver events they are
not sure landed. Both are normal, and a service is only as reliable as its
behaviour when they happen — so the harness reproduces them deterministically
(seeded RNG) instead of waiting to find out in production.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from src.models import Event, utcnow


class FakeUpstream:
    """Generates events, delivers some of them by webhook, and keeps a full
    ledger that the reconciler can query — exactly the shape of a real provider
    that has both webhooks and a "list events since T" endpoint."""

    name = "fake-upstream"

    EVENT_TYPES = ("email.opened", "email.clicked", "lead.created", "deal.updated")

    def __init__(
        self,
        n_events: int,
        drop_rate: float = 0.0,
        duplicate_rate: float = 0.0,
        seed: int = 20260828,
        window_seconds: int = 1_800,
    ):
        self.rng = random.Random(seed)
        self.drop_rate = drop_rate
        self.duplicate_rate = duplicate_rate
        self.ledger: list[Event] = []
        self.webhook_attempts = 0
        self.dropped = 0

        base = utcnow() - timedelta(seconds=window_seconds)
        for i in range(n_events):
            self.ledger.append(
                Event(
                    event_id=f"evt_{i:06d}",
                    source=self.name,
                    type=self.rng.choice(self.EVENT_TYPES),
                    occurred_at=base + timedelta(seconds=i * window_seconds / max(n_events, 1)),
                    payload={
                        "id": f"evt_{i:06d}",
                        "lead_id": f"lead_{self.rng.randint(1, 200):04d}",
                        "subject": f"Follow-up #{i}",
                    },
                )
            )

    def webhook_stream(self) -> list[Event | None]:
        """The sequence of POSTs the upstream would make.

        `None` marks an event the upstream decided to send but that never
        arrived — the drop is invisible to the receiver, which is precisely why
        it cannot be detected without reconciling.
        """
        stream: list[Event | None] = []
        for event in self.ledger:
            if self.rng.random() < self.drop_rate:
                self.dropped += 1
                stream.append(None)
                continue
            stream.append(event)
            # At-least-once senders redeliver when an ACK is slow or lost.
            if self.rng.random() < self.duplicate_rate:
                stream.append(event)
        self.webhook_attempts = sum(1 for e in stream if e is not None)
        return stream

    async def fetch_since(self, since: datetime) -> list[Event]:
        """The catch-up endpoint the reconciler polls."""
        return [e for e in self.ledger if e.occurred_at >= since]
