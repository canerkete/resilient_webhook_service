"""A downstream that can be made to fail on command.

It records every successful receipt, so counting receipts against distinct
event ids is what proves the exactly-once claim rather than asserting it.
"""

from __future__ import annotations

import random

from src.models import Event


class SinkDown(Exception):
    pass


class FlakySink:
    def __init__(self, name: str = "flaky-sink", fail_rate: float = 0.0, seed: int = 7):
        self.name = name
        self.fail_rate = fail_rate
        self.rng = random.Random(seed)
        self.down = False
        self.received: list[str] = []   # every successful receipt, duplicates included
        self.failures = 0

    async def send(self, event: Event) -> None:
        if self.down:
            self.failures += 1
            raise SinkDown("sink is in an outage window")
        if self.rng.random() < self.fail_rate:
            self.failures += 1
            raise SinkDown("transient downstream error")
        self.received.append(event.event_id)

    @property
    def distinct_received(self) -> int:
        return len(set(self.received))

    @property
    def duplicate_receipts(self) -> int:
        return len(self.received) - self.distinct_received
