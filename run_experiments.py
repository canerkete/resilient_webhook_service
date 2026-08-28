#!/usr/bin/env python3
"""Measure the delivery guarantee instead of claiming it.

Every scenario drives the real pipeline — same dedupe, same store, same
reconciler the HTTP service uses. The upstream and the downstream are fakes so
that failures can be injected on demand, deterministically.

    python run_experiments.py

Writes results/results.json and prints a table.
"""

from __future__ import annotations

import asyncio
import json
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from harness.sink import FlakySink
from harness.upstream import FakeUpstream
from src.config import Settings
from src.models import IngestPath
from src.pipeline import Pipeline
from src.reconciler import Reconciler
from src.store import EventStore

N_EVENTS = 1_000
SEED = 20260828
RESULTS_DIR = Path(__file__).parent / "results"


@dataclass
class Scenario:
    key: str
    label: str
    question: str
    drop_rate: float = 0.0
    duplicate_rate: float = 0.0
    sink_fail_rate: float = 0.0
    outage: tuple[float, float] | None = None  # fraction of the stream the sink is down
    reconcile: bool = True
    replay: bool = True


SCENARIOS: list[Scenario] = [
    Scenario(
        "baseline", "Baseline (no faults)",
        "Does the happy path work at all?",
    ),
    Scenario(
        "drops_unreconciled", "20% webhooks dropped — reconciler OFF",
        "What does a webhook-only design actually cost you?",
        drop_rate=0.20, reconcile=False,
    ),
    Scenario(
        "drops_reconciled", "20% webhooks dropped — reconciler ON",
        "Does polling catch-up recover them?",
        drop_rate=0.20, reconcile=True,
    ),
    Scenario(
        "duplicate_storm", "30% of webhooks redelivered",
        "Does an at-least-once sender cause double-processing?",
        duplicate_rate=0.30,
    ),
    Scenario(
        "sink_outage", "Downstream down mid-stream — no replay",
        "Where do events go when the downstream is dead?",
        outage=(0.40, 0.55), replay=False,
    ),
    Scenario(
        "sink_outage_replayed", "Downstream down mid-stream — dead letters replayed",
        "Can the parked events be recovered without asking upstream again?",
        outage=(0.40, 0.55), replay=True,
    ),
    Scenario(
        "combined", "Everything at once",
        "Do the mechanisms still hold when the failures overlap?",
        drop_rate=0.20, duplicate_rate=0.30, sink_fail_rate=0.10,
        outage=(0.40, 0.55), reconcile=True, replay=True,
    ),
]


def fast_settings(db_path: Path) -> Settings:
    """Production backoff is seconds; the experiment would take an hour at that
    rate, so compress the timers. Attempt counts and logic are unchanged."""
    return Settings(
        DATABASE_PATH=db_path,
        DELIVERY_MAX_ATTEMPTS=5,
        DELIVERY_BASE_BACKOFF_SECONDS=0.001,
        DELIVERY_MAX_BACKOFF_SECONDS=0.004,
        RECONCILE_LOOKBACK_SECONDS=7_200,
    )


async def run_scenario(scenario: Scenario) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "events.db"
        settings = fast_settings(db_path)

        upstream = FakeUpstream(
            N_EVENTS, scenario.drop_rate, scenario.duplicate_rate, seed=SEED
        )
        sink = FlakySink(fail_rate=scenario.sink_fail_rate, seed=SEED)
        store = await EventStore(db_path).connect()
        try:
            return await _drive(scenario, settings, upstream, sink, store)
        finally:
            # aiosqlite runs a worker thread; leaving it open on an exception
            # hangs the process instead of surfacing the error.
            await store.close()


async def _drive(scenario, settings, upstream, sink, store) -> dict:
    pipeline = Pipeline(store, [sink], settings)

    stream = upstream.webhook_stream()
    outage_from, outage_to = (
        (int(scenario.outage[0] * len(stream)), int(scenario.outage[1] * len(stream)))
        if scenario.outage
        else (-1, -1)
    )

    for index, event in enumerate(stream):
        sink.down = outage_from <= index < outage_to
        if event is None:
            continue  # dropped in transit; the service never learns of it
        await pipeline.ingest(event, IngestPath.WEBHOOK)

    sink.down = False  # the outage ends

    replayed = {"replayed": 0, "still_failing": 0}
    if scenario.replay:
        replayed = await pipeline.replay_dead_letters()

    recovered = 0
    if scenario.reconcile:
        reconciler = Reconciler(
            pipeline, upstream,
            settings.RECONCILE_INTERVAL_SECONDS,
            settings.RECONCILE_LOOKBACK_SECONDS,
        )
        recovered = await reconciler.run_once()

    counts = await store.counts()
    metrics = pipeline.metrics()

    captured = counts["events_total"]
    delivered = sink.distinct_received
    return {
        "scenario": scenario.key,
        "label": scenario.label,
        "question": scenario.question,
        "config": {
            "drop_rate": scenario.drop_rate,
            "duplicate_rate": scenario.duplicate_rate,
            "sink_fail_rate": scenario.sink_fail_rate,
            "outage": scenario.outage,
            "reconciler": scenario.reconcile,
            "replay_dead_letters": scenario.replay,
        },
        "emitted": N_EVENTS,
        "webhook_posts": upstream.webhook_attempts,
        "dropped_in_transit": upstream.dropped,
        "captured": captured,
        "lost": N_EVENTS - captured,
        "capture_rate": round(captured / N_EVENTS, 4),
        "recovered_by_reconciler": recovered,
        "duplicates_suppressed": metrics["duplicates_suppressed"],
        "duplicate_receipts_at_sink": sink.duplicate_receipts,
        "delivered_distinct": delivered,
        "delivery_rate": round(delivered / N_EVENTS, 4),
        "dead_letters_open": counts["dead_letters"],
        "dead_letters_replayed": replayed["replayed"],
        "sink_failures": sink.failures,
        "cache_hit_rate": metrics["cache"]["hit_rate"],
    }


def print_table(rows: list[dict]) -> None:
    header = f"{'scenario':<34}{'captured':>10}{'lost':>7}{'delivered':>11}{'dupes':>7}{'DLQ':>6}"
    print("\n" + header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r['scenario']:<34}"
            f"{r['capture_rate']*100:>9.1f}%"
            f"{r['lost']:>7}"
            f"{r['delivery_rate']*100:>10.1f}%"
            f"{r['duplicate_receipts_at_sink']:>7}"
            f"{r['dead_letters_open']:>6}"
        )
    print(f"\n{N_EVENTS} events per scenario, seed {SEED}.")


async def main() -> None:
    rows = []
    for scenario in SCENARIOS:
        print(f"running {scenario.key} ...", flush=True)
        rows.append(await run_scenario(scenario))

    RESULTS_DIR.mkdir(exist_ok=True)
    out = RESULTS_DIR / "results.json"
    out.write_text(
        json.dumps({"n_events": N_EVENTS, "seed": SEED, "scenarios": rows}, indent=2)
    )
    print_table(rows)
    print(f"wrote {out}")


if __name__ == "__main__":
    asyncio.run(main())
