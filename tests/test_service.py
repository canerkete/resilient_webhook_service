"""Tests for the properties the README claims.

Each test names the guarantee it defends, so a failure says which promise broke
rather than which function changed.
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest
import pytest_asyncio

from harness.sink import FlakySink
from harness.upstream import FakeUpstream
from src.config import Settings
from src.models import Event, IngestPath, IngestStatus, utcnow
from src.pipeline import Pipeline
from src.reconciler import Reconciler
from src.signature import SignatureError, sign, verify
from src.store import EventStore


def make_settings(tmp_path: Path, **overrides) -> Settings:
    return Settings(
        DATABASE_PATH=tmp_path / "events.db",
        DELIVERY_BASE_BACKOFF_SECONDS=0.001,
        DELIVERY_MAX_BACKOFF_SECONDS=0.002,
        **overrides,
    )


def make_event(n: int = 1) -> Event:
    return Event(f"evt_{n}", "test", "email.opened", utcnow(), {"id": f"evt_{n}"})


@pytest_asyncio.fixture
async def store(tmp_path):
    s = await EventStore(tmp_path / "events.db").connect()
    yield s
    await s.close()


# --------------------------------------------------------------- signatures

def test_valid_signature_passes():
    ts = str(int(time.time()))
    body = b'{"id":"evt_1"}'
    verify("secret", ts, sign("secret", ts, body), body)


def test_tampered_body_is_rejected():
    ts = str(int(time.time()))
    signature = sign("secret", ts, b'{"amount":10}')
    with pytest.raises(SignatureError):
        verify("secret", ts, signature, b'{"amount":9999}')


def test_replayed_request_is_rejected_once_stale():
    """A correct signature is not enough — an old one must still fail, or a
    captured request stays valid forever."""
    old = str(int(time.time()) - 4_000)
    body = b'{"id":"evt_1"}'
    with pytest.raises(SignatureError):
        verify("secret", old, sign("secret", old, body), body, tolerance_seconds=300)


# ------------------------------------------------------------- deduplication

@pytest.mark.asyncio
async def test_redelivery_reaches_the_sink_once(tmp_path, store):
    sink = FlakySink()
    pipeline = Pipeline(store, [sink], make_settings(tmp_path))
    event = make_event()

    first = await pipeline.ingest(event, IngestPath.WEBHOOK)
    second = await pipeline.ingest(event, IngestPath.WEBHOOK)

    assert first.status is IngestStatus.DELIVERED
    assert second.is_duplicate
    assert sink.received == [event.event_id]


@pytest.mark.asyncio
async def test_dedupe_survives_a_cold_cache(tmp_path, store):
    """The cache is per-process and empty after a restart. If it were the only
    guard, every restart would re-process whatever the sender redelivers."""
    settings = make_settings(tmp_path)
    event = make_event()

    sink_before = FlakySink()
    await Pipeline(store, [sink_before], settings).ingest(event, IngestPath.WEBHOOK)

    sink_after = FlakySink()  # fresh process, fresh cache, same database
    result = await Pipeline(store, [sink_after], settings).ingest(event, IngestPath.WEBHOOK)

    assert result.status is IngestStatus.DUPLICATE_DB
    assert sink_after.received == []


# ------------------------------------------------------------------ delivery

@pytest.mark.asyncio
async def test_transient_failures_are_retried(tmp_path, store):
    class TwiceFailing:
        name = "twice-failing"

        def __init__(self):
            self.calls = 0

        async def send(self, event):
            self.calls += 1
            if self.calls < 3:
                raise RuntimeError("boom")

    sink = TwiceFailing()
    result = await Pipeline(store, [sink], make_settings(tmp_path)).ingest(
        make_event(), IngestPath.WEBHOOK
    )
    assert result.status is IngestStatus.DELIVERED
    assert sink.calls == 3


@pytest.mark.asyncio
async def test_event_is_kept_when_the_sink_never_recovers(tmp_path, store):
    """Delivery failure must not become data loss: the event is stored and
    parked in the dead-letter queue, not dropped."""
    sink = FlakySink(fail_rate=1.0)
    settings = make_settings(tmp_path, DELIVERY_MAX_ATTEMPTS=2)
    result = await Pipeline(store, [sink], settings).ingest(make_event(), IngestPath.WEBHOOK)

    counts = await store.counts()
    assert result.status is IngestStatus.DEAD_LETTERED
    assert counts["events_total"] == 1
    assert counts["dead_letters"] == 1


@pytest.mark.asyncio
async def test_dead_letters_replay_from_disk(tmp_path, store):
    sink = FlakySink(fail_rate=1.0)
    pipeline = Pipeline(store, [sink], make_settings(tmp_path, DELIVERY_MAX_ATTEMPTS=2))
    await pipeline.ingest(make_event(), IngestPath.WEBHOOK)

    sink.fail_rate = 0.0  # downstream comes back
    assert (await pipeline.replay_dead_letters())["replayed"] == 1
    assert (await store.counts())["dead_letters"] == 0


# --------------------------------------------------------------- reconciler

@pytest.mark.asyncio
async def test_reconciler_recovers_dropped_webhooks(tmp_path, store):
    upstream = FakeUpstream(50, drop_rate=0.4, seed=1)
    sink = FlakySink()
    settings = make_settings(tmp_path, RECONCILE_LOOKBACK_SECONDS=7_200)
    pipeline = Pipeline(store, [sink], settings)

    for event in upstream.webhook_stream():
        if event is not None:
            await pipeline.ingest(event, IngestPath.WEBHOOK)

    assert upstream.dropped > 0, "seed produced no drops; the test proves nothing"
    assert sink.distinct_received == 50 - upstream.dropped

    reconciler = Reconciler(pipeline, upstream, 300, 7_200)
    assert await reconciler.run_once() == upstream.dropped
    assert sink.distinct_received == 50


@pytest.mark.asyncio
async def test_reconciler_does_not_reprocess_what_arrived(tmp_path, store):
    """It sweeps a whole time window, most of which is already handled."""
    upstream = FakeUpstream(30, drop_rate=0.0, seed=2)
    sink = FlakySink()
    pipeline = Pipeline(store, [sink], make_settings(tmp_path))

    for event in upstream.webhook_stream():
        await pipeline.ingest(event, IngestPath.WEBHOOK)

    assert await Reconciler(pipeline, upstream, 300, 7_200).run_once() == 0
    assert sink.duplicate_receipts == 0


@pytest.mark.asyncio
async def test_late_webhook_after_recovery_is_suppressed(tmp_path, store):
    """The reconciler pulled it in; the sender then finally delivers it. The
    downstream must not see it twice."""
    sink = FlakySink()
    pipeline = Pipeline(store, [sink], make_settings(tmp_path))
    event = make_event()

    await pipeline.ingest(event, IngestPath.RECONCILER)
    late = await pipeline.ingest(event, IngestPath.WEBHOOK)

    assert late.is_duplicate
    assert sink.received == [event.event_id]


# -------------------------------------------------------------------- store

@pytest.mark.asyncio
async def test_claim_is_atomic(store):
    event = make_event()
    assert await store.claim(event, IngestPath.WEBHOOK) is True
    assert await store.claim(event, IngestPath.RECONCILER) is False
