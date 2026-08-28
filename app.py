"""HTTP entrypoint.

The endpoint verifies the signature, parses the body and hands off to the same
Pipeline the experiments exercise. It returns 202 immediately: a webhook sender
treats a slow response as a failure and retries, so acknowledging before the
downstream work is what keeps the sender from producing the duplicate storm.
Durability is already guaranteed at that point — the event is on disk.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse

from src.config import BASE_DIR, settings
from src.delivery import HttpSink, StdoutSink
from src.models import Event, IngestPath, utcnow
from src.pipeline import Pipeline
from src.reconciler import HttpCatchUpSource, Reconciler
from src.signature import SignatureError, verify
from src.store import EventStore
import os


def build_sinks() -> list:
    """Configured from the environment so adding a destination is a deploy,
    not a code change."""
    sinks = []
    for name, env in (("slack", "SLACK_WEBHOOK_URL"), ("discord", "DISCORD_WEBHOOK_URL")):
        url = os.getenv(env, "").strip()
        if url:
            sinks.append(HttpSink(name, url))
    forward = os.getenv("FORWARD_URL", "").strip()
    if forward:
        sinks.append(HttpSink("forward", forward))
    return sinks or [StdoutSink()]


def build_catch_up_source() -> HttpCatchUpSource | None:
    """The reconciler needs somewhere to ask 'what happened since T'. Point
    CATCH_UP_URL at the provider's event-list endpoint to enable it."""
    url = os.getenv("CATCH_UP_URL", "").strip()
    if not url:
        return None

    headers = {}
    token = os.getenv("CATCH_UP_AUTH_HEADER", "").strip()
    if token:
        headers["Authorization"] = token

    return HttpCatchUpSource(
        url,
        # Recovered events must carry the same source name a webhook would have
        # given them, or the same event looks like two different things
        # depending on which path it arrived by.
        name=os.getenv("CATCH_UP_SOURCE_NAME", "catch-up"),
        since_param=os.getenv("CATCH_UP_SINCE_PARAM", "since"),
        items_key=os.getenv("CATCH_UP_ITEMS_KEY", "data"),
        headers=headers,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.started_at = utcnow()
    app.state.store = await EventStore(settings.DATABASE_PATH).connect()
    app.state.pipeline = Pipeline(app.state.store, build_sinks(), settings)
    app.state.reconciler = None
    app.state.reconcile_task = None

    # A reconciler needs an upstream that can answer "what happened since T".
    # Without one configured the service still runs, but its guarantee is only
    # as good as the sender's retries — /health says so rather than implying
    # a safety net that isn't there.
    source = getattr(app.state, "catch_up_source", None) or build_catch_up_source()
    if settings.RECONCILE_ENABLED and source is not None:
        app.state.reconciler = Reconciler(
            app.state.pipeline, source,
            settings.RECONCILE_INTERVAL_SECONDS,
            settings.RECONCILE_LOOKBACK_SECONDS,
        )
        app.state.reconcile_task = asyncio.create_task(app.state.reconciler.run_forever())

    yield

    if app.state.reconcile_task:
        app.state.reconcile_task.cancel()
        try:
            await app.state.reconcile_task
        except asyncio.CancelledError:
            pass
    await app.state.store.close()


app = FastAPI(
    title="Resilient Webhook Service",
    description="Webhook ingestion with deduplication, retrying delivery and polling reconciliation.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
async def dashboard():
    """The operator dashboard. Whoever is on call should be able to answer
    'is it working?' from a browser, without reading JSON or SSHing anywhere."""
    return FileResponse(BASE_DIR / "static" / "dashboard.html")


@app.get("/api/stats")
async def stats():
    """Everything the dashboard renders, in one request."""
    counters = app.state.pipeline.metrics()
    counts = await app.state.store.counts()
    reconciler = app.state.reconciler
    uptime = (utcnow() - app.state.started_at).total_seconds()

    return {
        "service": {
            "status": "healthy",
            "uptime_seconds": int(uptime),
            "signature_verification": bool(settings.WEBHOOK_SECRET),
            "sinks": [s.name for s in app.state.pipeline.sinks],
            "reconciler": reconciler.stats() if reconciler else None,
        },
        "counters": {
            "received": counters["received"],
            "delivered": counters["delivered"],
            "duplicates_suppressed": counters["duplicates_suppressed"],
            "recovered_by_reconciler": counters["recovered_by_reconciler"],
            "dead_lettered": counters["dead_lettered"],
        },
        "store": counts,
        "cache": counters["cache"],
        "recent": await app.state.store.recent(16),
        "dead_letters": (await app.state.store.list_dead_letters())[:6],
    }


@app.post("/api/replay", include_in_schema=False)
async def replay():
    """Retry everything sitting in the dead-letter queue. Wired to the button
    on the dashboard, so recovering from a downstream outage does not require
    a shell."""
    return await app.state.pipeline.replay_dead_letters()


@app.get("/health")
async def health():
    reconciler = app.state.reconciler
    return {
        "status": "healthy",
        "time": utcnow().isoformat(),
        "signature_verification": bool(settings.WEBHOOK_SECRET),
        "reconciler": reconciler.stats() if reconciler else "not configured",
        "sinks": [s.name for s in app.state.pipeline.sinks],
    }


@app.get("/metrics")
async def metrics():
    return {**app.state.pipeline.metrics(), "store": await app.state.store.counts()}


@app.get("/events/recent")
async def recent(limit: int = 20):
    return await app.state.store.recent(min(limit, 200))


@app.post("/webhook/{source}", status_code=202)
async def receive(source: str, request: Request):
    body = await request.body()

    try:
        verify(
            settings.WEBHOOK_SECRET,
            request.headers.get("x-webhook-timestamp"),
            request.headers.get("x-webhook-signature"),
            body,
            settings.SIGNATURE_TOLERANCE_SECONDS,
        )
    except SignatureError as exc:
        return JSONResponse({"error": str(exc)}, status_code=401)

    try:
        event = Event.from_payload(source, await request.json())
    except Exception as exc:  # noqa: BLE001
        # 400, not 500: a malformed body is the sender's problem, and a 5xx
        # would make it retry a payload that can never succeed.
        return JSONResponse({"error": str(exc)}, status_code=400)

    result = await app.state.pipeline.ingest(event, IngestPath.WEBHOOK)
    return {"status": result.status.value, "event_id": result.event_id}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host=settings.HOST, port=settings.PORT)
