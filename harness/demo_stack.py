"""Stand-ins for the two systems the service sits between, so the whole thing
can be demonstrated on one machine.

* `/events`  — a provider's "list events since T" endpoint (what the catch-up
               sweep polls). Its ledger holds every event, including the ones
               it never successfully delivered by webhook.
* `/hook`    — a downstream that can be knocked over on demand, to show what
               happens to events when Slack (or a CRM, or your own API) is down.
* `/control` — toggles the outage.

Run with: uvicorn harness.demo_stack:app --port 9001
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="Demo provider + downstream", docs_url=None, redoc_url=None)

EVENT_TYPES = (
    "order.created",
    "payment.succeeded",
    "email.opened",
    "lead.created",
    "subscription.renewed",
)

app.state.ledger = []      # everything the provider knows happened
app.state.downstream_up = True
app.state.received = []    # what the downstream actually got


def seed_ledger(count: int = 60, seed: int = 4) -> None:
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    app.state.ledger = [
        {
            "id": f"evt_{rng.randrange(16**8):08x}",
            "type": rng.choice(EVENT_TYPES),
            "occurred_at": (now - timedelta(seconds=(count - i) * 7)).isoformat(),
            "customer": f"cus_{rng.randrange(16**6):06x}",
            "amount_cents": rng.choice([1900, 4900, 9900, 19900, 49900]),
        }
        for i in range(count)
    ]


seed_ledger()


@app.get("/events")
async def list_events(since: str | None = None):
    """The catch-up endpoint. Returns everything in the window — the service is
    responsible for working out which ones it is missing."""
    if not since:
        return {"data": app.state.ledger}
    cutoff = datetime.fromisoformat(since.replace("Z", "+00:00"))
    return {
        "data": [
            e for e in app.state.ledger
            if datetime.fromisoformat(e["occurred_at"]) >= cutoff
        ]
    }


@app.post("/hook")
async def downstream(request: Request):
    if not app.state.downstream_up:
        return JSONResponse({"error": "service unavailable"}, status_code=503)
    app.state.received.append((await request.json()).get("event_id"))
    return {"ok": True}


@app.post("/control/downstream/{state}")
async def control(state: str):
    app.state.downstream_up = state == "up"
    return {"downstream_up": app.state.downstream_up}


@app.get("/control/state")
async def state():
    return {
        "downstream_up": app.state.downstream_up,
        "ledger": len(app.state.ledger),
        "downstream_received": len(app.state.received),
    }
