#!/usr/bin/env python3
"""Bring the whole thing up on one machine and drive realistic traffic through it.

    python run_demo.py          # then open http://localhost:8000

It starts a fake provider and a fake downstream, starts the service pointed at
both, and then plays out the three situations the service exists for:

  1. Normal webhooks arrive and are delivered.
  2. The provider redelivers some of them — the downstream must not see those twice.
  3. Some webhooks are never sent at all, and the downstream dies for a while.
     The catch-up sweep finds the missing ones; the dead-letter queue holds the
     rest until the downstream is back.

Leave it running and watch the dashboard update.
"""

from __future__ import annotations

import json
import os
import random
import signal
import subprocess
import sys
import time

import httpx

from src.signature import sign

SERVICE = "http://127.0.0.1:8000"
STACK = "http://127.0.0.1:9001"
SECRET = "demo-secret"

# A quarter of the provider's events are never delivered by webhook. Only the
# catch-up sweep can find those.
NEVER_SENT = 0.25
REDELIVERED = 0.20


def post_webhook(client: httpx.Client, event: dict) -> str:
    body = json.dumps(event).encode()
    timestamp = str(int(time.time()))
    response = client.post(
        f"{SERVICE}/webhook/demo-provider",
        content=body,
        headers={
            "content-type": "application/json",
            "x-webhook-timestamp": timestamp,
            "x-webhook-signature": sign(SECRET, timestamp, body),
        },
    )
    return response.json().get("status", "?")


def wait_for(url: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(url, timeout=2).status_code < 500:
                return
        except Exception:  # noqa: BLE001 - still starting
            time.sleep(0.4)
    raise RuntimeError(f"{url} never came up")


def main() -> None:
    env = {
        **os.environ,
        "WEBHOOK_SECRET": SECRET,
        "FORWARD_URL": f"{STACK}/hook",
        "CATCH_UP_URL": f"{STACK}/events",
        "CATCH_UP_ITEMS_KEY": "data",
        "CATCH_UP_SOURCE_NAME": "demo-provider",
        "RECONCILE_ENABLED": "true",
        "RECONCILE_INTERVAL_SECONDS": "15",
        "RECONCILE_LOOKBACK_SECONDS": "3600",
        "DELIVERY_MAX_ATTEMPTS": "3",
        "DELIVERY_BASE_BACKOFF_SECONDS": "0.2",
        "DELIVERY_MAX_BACKOFF_SECONDS": "1",
        "PYTHONPATH": os.getcwd(),
    }

    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "harness.demo_stack:app",
             "--port", "9001", "--log-level", "warning"], env=env),
        subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app:app",
             "--port", "8000", "--log-level", "warning"], env=env),
    ]

    try:
        wait_for(f"{STACK}/control/state")
        wait_for(f"{SERVICE}/health")
        print(f"service   {SERVICE}\ndashboard {SERVICE}\n")

        rng = random.Random(11)
        with httpx.Client(timeout=20) as client:
            ledger = client.get(f"{STACK}/events").json()["data"]

            # --- 1 & 2: normal traffic, with the provider redelivering some ---
            print("sending webhooks (with redeliveries) ...")
            sent = 0
            for event in ledger:
                if rng.random() < NEVER_SENT:
                    continue  # this one is only ever going to be found by the sweep
                post_webhook(client, event)
                sent += 1
                if rng.random() < REDELIVERED:
                    post_webhook(client, event)  # the same event, a second time
                time.sleep(0.03)
            print(f"  {sent} of {len(ledger)} events delivered by webhook")

            # --- 3: the downstream falls over --------------------------------
            print("taking the downstream down ...")
            client.post(f"{STACK}/control/downstream/down")
            for event in ledger[-6:]:
                post_webhook(client, {**event, "id": event["id"] + "_late"})
                time.sleep(0.05)

            print("waiting for the catch-up sweep (runs every 15s) ...")
            time.sleep(18)

            # Traffic keeps flowing after a sweep, so the live view should show
            # both ingest paths interleaved rather than one block of each.
            client.post(f"{STACK}/control/downstream/up")
            for event in ledger[:5]:
                post_webhook(client, {**event, "id": event["id"] + "_new"})
                time.sleep(0.4)

            metrics = client.get(f"{SERVICE}/metrics").json()
            print(json.dumps({
                "received": metrics["received"],
                "duplicates_suppressed": metrics["duplicates_suppressed"],
                "recovered_by_catch_up": metrics["recovered_by_reconciler"],
                "waiting_on_downstream": metrics["store"]["dead_letters"],
            }, indent=2))

        print(f"\nOpen {SERVICE} — Ctrl-C to stop.")
        print("The downstream is healthy again, but the events it rejected are")
        print("still parked in the dead-letter queue. Press Replay on the")
        print("dashboard to push them through.")
        signal.pause()

    except KeyboardInterrupt:
        pass
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            proc.wait(timeout=10)


if __name__ == "__main__":
    main()
