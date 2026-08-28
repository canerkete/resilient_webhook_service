# Resilient Webhook Service

**A production webhook receiver that doesn't lose your events and doesn't fire
them twice.** One command to deploy, runs unattended, tells you what it's doing.

If you connect Stripe, Shopify, Close.io, Calendly, HubSpot or Twilio to your own
systems, you have a webhook endpoint somewhere. This is what that endpoint should
have been.

---

## What it looks like

Whoever is on call should be able to answer "is it working?" from a browser —
not by reading JSON or SSHing into a box. The service ships with a dashboard on
its own root URL.

**Mid-incident.** The destination has been rejecting deliveries, so 23 events are
being *held* rather than dropped — and there's a button to push them through once
it recovers:

![Dashboard during a downstream outage](docs/screenshots/dashboard-light.png)

The two badges under **Arrived via** are the whole product in one column:
`webhook` is what the provider managed to deliver, `catch-up sweep` is what it
dropped and the service went back and fetched. A plain endpoint would simply not
have those rows — and would not know they were missing.

Same view, dark mode:

![Dashboard in dark mode](docs/screenshots/dashboard-dark.png)

**After pressing Replay** — all 71 delivered, none lost, queue empty:

![Dashboard after replay](docs/screenshots/dashboard-recovered.png)

See it yourself in one command — this starts a fake provider, a fake
destination, and the service between them, then plays out the whole story:

```bash
python run_demo.py     # then open http://localhost:8000
```

---

## The problem this solves

A webhook is a one-shot delivery. The provider POSTs to your URL, retries a few
times if you don't answer, and then **gives up and deletes the event forever.**

So every one of these costs you a real thing:

| What happens | What it costs |
|---|---|
| You deploy while an event fires | A lead that never reached your CRM |
| Their side has a 30-second incident | An order nobody fulfilled |
| Your server restarts | A payment confirmation nobody saw |
| Your Slack/Discord integration is down | An alert your team never got |
| The provider isn't sure you got it, so re-sends | The same customer messaged four times |

**The dangerous part is that none of this raises an error.** There's no failed
request in your logs, no alert, no red dashboard. The event simply never existed
as far as your system is concerned. Most teams find out weeks later, from a
customer asking why nobody called them back.

A typical webhook endpoint — receive the POST, do the work inline, return 200 —
has no defence against any row in that table.

---

## What this does

- **Nothing gets lost.** Every event is written to disk before anything else
  happens, and a background sweep asks the provider "what did I miss?" on a
  schedule — so an event that never arrived still gets picked up.
- **Nothing fires twice.** Deduplicated by event ID at the database level, so a
  provider that re-sends can't double-charge, double-email or double-notify.
- **A dead downstream doesn't cost you data.** If Slack, your CRM or your API is
  down, events queue up and go out automatically when it recovers.
- **Runs unattended.** Docker container, restarts itself on crash or reboot,
  health-checked every 30 seconds, caps its own log growth.
- **You can see what it's doing.** A metrics endpoint with real counters, not
  a page that always says "healthy".

---

## Proof, not promises

I built a rig that breaks it on purpose — drops webhooks in transit, re-sends
them, and kills the downstream mid-stream — and measured what survives.
1,000 events per run:

| What goes wrong | Events kept | Lost | Delivered | Duplicates fired |
|---|---:|---:|---:|---:|
| Nothing (baseline) | 100% | 0 | 100% | 0 |
| **1 in 5 webhooks never arrives — plain endpoint** | **80.3%** | **197** | 80.3% | 0 |
| 1 in 5 webhooks never arrives — this service | **100%** | **0** | 100% | 0 |
| Provider re-sends 30% of its webhooks | 100% | 0 | 100% | **0** |
| Slack down mid-stream | 100% | 0 | 85% | 0 |
| Slack down, then recovers | 100% | 0 | **100%** | 0 |
| **All of it at once** | **100%** | **0** | **100%** | **0** |

![Every dropped webhook is a lead you never hear about](results/fig1_reconciler_recovery.png)

![The provider sends it twice, your customer is charged once](results/fig2_duplicate_suppression.png)

![A downstream outage delays events, it doesn't lose them](results/fig3_outage_and_replay.png)

> **About that 20%:** it's a stress-test rate, not a claim about your provider.
> Real-world drop rates are a fraction of a percent — but they cluster exactly
> where it hurts most: during your deploy, during their incident, during the 40
> seconds your box was rebooting. The mechanism is identical at 0.3% and at 20%;
> the test just cranks it up until you can see it.

Run it yourself: `python run_experiments.py`. Same numbers every time.

---

## Deploy it

```bash
git clone https://github.com/canerkete/resilient-webhook-service.git
cd resilient-webhook-service
cp .env.example .env        # add your secret + where notifications go
docker compose up -d
```

That's the whole install. Point your provider's webhook URL at
`https://your-server/webhook/stripe` and you're done.

```bash
curl -X POST http://localhost:8000/webhook/demo \
  -H 'content-type: application/json' \
  -d '{"id":"evt_1","type":"order.created","customer":"acme"}'
# {"status":"delivered","event_id":"evt_1"}

# send the exact same event again — the provider does this constantly
curl -X POST http://localhost:8000/webhook/demo \
  -H 'content-type: application/json' \
  -d '{"id":"evt_1","type":"order.created","customer":"acme"}'
# {"status":"duplicate_cache","event_id":"evt_1"}   ← nothing fired twice
```

### Where it plugs in

**Sources** — anything that sends webhooks: Stripe, Shopify, Close.io, HubSpot,
Calendly, Typeform, Twilio, GitHub, Paddle, WooCommerce.

**Destinations** — Slack, Discord, or any HTTP endpoint you own. Adding another
destination is one small class; the rest of the service doesn't change.

**Configuration** is all environment variables — no code edits to go live:

| Variable | What it's for |
|---|---|
| `WEBHOOK_SECRET` | The provider's signing secret, so nobody can forge events |
| `SLACK_WEBHOOK_URL` / `DISCORD_WEBHOOK_URL` / `FORWARD_URL` | Where events go |
| `CATCH_UP_URL` | The provider's "list recent events" endpoint — this is what makes nothing-gets-lost work |
| `DELIVERY_MAX_ATTEMPTS` | How hard to retry before queueing for later |

Security is handled properly: signatures are verified with HMAC-SHA256 in
constant time, and old requests are rejected so a captured one can't be replayed
against you later.

---

## Hire me to do this for you

I'm **Caner Kete** — I build automation and data pipelines that run in production
and stay running. This repo is a working reference for the kind of thing I ship.

**What I typically build on top of it:**

1. **Webhook integration, done properly** — your provider connected to your
   systems, deployed to your server, with the guarantees above. Usually a few
   days.
2. **Rescuing an existing integration** — you already have an endpoint and you
   suspect it's dropping things. I instrument it, measure the actual loss rate,
   and fix it.
3. **The whole event pipeline** — provider → enrichment/AI processing → your
   database, CRM and notifications, with cost and accuracy measured at each step.

**What you get either way:** it deploys with one command, it survives a reboot
without you touching it, and you can look at a number that tells you it's working.

📧 **ckete57@gmail.com** · 💼 [Upwork — Top Rated, 100% Job Success](https://www.upwork.com/)
· 🐙 [github.com/canerkete](https://github.com/canerkete)

---

<details>
<summary><b>Under the hood</b> — for the engineer reviewing this</summary>

### Flow

```
                 ┌───────────────────────────────────────────────┐
  webhook POST → │ verify HMAC → parse → 202 Accepted            │
                 └───────────────────────┬───────────────────────┘
                                         ▼
                            ┌────────────────────────┐
                            │  TTL cache (fast path) │──── duplicate ──▶ drop
                            └────────────┬───────────┘
                                         ▼
                            ┌────────────────────────┐
                            │  INSERT OR IGNORE      │──── duplicate ──▶ drop
                            │  (the real guarantee)  │
                            └────────────┬───────────┘
                                         ▼
                            ┌────────────────────────┐
                            │  deliver to sinks      │─ exhausted ─▶ dead letter
                            │  retry + backoff       │
                            └────────────────────────┘
                                         ▲
  every N minutes: "what happened since T?" ─┘   ← catch-up sweep, same pipeline
```

**Four decisions carry the guarantee.**

**1. Acknowledge before you work.** The endpoint returns `202` as soon as the
event is on disk. Senders treat a slow response as a failure and retry it, so
doing the downstream work before responding is what *creates* the duplicate
storm you then have to defend against.

**2. The database is the dedupe, not the cache.** An in-memory cache is the fast
path, but it is per-process and empty after a restart — precisely when
redeliveries are most likely. `INSERT OR IGNORE` on the event id claims and
checks in one atomic statement; a check-then-insert would let two concurrent
deliveries of the same event both decide they were first. There is a test for
the cold-cache case specifically.

**3. Delivery failure is not data loss.** The event is durable before any sink is
called. Retries use exponential backoff with full jitter — un-jittered clients
all retry on the same schedule and knock a recovering downstream straight back
over. When attempts run out the event is parked in a dead-letter table with its
full payload and replayed later without asking the provider for anything.

**4. Something has to go looking for what never arrived.** This is the part most
integrations skip. If the webhook is the only path in, your delivery guarantee is
really the provider's retry policy. The catch-up sweep asks what happened in the
last window, compares against what's stored, and ingests the difference — through
the same pipeline, so a late webhook arriving afterwards is suppressed rather
than double-processed.

### Endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/webhook/{source}` | Ingest. `202` accepted, `401` bad signature, `400` unparseable |
| `GET` | `/health` | Liveness, plus whether signature verification and the sweep are actually on |
| `GET` | `/metrics` | Received, duplicates suppressed, delivered, queued, recovered |
| `GET` | `/events/recent` | Recent events and which path each arrived by |
| `GET` | `/` | Operator dashboard |
| `GET` | `/api/stats` | Everything the dashboard renders, in one call |
| `POST` | `/api/replay` | Push the dead-letter queue through after a recovery |

### Testing

```bash
pytest                    # 12 tests, one per guarantee
python run_experiments.py # the failure scenarios → results/results.json
python make_figures.py    # → results/*.png
```

The scenarios drive the real `Pipeline`, `EventStore` and catch-up sweep the live
service uses — not a mock of them. Only the edges are faked: a provider that
drops and re-sends on a seeded RNG, and a downstream that fails on command. Retry
timers are compressed so the suite finishes in seconds; the logic is untouched.

CI runs the tests, re-runs the scenarios, and asserts the guarantees this README
claims still hold — so a change that breaks one fails the build instead of
quietly making this page wrong.

### Layout

```
app.py                 FastAPI entrypoint — endpoints, destination wiring
src/
  pipeline.py          ingest path shared by the endpoint and the sweep
  store.py             durable event log, atomic claim, dead letters
  cache.py             in-memory TTL dedupe (fast path only)
  delivery.py          destination protocol, retry with jittered backoff
  reconciler.py        catch-up sweep + generic HTTP catch-up source
  signature.py         HMAC verification with replay protection
  models.py            Event, ingest paths, ingest statuses
static/dashboard.html  the operator dashboard
harness/               fake provider and fake downstream, for the demo and failure runs
run_demo.py            the whole stack on one machine, with realistic traffic
tests/                 12 tests, one per guarantee
```

Python 3.11 · FastAPI · SQLite (WAL) · Docker · GitHub Actions

</details>

## License

MIT — see [LICENSE](LICENSE). Use it, fork it, ship it.
