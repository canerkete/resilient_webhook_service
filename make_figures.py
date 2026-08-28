#!/usr/bin/env python3
"""Render the result figures from results/results.json.

    python run_experiments.py && python make_figures.py

Every number drawn here comes out of that JSON — nothing is typed in by hand.
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

RESULTS = Path(__file__).parent / "results"

# Validated categorical palette (scripts/validate_palette.js, light surface).
BLUE = "#2a78d6"     # arrived / delivered
AQUA = "#1baf7a"     # recovered
RED = "#d03b3b"      # lost - a status, not a series
AMBER = "#fab219"    # parked in the dead-letter queue

SURFACE = "#fcfcfb"
INK = "#0b0b0b"
MUTED = "#52514e"
GRID = "#e3e2df"

plt.rcParams.update({
    "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE,
    "font.size": 9,
    "text.color": INK,
    "axes.labelcolor": MUTED,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "axes.edgecolor": GRID,
    "savefig.facecolor": SURFACE,
})


def load() -> dict[str, dict]:
    data = json.loads((RESULTS / "results.json").read_text())
    return {row["scenario"]: row for row in data["scenarios"]}


def frame(ax, xmax: int) -> None:
    """Recessive axes: the marks carry the message, not the furniture."""
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.set_xlim(0, xmax)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def label_segment(ax, x, y, width, text, dark_text=False) -> None:
    """Direct labels on every segment — three palette slots sit below 3:1 on a
    light surface, and the skill's relief rule makes labels mandatory, not
    optional."""
    if width <= 0:
        return
    ax.text(
        x + width / 2, y, text,
        ha="center", va="center", fontsize=8.5, fontweight="bold",
        color=INK if dark_text else "white",
    )


def title(fig, headline: str, sub: str) -> None:
    """Titles as figure text, not axes titles: an axes title is laid out inside
    the plot box and collides with the legend as soon as one is added."""
    fig.text(0.014, 0.945, headline, fontsize=12, fontweight="bold", color=INK,
             va="top")
    fig.text(0.014, 0.845, sub, fontsize=8.8, color=MUTED, va="top")


def layout(fig, ax, legend_handles=None, left=0.20) -> None:
    """Fixed geometry instead of tight_layout, which cannot see figure-level
    text or a legend anchored outside the axes."""
    fig.subplots_adjust(left=left, right=0.985, top=0.70, bottom=0.22)
    if legend_handles:
        fig.legend(
            handles=legend_handles, loc="upper left", bbox_to_anchor=(0.010, 0.80),
            ncol=len(legend_handles), frameon=False, fontsize=8.5,
            handlelength=1.0, handleheight=0.9, columnspacing=1.6, borderpad=0,
        )


def fig1_reconciler(rows: dict) -> None:
    off, on = rows["drops_unreconciled"], rows["drops_reconciled"]
    total = off["emitted"]

    fig, ax = plt.subplots(figsize=(8.2, 2.9))
    y = [1, 0]
    bar_kw = dict(height=0.46)

    arrived = [off["captured"], on["webhook_posts"]]
    ax.barh(y, arrived, color=BLUE, **bar_kw)
    label_segment(ax, 0, y[0], arrived[0], f"{arrived[0]} arrived")
    label_segment(ax, 0, y[1], arrived[1], f"{arrived[1]} arrived")

    # 2px surface gap between adjacent fills so segments read as separate marks.
    ax.barh(y[0], off["lost"], left=arrived[0] + 4, color=RED, **bar_kw)
    label_segment(ax, arrived[0] + 4, y[0], off["lost"], f"{off['lost']} lost")

    ax.barh(y[1], on["recovered_by_reconciler"], left=arrived[1] + 4, color=AQUA, **bar_kw)
    label_segment(ax, arrived[1] + 4, y[1], on["recovered_by_reconciler"],
                  f"{on['recovered_by_reconciler']} recovered")

    ax.set_yticks(y, ["Webhooks alone", "With catch-up sweep"], fontsize=9.5, color=INK)
    frame(ax, total + 60)
    ax.set_xlabel(f"events (of {total} sent by the provider)")
    title(fig, "Every dropped webhook is a lead, order or payment you never hear about",
          f"{off['dropped_in_transit']} of {total} events dropped in transit. "
          f"The catch-up sweep recovers all {on['recovered_by_reconciler']}.")
    layout(fig, ax, [
        Patch(color=BLUE, label="Arrived by webhook"),
        Patch(color=AQUA, label="Recovered by catch-up"),
        Patch(color=RED, label="Lost — no error, no record"),
    ])
    fig.savefig(RESULTS / "fig1_reconciler_recovery.png", dpi=200)
    plt.close(fig)


def fig2_duplicates(rows: dict) -> None:
    r = rows["duplicate_storm"]
    stages = [
        ("Incoming webhook POSTs", r["webhook_posts"], BLUE),
        ("Real events after dedupe", r["captured"], BLUE),
        ("Notifications sent", r["delivered_distinct"], AQUA),
        ("Duplicate notifications", r["duplicate_receipts_at_sink"], RED),
    ]

    fig, ax = plt.subplots(figsize=(8.2, 3.1))
    y = list(range(len(stages)))[::-1]
    ax.barh(y, [v for _, v, _ in stages], height=0.5,
            color=[c for _, _, c in stages])

    for yi, (_, value, _) in zip(y, stages):
        if value == 0:
            ax.text(14, yi, "0", ha="left", va="center", fontsize=9,
                    fontweight="bold", color=RED)
        else:
            label_segment(ax, 0, yi, value, str(value))

    ax.set_yticks(y, [name for name, _, _ in stages], fontsize=9.5, color=INK)
    frame(ax, r["webhook_posts"] + 80)
    ax.set_xlabel("events")

    title(fig, "The provider sends it twice. Your customer is still charged once.",
          f"{r['webhook_posts']} POSTs arrive for {r['captured']} real events — "
          f"{r['duplicates_suppressed']} redeliveries suppressed before anything fires.")
    layout(fig, ax, left=0.30)
    fig.savefig(RESULTS / "fig2_duplicate_suppression.png", dpi=200)
    plt.close(fig)


def fig3_outage(rows: dict) -> None:
    during, after = rows["sink_outage"], rows["sink_outage_replayed"]
    total = during["emitted"]

    fig, ax = plt.subplots(figsize=(8.2, 2.9))
    y = [1, 0]

    delivered = [during["delivered_distinct"], after["delivered_distinct"]]
    parked = [during["dead_letters_open"], after["dead_letters_open"]]

    ax.barh(y, delivered, height=0.46, color=BLUE)
    for yi, value in zip(y, delivered):
        label_segment(ax, 0, yi, value, f"{value} delivered")

    ax.barh(y[0], parked[0], left=delivered[0] + 4, height=0.46, color=AMBER)
    label_segment(ax, delivered[0] + 4, y[0], parked[0],
                  f"{parked[0]} parked", dark_text=True)

    ax.set_yticks(y, ["While Slack is down", "After it comes back"], fontsize=9.5, color=INK)
    frame(ax, total + 60)
    ax.set_xlabel(f"events (of {total} sent — zero lost in either case)")
    title(fig, "Your notification tool goes down. Nothing is lost — it just waits.",
          f"{during['sink_failures']} delivery attempts rejected mid-stream. "
          f"All {total} events survive and go out automatically on recovery.")
    layout(fig, ax, [
        Patch(color=BLUE, label="Delivered"),
        Patch(color=AMBER, label="Queued, waiting for recovery"),
    ])
    fig.savefig(RESULTS / "fig3_outage_and_replay.png", dpi=200)
    plt.close(fig)


def main() -> None:
    rows = load()
    fig1_reconciler(rows)
    fig2_duplicates(rows)
    fig3_outage(rows)
    print("wrote:")
    for path in sorted(RESULTS.glob("fig*.png")):
        print(" ", path.name)


if __name__ == "__main__":
    main()
