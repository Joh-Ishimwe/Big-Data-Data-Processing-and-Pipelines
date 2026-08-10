#!/usr/bin/env python
"""Generate docs/system_architecture.png -- a required deliverable.

Kept as code rather than a hand-drawn image so the diagram can be regenerated
when the architecture changes. A diagram that drifts out of date is worse than
no diagram.
"""
from __future__ import annotations

import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs" / "system_architecture.png"

INK = "#1c2431"
MUTED = "#5b6779"
COLORS = {
    "source": "#dbe7f5", "spark": "#fde3cf", "db": "#d7ecd9",
    "side": "#f2ddef", "ops": "#e7e4f2",
}
EDGE = {
    "source": "#5b87c4", "spark": "#d1863f", "db": "#4f8a5c",
    "side": "#a濃", "ops": "#7a72ad",
}
EDGE["side"] = "#a6689f"


def box(ax, x, y, w, h, title, lines, kind):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
        facecolor=COLORS[kind], edgecolor=EDGE[kind], linewidth=1.6))
    ax.text(x + w / 2, y + h - 0.22, title, ha="center", va="top",
            fontsize=10.5, fontweight="bold", color=INK)
    for i, line in enumerate(lines):
        ax.text(x + w / 2, y + h - 0.52 - i * 0.235, line, ha="center", va="top",
                fontsize=8.2, color=MUTED)


def arrow(ax, start, end, label=None, style="-", color=INK, offset=0.13):
    ax.add_patch(FancyArrowPatch(
        start, end, arrowstyle="-|>", mutation_scale=14, linewidth=1.5,
        color=color, linestyle=style,
        connectionstyle="arc3,rad=0"))
    if label:
        mx, my = (start[0] + end[0]) / 2, (start[1] + end[1]) / 2
        ax.text(mx, my + offset, label, ha="center", va="bottom",
                fontsize=7.8, color=color, style="italic")


def main() -> int:
    fig, ax = plt.subplots(figsize=(15, 8.6))
    ax.set_xlim(0, 15); ax.set_ylim(0, 8.6); ax.axis("off")

    ax.text(7.5, 8.25, "Real-Time E-Commerce Event Pipeline",
            ha="center", fontsize=16, fontweight="bold", color=INK)
    ax.text(7.5, 7.88, "Spark Structured Streaming  ->  PostgreSQL",
            ha="center", fontsize=10.5, color=MUTED)

    # Row 1: main flow
    box(ax, 0.35, 5.4, 2.9, 1.85, "1. Event Generator",
        ["data_generator.py", "Fake views / purchases", "Atomic CSV writes",
         "5% deliberately corrupt"], "source")
    box(ax, 3.85, 5.4, 2.7, 1.85, "2. Landing Zone",
        ["data/raw/incoming/", "*.csv", "Producer and consumer",
         "share only a folder"], "source")
    box(ax, 7.15, 5.4, 3.3, 1.85, "3. Spark readStream",
        ["Explicit schema (required)", "maxFilesPerTrigger = 5",
         "Trigger every 10s", "Checkpointed progress"], "spark")
    box(ax, 11.05, 5.4, 3.55, 1.85, "4. Transform",
        ["Cast strings -> types", "Validate every field",
         "revenue = price x qty", "Tag reject_reason"], "spark")

    arrow(ax, (3.25, 6.32), (3.85, 6.32), "CSV")
    arrow(ax, (6.55, 6.32), (7.15, 6.32), "new files")
    arrow(ax, (10.45, 6.32), (11.05, 6.32), "rows")

    # Row 2: fork
    box(ax, 11.05, 3.05, 3.55, 1.65, "5. Split the stream",
        ["reject_reason IS NULL -> good", "otherwise -> quarantine",
         "Bad rows routed, not dropped"], "spark")
    arrow(ax, (12.8, 5.4), (12.8, 4.7))

    box(ax, 7.15, 3.05, 3.3, 1.65, "6. foreachBatch sink",
        ["Each micro-batch =", "an ordinary DataFrame",
         "psycopg2 execute_values"], "spark")
    arrow(ax, (11.05, 3.88), (10.45, 3.88), "valid rows")

    box(ax, 11.05, 0.75, 3.55, 1.65, "Quarantine",
        ["data/raw/quarantine/", "batch_id=N/*.csv",
         "Evidence kept for debugging"], "side")
    arrow(ax, (12.8, 3.05), (12.8, 2.4), "bad rows", color=EDGE["side"])

    # Row 3: database
    box(ax, 3.4, 0.75, 3.1, 2.0, "7. PostgreSQL",
        ["user_events (PK event_id)", "event_counts_by_minute",
         "pipeline_runs", "ON CONFLICT = idempotent"], "db")
    arrow(ax, (7.15, 3.88), (5.0, 3.88), None)
    arrow(ax, (5.0, 3.88), (5.0, 2.75), None, color=EDGE["db"])
    ax.text(4.85, 3.35, "INSERT ...\nON CONFLICT", ha="right", va="center",
            fontsize=7.8, color=EDGE["db"], style="italic")

    # Aggregates
    box(ax, 7.15, 0.75, 3.3, 1.65, "Windowed aggregates",
        ["1-minute event-time windows", "2-minute watermark",
         "outputMode = update -> UPSERT"], "spark")
    arrow(ax, (8.8, 3.05), (8.8, 2.4))
    arrow(ax, (7.15, 1.57), (6.5, 1.57), None, color=EDGE["db"])

    # Ops column
    box(ax, 0.35, 2.55, 2.7, 2.35, "Operations",
        ["Checkpoints", "(resume after crash)", "", "Structured JSON logs",
         "StreamingQueryListener", "", "verify_postgres.py",
         "measure_performance.py"], "ops")
    arrow(ax, (1.7, 4.9), (1.7, 5.4), None, style="--", color=EDGE["ops"])

    box(ax, 0.35, 0.15, 2.7, 1.6, "Consumers",
        ["SQL / Adminer", "Dashboards", "sql/verification_queries.sql"], "db")
    arrow(ax, (3.4, 1.2), (3.05, 1.2), None, color=EDGE["db"])

    ax.text(8.2, 0.12,
            "Delivery: Spark guarantees at-least-once to foreachBatch.  "
            "PRIMARY KEY + ON CONFLICT DO NOTHING makes storage effectively exactly-once.",
            ha="center", fontsize=8.6, color=MUTED, style="italic")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT, dpi=170, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Wrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
