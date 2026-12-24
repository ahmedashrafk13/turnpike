"""Draws the figures in docs/img from results/. Run with:

uv run --with matplotlib python -m bench.charts
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import matplotlib as mpl
import matplotlib.pyplot as plt

RESULTS = Path(__file__).parent.parent / "results"
IMAGES = RESULTS.parent / "docs" / "img"
BLUE, ORANGE = "#257de0", "#f47230"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
SURFACE = "#ffffff"

mpl.rcParams.update(
    {
        "font.family": "sans-serif",
        "font.sans-serif": ["Segoe UI", "Helvetica", "Arial", "DejaVu Sans"],
        "font.size": 10,
        "text.color": INK,
        "axes.labelcolor": MUTED,
        "axes.edgecolor": GRID,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.spines.left": False,
        "axes.grid": True,
        "axes.grid.axis": "y",
        "axes.axisbelow": True,
        "axes.titlelocation": "left",
        "axes.titlesize": 10,
        "grid.color": GRID,
        "grid.linewidth": 1,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "xtick.major.size": 0,
        "ytick.major.size": 0,
        "svg.hashsalt": "turnpike",
        "figure.facecolor": SURFACE,
    }
)


def load(name: str) -> Any:
    return json.loads((RESULTS / f"{name}.json").read_text(encoding="utf-8"))


def write(figure: Any, name: str) -> None:
    IMAGES.mkdir(parents=True, exist_ok=True)
    figure.savefig(IMAGES / f"{name}.png", dpi=160, metadata={"Software": None})
    plt.close(figure)


def outage() -> None:
    data = load("outage")
    start, end = data["healthy_s"], data["healthy_s"] + data["outage_s"]
    runs = {r["setup"]: r for r in data["runs"] if r["outage"] == "hangs"}
    figure, axes = plt.subplots(1, 2, figsize=(9, 3.4), sharey=True, layout="constrained")
    figure.suptitle(
        "Seconds each request took while the first provider hangs", x=0.01, ha="left", size=12
    )
    titles = {"fallback": "Fallback only", "fallback and breaker": "Fallback and circuit breaker"}
    for axis, (setup, title) in zip(axes, titles.items(), strict=True):
        answered = [(at, took) for at, took, status, _ in runs[setup]["timeline"] if status == 200]
        axis.axvspan(start, end, color="#f2f2f2", linewidth=0, zorder=0)
        axis.text((start + end) / 2, 2.52, "outage", ha="center", color=MUTED)
        axis.scatter(*zip(*answered, strict=True), s=20, color=BLUE, alpha=0.35, linewidth=0)
        axis.set(title=title, xlabel="Request sent at (seconds)", ylim=(0, 2.75), yticks=[0, 1, 2])
    write(figure, "outage")


def semantic_cache() -> None:
    models = {"bge-small-en-v1.5": BLUE, "all-MiniLM-L6-v2": ORANGE}
    figure, axes = plt.subplots(1, 2, figsize=(9, 3.6), sharey=True, layout="constrained")
    figure.suptitle(
        "Share of semantic cache hits that serve the wrong answer", x=0.01, ha="left", size=12
    )
    for model, color in models.items():
        for axis, run in zip(axes, load(f"semantic_cache_{model}")["runs"], strict=True):
            curve = [p for p in run["held_out_curve"] if p["threshold"] >= 0.8]
            x = [p["threshold"] for p in curve]
            low, high = zip(*(p["wrong_share_ci"] for p in curve), strict=True)
            axis.fill_between(x, low, high, color=color, alpha=0.1, linewidth=0)
            shares = [p["wrong_share_of_hits"] for p in curve]
            axis.plot(x, shares, color=color, linewidth=2, label=model, solid_capstyle="round")
            axis.set(title=run["dataset"], xlabel="Similarity threshold", ylim=(0, 0.62))
    for axis in axes:
        axis.axhline(0.01, color=MUTED, linewidth=1.5, dashes=(4, 2.7), zorder=1)
        axis.text(0.8, 0.022, "Target: 1%", color=MUTED)
        axis.set_xticks([0.8, 0.85, 0.9, 0.95, 1.0])
        axis.yaxis.set_major_formatter(mpl.ticker.PercentFormatter(1, decimals=0))
    axes[0].legend(frameon=False, loc="upper right")
    write(figure, "semantic-cache")


if __name__ == "__main__":
    outage()
    semantic_cache()
