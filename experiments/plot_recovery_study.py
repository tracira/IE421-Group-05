#!/usr/bin/env python3
"""Summarize blocked recovery trials and optionally render their stage breakdown."""

import argparse
import json
import random
from collections import defaultdict
from itertools import product
from pathlib import Path
from statistics import mean, quantiles

CONDITIONS = list(product((25, 250), (0, 100)))
STAGES = ("replay", "snapshot", "reconciliation")
BASELINE = 1
BATCHED = 32


def read_blocks(path):
    data = json.loads(path.read_text())
    blocks = defaultdict(dict)
    for trial in data["trials"]:
        condition = (trial["working_orders"], trial["missed_reports"], trial["snapshot_page_size"])
        block = blocks[trial["block"]]
        if condition in block:
            raise ValueError(f"duplicate condition {condition} in block {trial['block']}")
        block[condition] = trial
    expected = set(product((25, 250), (0, 100), (BASELINE, BATCHED)))
    if len(blocks) != data["blocks"] or any(block.keys() != expected for block in blocks.values()):
        raise ValueError("each block must contain all eight conditions")
    return list(blocks.values())


def milliseconds(trial, metric):
    if metric in STAGES:
        return trial["stages"][metric]["ns"] / 1_000_000
    return trial[metric + "_ns"] / 1_000_000


def interval(samples):
    # Resample complete block contrasts to preserve the pairing between conditions.
    rng = random.Random(42106)
    resamples = [mean(rng.choices(samples, k=len(samples))) for _ in range(10_000)]
    bounds = quantiles(resamples, n=40, method="inclusive")
    return [round(value, 3) for value in (mean(samples), bounds[0], bounds[-1])]


def summarize(blocks):
    metrics = ("election_to_ready", "crash_to_election", *STAGES)
    rows = []
    for working, missed in CONDITIONS:
        for size in (BASELINE, BATCHED):
            trials = [block[working, missed, size] for block in blocks]
            rows.append({
                "working_orders": working, "missed_reports": missed, "snapshot_page_size": size,
                **{metric: round(mean(milliseconds(trial, metric) for trial in trials), 3)
                   for metric in metrics},
                "requests": {stage: trials[0]["stages"][stage]["requests"] for stage in STAGES},
            })
    # Interaction is the additional cost of 100 missed reports in the large book.
    contrasts = {
        "225_more_working": dict(zip(CONDITIONS, (-0.5, -0.5, 0.5, 0.5))),
        "100_more_missed": dict(zip(CONDITIONS, (-0.5, 0.5, -0.5, 0.5))),
        "interaction": dict(zip(CONDITIONS, (1, -1, -1, 1))),
    }
    baseline_effects = {
        name: {
            metric: interval([
                sum(weight * milliseconds(block[(*condition, BASELINE)], metric)
                    for condition, weight in weights.items())
                for block in blocks
            ])
            for metric in metrics
        }
        for name, weights in contrasts.items()
    }
    batching_effects = [
        {
            "working_orders": working, "missed_reports": missed,
            **{
                metric: interval([
                    milliseconds(block[working, missed, BASELINE], metric) -
                    milliseconds(block[working, missed, BATCHED], metric)
                    for block in blocks
                ])
                for metric in ("snapshot", "election_to_ready")
            },
        }
        for working, missed in CONDITIONS
    ]
    return {"cell_means_ms": rows, "baseline_effects_ms": baseline_effects,
            "batching_savings_ms": batching_effects}


def plot(rows, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fields = (*STAGES, "other")
    labels = ("Venue replay", "Snapshot verification", "Reconciliation", "Other")
    colors = ("#5078BE", "#E58943", "#26877C", "#B6C1D0")
    fig, ax = plt.subplots(figsize=(10.3, 5.5), layout="constrained")
    for index, row in enumerate(rows):
        position = index // 2 + (-0.19 if index % 2 == 0 else 0.19)
        bottom = 0
        for field, label, color in zip(fields, labels, colors):
            value = row[field] if field != "other" else row["election_to_ready"] - bottom
            ax.bar(position, value, .31, bottom=bottom, color=color, label=label if index == 0 else None)
            bottom += value
        ax.text(position, bottom + 2, f"{bottom:.1f}", ha="center", fontsize=9, color="#24354B")
        ax.text(position, -4, "1" if index % 2 == 0 else "32", ha="center", va="top",
                fontsize=9, color="#455670", clip_on=False)
    ax.set_xticks(range(4), [f"{working} working\n{missed} missed" for working, missed in CONDITIONS])
    ax.tick_params(axis="x", pad=22, length=0)
    ax.set_ylabel("Mean election-to-READY time (ms)")
    ax.set_xlabel("Working orders and missed execution reports", labelpad=12)
    ax.set_title("Where OMS recovery spends time", loc="left", weight="bold", fontsize=18, pad=18)
    ax.set_ylim(0, max(row["election_to_ready"] for row in rows) * 1.19)
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#E1E8F0")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.legend(loc="upper left", frameon=False, ncols=2, fontsize=9)
    ax.text(0.99, 0.97, "Orders per snapshot request under each bar",
            transform=ax.transAxes, ha="right", va="top", fontsize=9, color="#455670")
    fig.savefig(output, dpi=160, facecolor="white")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--chart", type=Path)
    args = parser.parse_args()
    summary = summarize(read_blocks(args.results))
    if args.chart:
        plot(summary["cell_means_ms"], args.chart)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
