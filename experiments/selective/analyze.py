"""Summarize matched selective-recovery trials and render the comparison."""

import argparse
import json
import random
from itertools import product
from pathlib import Path
from statistics import mean, median, quantiles

from experiments.selective.study import LATENCIES, LOCALITIES, SYMBOLS


def load_pairs(path):
    data = json.loads(path.read_text())
    indexed = {}
    for trial in data["trials"]:
        key = (trial["block"], trial["locality"], trial["latency_ms"], trial["mode"])
        if key in indexed:
            raise ValueError(f"duplicate trial {key}")
        indexed[key] = trial
    cells = {}
    for locality, latency in product(LOCALITIES, LATENCIES):
        pairs = [
            (indexed[block, locality, latency, "Global"], indexed[block, locality, latency, "Selective"])
            for block in range(1, data["blocks"] + 1)
        ]
        if any(global_run["first_requested"] != selective["first_requested"]
               for global_run, selective in pairs):
            raise ValueError("paired runs used different client priority")
        cells[locality, latency] = pairs
    if len(indexed) != 2 * len(cells) * data["blocks"]:
        raise ValueError("unexpected number of trials")
    return data, cells


def summarize_comparison(pairs, extract):
    baseline = [extract(global_run) for global_run, _ in pairs]
    selective = [extract(selective_run) for _, selective_run in pairs]
    differences = [g - s for g, s in zip(baseline, selective)]
    rng = random.Random(42108)
    samples = [mean(rng.choices(differences, k=len(differences))) for _ in range(10_000)]
    pct = quantiles(samples, n=40, method="inclusive")
    return {
        "global_median": round(median(baseline), 3),
        "selective_median": round(median(selective), 3),
        "mean_saved": round(mean(differences), 3),
        "paired_95_percent_interval": [round(pct[0], 3), round(pct[-1], 3)],
    }


def admission(trial, symbol):
    return trial["election_to_first_admission_ms"][symbol]


def summarize(data, cells):
    rows = []
    for (locality, latency), pairs in cells.items():
        metrics = {
            "priority_admission_ms": lambda t: admission(t, t["first_requested"]),
            "ES_admission_ms": lambda t: admission(t, "ES"),
            "NQ_admission_ms": lambda t: admission(t, "NQ"),
            "full_ready_ms": lambda t: t["election_to_full_ready_ms"],
            "venue_requests": lambda t: t["venue_requests_until_full_ready"],
        }
        if locality != "Split":
            hot = locality.split()[0]
            quiet = next(symbol for symbol in SYMBOLS if symbol != hot)
            metrics["hot_admission_ms"] = lambda t: admission(t, hot)
            metrics["quiet_admission_ms"] = lambda t: admission(t, quiet)
        counts = {
            mode: sum(sum(pair[index]["waited_past_deadline"].values()) for pair in pairs)
            for index, mode in enumerate(("Global", "Selective"))
        }
        rows.append({"locality": locality, "added_rpc_latency_ms": latency,
                     "deadline_misses": counts,
                     "comparison": {name: summarize_comparison(pairs, metric)
                                    for name, metric in metrics.items()}})
    return {"trials": len(data["trials"]), "deadline_ms": data["first_admission_deadline_ms"],
            "conditions": rows}


def plot(summary, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    ink = "#20324B"
    colors = {0: "#3278A4", 2.5: "#B45D31"}
    rows = summary["conditions"]
    fig, axes = plt.subplots(1, 2, figsize=(12.4, 5.8), sharey=True,
                             gridspec_kw={"width_ratios": [1.15, 1]})
    fig.subplots_adjust(left=.2, right=.955, top=.71, bottom=.185, wspace=.28)
    fig.text(.072, .925, "Selective recovery brings forward order admission", color=ink,
             fontsize=21, weight="bold")
    fig.text(.072, .858, "Positive values favor selective recovery. Dots show mean paired savings "
             "and lines show 95% bootstrap intervals.", color="#4B6078", fontsize=10)
    handles = [Line2D([0], [0], marker="o", color=color, label=f"{latency:g} ms added per venue RPC")
               for latency, color in colors.items()]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(.067, .827),
               frameon=False, ncols=2, fontsize=10)
    locality_y = {name: 2 - index for index, name in enumerate(LOCALITIES)}
    metrics = ("priority_admission_ms", "full_ready_ms")
    titles = ("First requested instrument", "Full READY after all six submissions")
    for ax, metric, title in zip(axes, metrics, titles):
        bounds = [0]
        for row in rows:
            latency = row["added_rpc_latency_ms"]
            result = row["comparison"][metric]
            saving = result["mean_saved"]
            lo, hi = result["paired_95_percent_interval"]
            ypos = locality_y[row["locality"]] + (.15 if latency == 0 else -.15)
            ax.errorbar(saving, ypos, xerr=[[saving - lo], [hi - saving]],
                        color=colors[latency], fmt="o", markersize=6, capsize=3)
            bounds.extend([lo, hi])
        padding = max(bounds) - min(bounds)
        ax.set_xlim(min(bounds) - .08 * padding, max(bounds) + .10 * padding)
        ax.axvline(0, color="#718299", linewidth=1)
        ax.grid(axis="x", color="#E1E8EF")
        ax.set_axisbelow(True)
        ax.set_title(title, loc="left", color=ink, weight="bold")
        ax.set_xlabel("Time saved (ms)", labelpad=9)
        ax.tick_params(length=0, pad=6)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.set_ylim(-.55, 2.55)
    axes[0].set_yticks([2, 1, 0], ["Missed fills in ES", "Missed fills in NQ", "Missed fills split"])
    fig.text(.072, .043, "Matched workloads with 30 working orders per instrument, "
             "48 missed reports and 16 continuing fills.", fontsize=10, color="#4B6078")
    fig.savefig(output, dpi=145, facecolor="white")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--chart", type=Path)
    args = parser.parse_args()
    data, cells = load_pairs(args.results)
    summary = summarize(data, cells)
    if args.chart:
        plot(summary, args.chart)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
