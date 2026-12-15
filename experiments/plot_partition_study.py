#!/usr/bin/env python3
"""Render partition milestones from the experiment's saved results."""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from partition_study import CONDITIONS

LABELS = ("Venue reachable\nfrom majority", "Venue unreachable\nfrom majority")
ELECTION = "#3D63AC"
RESTORE = "#85633B"
TAKEOVER = "#AE5518"
READY = "#167F70"
INK = "#18263D"


def interval(axis, row, values, color, marker):
    median = values["median"]
    axis.errorbar(
        median, row, xerr=[[median - values["min"]], [values["max"] - median]],
        fmt=marker, color=color, elinewidth=1.4, capsize=3, markersize=6, zorder=3,
    )


def plot(data, output):
    fig, (overall, after) = plt.subplots(
        1, 2, figsize=(11.6, 5.2), sharey=True, gridspec_kw={"width_ratios": [1, .8]},
    )
    fig.subplots_adjust(left=.205, bottom=.19, top=.68, right=.968, wspace=.28)
    fig.text(.06, .906, "Raft election and safe trading during a partition",
             color=INK, fontsize=20, weight="bold")
    fig.text(.06, .838, f"{data['blocks']} trials per condition. Points show medians and lines show observed ranges.",
             fontsize=11, color="#455670")
    entries = (
        ("Election observed", ELECTION, "o"), ("Venue link restored", RESTORE, "v"),
        ("Gateway takeover", TAKEOVER, "D"), ("Safe to trade", READY, "s"),
    )
    handles = [Line2D([0], [0], color=color, marker=marker, label=name)
               for name, color, marker in entries]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(.055, .819),
               ncols=4, frameon=False, fontsize=10)

    for y, condition in zip((1, 0), CONDITIONS):
        values = data["summary"][condition]
        interval(overall, y + .23, values["partition_to_election_ms"], ELECTION, "o")
        interval(overall, y, values["partition_to_takeover_ms"], TAKEOVER, "D")
        interval(overall, y - .23, values["partition_to_ready_ms"], READY, "s")
        if "election_to_venue_restore_ms" in values:
            interval(after, y + .23, values["election_to_venue_restore_ms"], RESTORE, "v")
        interval(after, y, values["election_to_takeover_ms"], TAKEOVER, "D")
        ready = values["election_to_ready_ms"]
        interval(after, y - .23, ready, READY, "s")
        after.annotate(f'{ready["median"]:.1f} ms', (ready["median"], y - .23),
                       xytext=(-5 if y == 0 else 8, -13), textcoords="offset points",
                       ha="right" if y == 0 else "left", color=READY, weight="bold")

    overall.set_yticks((1, 0), LABELS)
    overall.set_ylim(-.57, 1.52)
    overall.set_title("From start of partition", loc="left", color=INK, weight="bold")
    after.set_title("From observed election", loc="left", color=INK, weight="bold")
    for axis in (overall, after):
        axis.set_xlim(left=0)
        axis.set_xlabel("Elapsed time (ms)", labelpad=10)
        axis.set_axisbelow(True)
        axis.grid(axis="x", color="#DFE7F0")
        axis.axhline(.5, color="#DFE7F0", linewidth=1)
        axis.tick_params(length=0, pad=6)
        axis.spines[["top", "right", "left"]].set_visible(False)
    fig.text(.06, .045, "Three Raft processes and one simulated exchange on a single host",
             fontsize=10, color="#455670")
    fig.savefig(output, dpi=160, facecolor="white")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("chart", type=Path)
    args = parser.parse_args()
    plot(json.loads(args.results.read_text()), args.chart)


if __name__ == "__main__":
    main()
