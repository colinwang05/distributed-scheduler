#!/usr/bin/env python3
"""Compares Google Benchmark JSON files by median wall time.

usage: compare.py BEFORE.json AFTER.json [MORE.json ...]

Prints a Markdown table: the median of each file, then AFTER's speedup over
BEFORE (above 1 means faster). Runs must use --benchmark_repetitions.
"""
import json
import sys


def medians(path):
    with open(path) as f:
        runs = json.load(f)["benchmarks"]
    out = {}
    for run in runs:
        if run.get("aggregate_name") == "median":
            out[run["run_name"]] = (run["real_time"], run["time_unit"])
    return out


def main(paths):
    if len(paths) < 2:
        sys.exit(__doc__)
    files = [medians(p) for p in paths]
    names = [p.rsplit("/", 1)[-1].removesuffix(".json") for p in paths]
    print("| Benchmark | " + " | ".join(names) + f" | {names[-1]} vs {names[0]} |")
    print("|---|" + "---:|" * (len(names) + 1))
    for name, (before, unit) in files[0].items():
        cells = []
        for f in files:
            time = f.get(name)
            cells.append(f"{time[0]:.3g} {time[1]}" if time else "n/a")
        after = files[-1].get(name)
        speedup = f"{before / after[0]:.2f}x" if after else "n/a"
        short = name.removeprefix("BM_").replace("/real_time", "")
        print(f"| {short} | " + " | ".join(cells) + f" | {speedup} |")


if __name__ == "__main__":
    main(sys.argv[1:])
