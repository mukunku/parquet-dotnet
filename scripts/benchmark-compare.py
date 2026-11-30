"""Compares two BenchmarkDotNet result folders and prints a markdown table, used by the benchmark CI job.

usage: benchmark-compare.py <baseline results dir> <current results dir> <baseline name>

Reads the *-report.csv files BenchmarkDotNet writes by default. Rows are matched by benchmark method plus every column
that differs between rows (the benchmark parameters, e.g. CM); job settings are the same in every row and are ignored.
"""
import csv
import glob
import os
import sys

MARKER = "<!-- benchmark-results -->"
TIME_UNITS = {"ns": 1, "us": 1e3, "μs": 1e3, "ms": 1e6, "s": 1e9}
SIZE_UNITS = {"B": 1, "KB": 1024, "MB": 1024 ** 2, "GB": 1024 ** 3}
NOISE = 10  # percent; changes below this are typical run to run variation on shared runners


def read_rows(results_dir):
    rows = []
    for path in sorted(glob.glob(os.path.join(results_dir, "*-report.csv"))):
        with open(path, newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                row["Benchmark"] = os.path.basename(path).split("-report")[0].split(".")[-1] + "." + row["Method"]
                rows.append(row)
    return rows


def parse(value, units):
    """'66.07 ms' -> nanoseconds, '140,116.98 KB' -> bytes, None when missing (e.g. 'NA' or '-')."""
    parts = (value or "").replace(",", "").split()
    if len(parts) != 2 or parts[1] not in units:
        return None
    try:
        return float(parts[0]) * units[parts[1]]
    except ValueError:
        return None


def change(old, new):
    if old is None or new is None or old == 0:
        return ""
    pct = (new - old) / old * 100
    flag = "🔴 " if pct > NOISE else ("🟢 " if pct < -NOISE else "")
    return f"{flag}{pct:+.1f}%"


def main():
    sys.stdout.reconfigure(encoding="utf-8")  # emoji, regardless of the console code page
    baseline_dir, current_dir, baseline_name = sys.argv[1:4]
    baseline, current = read_rows(baseline_dir), read_rows(current_dir)
    if not baseline or not current:
        print(f"{MARKER}\n### ⚖️ Benchmarks\n\nNo results found (baseline: {len(baseline)} rows, this change: {len(current)} rows).")
        return

    # measurements, not parameters: they differ from run to run, so they can't be used to match rows. Gen0/Gen1/Gen2
    # come from the memory diagnoser, the rest from other diagnosers and statistics columns.
    stats = {"Method", "Benchmark", "Job", "Mean", "Error", "StdDev", "StdErr", "Median", "Min", "Max", "Q1", "Q3",
             "Op/s", "Ratio", "RatioSD", "Rank", "Allocated", "Alloc Ratio", "Gen0", "Gen1", "Gen2",
             "Completed Work Items", "Lock Contentions", "Code Size", "Exceptions"}
    columns = [c for c in current[0].keys() if c not in stats]
    params = [c for c in columns if len({r.get(c) for r in baseline + current}) > 1]

    def key(r):
        return (r["Benchmark"],) + tuple(r.get(p, "") for p in params)

    old_by_key = {key(r): r for r in baseline}
    lines = [
        MARKER,
        f"### ⚖️ Benchmarks vs {baseline_name}",
        "",
        "| Benchmark | " + "".join(f"{p} | " for p in params)
        + f"Mean ({baseline_name}) | Mean (this change) | Change | Allocated ({baseline_name}) | Allocated (this change) | Change |",
        "|---|" + "---|" * len(params) + "--:|--:|--:|--:|--:|--:|",
    ]
    for r in current:
        old = old_by_key.get(key(r), {})
        lines.append(
            f"| {r['Benchmark']} | " + "".join(f"{r.get(p, '')} | " for p in params)
            + f"{old.get('Mean', 'n/a')} | {r['Mean']} | {change(parse(old.get('Mean'), TIME_UNITS), parse(r['Mean'], TIME_UNITS))} | "
            + f"{old.get('Allocated', 'n/a')} | {r['Allocated']} | {change(parse(old.get('Allocated'), SIZE_UNITS), parse(r['Allocated'], SIZE_UNITS))} |"
        )
    lines += [
        "",
        f"Both versions ran one after the other on the same runner. Shared CI runners are noisy, so time changes under "
        f"{NOISE}% are usually not meaningful (🔴 slower or more memory, 🟢 faster or less memory). Allocations are stable.",
    ]
    print("\n".join(lines))


if __name__ == "__main__":
    main()
