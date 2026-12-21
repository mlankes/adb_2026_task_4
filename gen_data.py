#!/usr/bin/env python3
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean, median, stdev

GROUP_COLS = (
    "task",
    "scenario",
    "isolation",
    "deadlock_policy",
    "locking_strategy",
    "retry_strategy",
    "num_tasks",
    "queries_per_task",
    "tuple_count",
)

METRICS = (
    ("writer_elapsed_ms", "writer_ms"),
    ("run_elapsed_ms", "run_ms"),
    ("reader_executions", "reader"),
    ("deadlocks_detected", "deadlocks"),
    ("abort_requests", "aborts"),
    ("dirty_read_observations", "dirty"),
    ("non_repeatable_read_observations", "non_rep"),
)


def fmt_num(value: float | None) -> str:
    if value is None:
        return "-"
    if value.is_integer():
        return f"{int(value):,}"
    return f"{value:,.1f}"


def parse_float(raw: str) -> float | None:
    raw = raw.strip()
    return float(raw) if raw else None


def load_groups(path: Path) -> tuple[list[dict[str, str]], dict[tuple[str, ...], list[dict[str, str]]]]:
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    groups: dict[tuple[str, ...], list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        key = tuple(row[col].strip() for col in GROUP_COLS)
        groups[key].append(row)
    return rows, groups


def summarize_file(path: Path, verbose: bool) -> None:
    rows, groups = load_groups(path)
    if not rows:
        print(f"=== {path} (empty) ===")
        return

    # Show constant config fields once, and keep varying fields as table columns.
    varying_cols = [
        col for col in GROUP_COLS
        if len({row[col].strip() for row in rows}) > 1
    ]
    constant_info = [
        f"{col}={rows[0][col].strip()}"
        for col in GROUP_COLS
        if col not in varying_cols and col != "task"
    ]

    print(f"\n=== {path} ===")
    print("Constant:", ", ".join(constant_info))

    short_labels = {
        "scenario": "scenario",
        "isolation": "isolation",
        "deadlock_policy": "policy",
        "locking_strategy": "locking",
        "retry_strategy": "retry",
        "num_tasks": "tasks",
        "queries_per_task": "queries",
        "tuple_count": "tuples",
        "task": "task",
    }

    headers = [short_labels[c] for c in varying_cols] + ["C/T/S"] + [label for _, label in METRICS]
    table_rows: list[list[str]] = []
    verbose_blocks: list[str] = []

    for key, group_rows in groups.items():
        key_map = dict(zip(GROUP_COLS, key))
        completed = [r for r in group_rows if r["status"].strip() == "COMPLETED"]
        timeouts = sum(1 for r in group_rows if r["status"].strip() == "TIMEOUT")
        skipped = sum(1 for r in group_rows if r["status"].strip() == "SKIPPED")
        other = len(group_rows) - len(completed) - timeouts - skipped

        status_str = f"{len(completed)}/{timeouts}/{skipped}"
        if other:
            status_str += f" (+{other} err)"

        row_cells = [key_map[c] for c in varying_cols] + [status_str]
        detail_lines: list[str] = []

        for col, label in METRICS:
            vals = [v for r in completed if (v := parse_float(r[col])) is not None]
            if vals:
                med = median(vals)
                row_cells.append(fmt_num(med))
                if verbose:
                    sd = fmt_num(stdev(vals)) if len(vals) > 1 else "-"
                    raw = ", ".join(fmt_num(v) for v in vals)
                    detail_lines.append(
                        f"  {label:<10} med={fmt_num(med):>10}  mean={fmt_num(mean(vals)):>10}  "
                        f"min={fmt_num(min(vals)):>10}  max={fmt_num(max(vals)):>10}  "
                        f"std={sd:>9}  [{raw}]"
                    )
            else:
                row_cells.append("-")

        table_rows.append(row_cells)
        if verbose and detail_lines:
            desc = " ".join(f"{short_labels[c]}={key_map[c]}" for c in varying_cols)
            verbose_blocks.append(f"\n[{desc}] ({status_str})\n" + "\n".join(detail_lines))

    widths = [max(len(h), *(len(r[i]) for r in table_rows)) for i, h in enumerate(headers)]
    left_count = len(varying_cols)

    def format_row(cells: list[str]) -> str:
        return "  ".join(
            cell.ljust(w) if i < left_count else cell.rjust(w)
            for i, (cell, w) in enumerate(zip(cells, widths))
        )

    print("C/T/S = COMPLETED / TIMEOUT / SKIPPED; metrics are medians of COMPLETED rows.\n")
    print(format_row(headers))
    print("-" * (sum(widths) + 2 * (len(widths) - 1)))
    for r in table_rows:
        print(format_row(r))

    if verbose and verbose_blocks:
        print("\n--- Detailed stats (COMPLETED trials) ---")
        print("\n".join(verbose_blocks))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compute median (and optional detailed) summary stats from Homework 4 benchmark CSVs."
    )
    parser.add_argument("files", nargs="+", type=Path, help="Benchmark CSV file(s)")
    parser.add_argument(
        "-v", "--verbose", action="store_true",
        help="Also print mean, min, max, sample std, and raw COMPLETED values",
    )
    args = parser.parse_args()

    for path in args.files:
        summarize_file(path, args.verbose)


if __name__ == "__main__":
    main()