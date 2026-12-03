import argparse
import json
import math
from collections import Counter
from pathlib import Path
from statistics import fmean, median


LOOKUP_TIMING_FIELDS = {
    "lookup_latency_ms": "Lookup latency (modeled)",
    "lookup_elapsed_ms": "Lookup elapsed time (observed)",
}
FIELDS = {
    **LOOKUP_TIMING_FIELDS,
    "selected_rtt_ms": "Selected provider RTT",
    "best_rtt_ms": "Best provider RTT",
    "latency_gap_ms": "Extra RTT",
}
PERCENTILES = (25, 75, 90, 95, 99)


def describe(values):
    if not values:
        return {"count": 0}

    ordered = sorted(values)
    metrics = {
        "count": len(ordered),
        "min": ordered[0],
        "mean": fmean(ordered),
        "median": median(ordered),
        "max": ordered[-1],
    }
    for percentile in PERCENTILES:
        index = (len(ordered) - 1) * percentile / 100
        lower = int(index)
        upper = min(lower + 1, len(ordered) - 1)
        fraction = index - lower
        metrics[f"p{percentile}"] = ordered[lower] + (ordered[upper] - ordered[lower]) * fraction
    return metrics


def summarize(path):
    statuses = Counter()
    latencies = {field: [] for field in FIELDS}
    optimal = 0
    comparable = 0
    with path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                status = row["status"]
                if not isinstance(status, str):
                    raise ValueError("status must be a string")
                statuses[status] += 1
                if status == "remote":
                    for field, values in latencies.items():
                        value = row.get(field)
                        if value is not None:
                            if type(value) not in (int, float) or not math.isfinite(value):
                                raise ValueError(f"{field} must be a finite number or null")
                            values.append(value)
                    if row.get("latency_gap_ms") is not None:
                        comparable += 1
                        optimal += row["latency_gap_ms"] == 0
            except (ValueError, TypeError, KeyError) as exc:
                raise ValueError(f"{path}:{line_number}: invalid lookup record ({exc})") from exc
    return {
        "lookup_attempts": sum(statuses.values()),
        "statuses": dict(statuses),
        "comparable_remote_lookups": comparable,
        "optimal_remote_lookups": optimal,
        "optimal_provider_rate": optimal / comparable if comparable else None,
        "latency_ms": {field: describe(values) for field, values in latencies.items()},
    }


def print_report(report):
    print(f"Lookup attempts: {report['lookup_attempts']}")
    for status, count in sorted(report["statuses"].items()):
        print(f"  {status}: {count}")
    rate = report["optimal_provider_rate"]
    if rate is None:
        print("Optimal-provider rate: no comparable remote lookups")
    else:
        print(
            f"Optimal-provider rate: {rate:.1%} "
            f"({report['optimal_remote_lookups']}/{report['comparable_remote_lookups']})"
        )

    for field, label in FIELDS.items():
        metrics = report["latency_ms"][field]
        print(f"\n{label} ({metrics['count']} samples)")
        if metrics["count"]:
            for stat in ("min", "mean", "median", *(f"p{p}" for p in PERCENTILES), "max"):
                print(f"  {stat:6} {metrics[stat]:.3f} ms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Get latency statistics from lookup-analysis.jsonl")
    parser.add_argument("lookup_file", type=Path)
    parser.add_argument("--json", action="store_true", help="Print machine-readable metrics")
    args = parser.parse_args()
    try:
        report = summarize(args.lookup_file)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print_report(report)
