import argparse
import csv
import shlex
import subprocess
import sys
from pathlib import Path


ORGANIZER = Path(__file__).with_name("StartOrganizer.py")
REQUIRED_COLUMNS = (
    "host_count", "bootstrap_count", "alpha", "bucket_size",
    "held_keys", "desired_keys", "key_range", "label",
)
OPTIONAL_COLUMNS = {
    "seed": "--seed",
    "phase_timeout": "--phase-timeout",
    "fail_peers": "--fail-peers",
    "packet_loss_percent": "--packet-loss-percent",
}


def load_cases(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        header = next(([field.strip() for field in row] for row in reader
                       if any(field.strip() for field in row)), [])
        columns = set(header)
        missing = set(REQUIRED_COLUMNS) - columns
        unknown = columns - set(REQUIRED_COLUMNS) - OPTIONAL_COLUMNS.keys()
        if missing:
            expected = ",".join((*REQUIRED_COLUMNS, *OPTIONAL_COLUMNS))
            raise ValueError(
                f"{path}: missing CSV columns: {', '.join(sorted(missing))}\n"
                f"The first nonblank row must be the comma-separated header, for example:\n{expected}"
            )
        if unknown:
            raise ValueError(f"Unknown CSV columns: {', '.join(sorted(unknown))}")
        if len(columns) != len(header):
            raise ValueError("CSV column headers must be unique")

        cases = []
        for row in reader:
            if len(row) > len(header):
                raise ValueError(f"CSV line {reader.line_num} has too many fields")
            values = {key: value.strip() for key, value in zip(header, row)}
            if not any(values.values()):
                continue
            for field in REQUIRED_COLUMNS:
                if not values.get(field):
                    raise ValueError(f"CSV line {reader.line_num} is missing {field}")
            command = [sys.executable, str(ORGANIZER), *(values[key] for key in REQUIRED_COLUMNS)]
            for key, flag in OPTIONAL_COLUMNS.items():
                if values.get(key):
                    command.extend([flag, values[key]])
            cases.append((values["label"], command))
    if not cases:
        raise ValueError("The CSV contains no test cases")
    return cases


def run_cases(cases, dry_run):
    failed = []
    for number, (label, command) in enumerate(cases, start=1):
        print(f"[{number}/{len(cases)}] {label}", flush=True)
        if dry_run:
            print(shlex.join(command))
            continue
        result = subprocess.run(command)
        if result.returncode:
            failed.append((number, label, result.returncode))
            print(f"  Failed with exit status {result.returncode}", flush=True)
    if dry_run:
        print(f"Previewed {len(cases)} cases")
    else:
        print(f"Finished {len(cases)} cases, {len(failed)} failed")
        for number, label, status in failed:
            print(f"  Case {number} ({label}) exited with status {status}")
    return int(bool(failed))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run a CSV list of Mininet experiment cases")
    parser.add_argument("cases", type=Path)
    parser.add_argument("--dry-run", action="store_true", help="Print commands without running them")
    args = parser.parse_args()
    try:
        sys.exit(run_cases(load_cases(args.cases), args.dry_run))
    except (OSError, ValueError, csv.Error) as exc:
        parser.exit(1, f"{exc}\n")
    except KeyboardInterrupt:
        parser.exit(130, "\nBatch interrupted\n")
