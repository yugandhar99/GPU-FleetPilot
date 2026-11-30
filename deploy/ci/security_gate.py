"""Fail on high/critical findings while retaining full machine-readable reports."""

import argparse
import json
from pathlib import Path

BLOCKING = {"HIGH", "CRITICAL"}


def findings(report):
    for result in report.get("Results", []):
        for kind in ("Vulnerabilities", "Misconfigurations", "Secrets"):
            yield from result.get(kind) or ()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    args = parser.parse_args()
    blocked = False
    for path in args.reports:
        rows = list(findings(json.loads(path.read_text())))
        severe = sum(item.get("Severity") in BLOCKING for item in rows)
        print(f"{path.name}: {len(rows)} total findings, {severe} high or critical")
        blocked |= severe > 0
    raise SystemExit(int(blocked))


if __name__ == "__main__":
    main()
