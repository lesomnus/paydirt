"""Check the per-case ledger against the pinned reference and an optional Go run."""

import argparse
import csv
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REVISION = "714a1431fa880b0eb5deaf9395aa050cdd7f89ac"
PACKAGE = "github.com/lesomnus/payday/internal/apptest/cmd"
DECLARATION = re.compile(r"^func\s+(Test\w+)\s*\(\s*\w+\s+\*testing\.T\s*\)")
ENVIRONMENTS = {
    "unit", "cli/native", "native/rekor-v1+v2", "native/witness-store+log", "store/sqlite", "store/postgres", "store/sqlite+postgres",
    "native/opensearch", "connect/sqlite", "connect/sqlite+postgres", "connect/sqlite+opensearch",
    "connect/postgres-notify", "connect/postgres+nats",
    "connect/tls-sqlite", "connect/cookies-sqlite", "connect/grant-source",
    "connect/sqlite+postgres;drpc/opfs", "connect/sqlite+spicedb",
}


def inventory(checkout):
    revision = subprocess.check_output(["git", "-C", checkout, "rev-parse", "HEAD"], text=True).strip()
    if revision != REVISION:
        raise ValueError(f"expected Payday {REVISION}, found {revision}")
    found = {}
    for path in sorted((checkout / "internal/apptest/cmd").glob("*_test.go")):
        for line, decl in enumerate(path.read_text().splitlines(), start=1):
            if match := DECLARATION.match(decl):
                name = match[1]
                if name in found:
                    raise ValueError(f"duplicate Go test {name}")
                found[name] = (path.name, str(line))
    if not found:
        raise ValueError("no Go reference tests found")
    return found


def check_run(path, names):
    outcomes = {}
    success = False
    # What each test printed, and what the package printed outside any test
    # (a build error, a panic, a timeout), to name what failed in the log.
    printed = {}
    failed = []
    with path.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event.get("Package") != PACKAGE:
                continue
            result = event.get("Action")
            name = event.get("Test")
            if result == "output":
                printed.setdefault(name, []).append(event.get("Output", ""))
            if name and result == "fail":
                failed.append(name)
            if not name and result in ("pass", "fail"):
                success = result == "pass"
            if name and "/" not in name and result in ("pass", "fail", "skip"):
                if name in outcomes:
                    raise ValueError(f"duplicate result for {name}, use go test -count=1")
                outcomes[name] = result
    if not success or outcomes != dict.fromkeys(names, "pass"):
        missing = sorted(set(names) - outcomes.keys())
        extra = sorted(outcomes.keys() - names)
        incomplete = {k: v for k, v in outcomes.items() if v != "pass"}
        report(failed, printed, missing)
        raise ValueError(f"incomplete reference run, missing={missing} extra={extra} outcomes={incomplete}")


def report(failed, printed, missing):
    """Prints, to stderr, each failed test with what it printed; and what the
    package printed outside its tests when a test failed by ending the run
    (a panic or a timeout) or none ran at all."""
    for name in failed:
        print(f"--- FAIL: {name}", file=sys.stderr)
        sys.stderr.writelines(printed.get(name, []))
    if missing or not failed:
        print("--- package output", file=sys.stderr)
        sys.stderr.writelines(printed.get(None, []))
    sys.stderr.flush()


STATUSES = ("verified", "tracked", "deferred", "not-applicable")


def validate(row):
    case = row["go_test"]
    proof = row["evidence"]
    status = row["status"]
    issue = row["issue"]
    reason = row["reason"]
    if status not in STATUSES:
        raise ValueError(f"{case} has unknown status {status}")
    if status == "verified" and (issue != "-" or not proof):
        raise ValueError(f"{case} needs executable evidence")
    if status in ("tracked", "deferred") and not re.fullmatch(r"[1-9][0-9]*", issue):
        raise ValueError(f"{case} needs a follow-up issue")
    if status in ("deferred", "not-applicable") and not reason.strip():
        raise ValueError(f"{case} needs a reason it is {status}")
    if status == "not-applicable" and (issue != "-" or proof):
        raise ValueError(f"{case} is not-applicable, so has no evidence and no follow-up issue")
    if "\t" in reason or "\n" in reason:
        raise ValueError(f"{case} has a reason that is not one line")
    if bool(proof) != bool(row["environment"]):
        raise ValueError(f"{case} must pair its evidence with an environment")
    if not proof:
        return
    if row["environment"] not in ENVIRONMENTS:
        raise ValueError(f"{case} has unknown environment {row['environment']}")
    path, anchor, line = proof.partition("#L")
    if not anchor or not line.isdecimal() or not (ROOT / path).resolve().is_relative_to(ROOT):
        raise ValueError(f"{case} has invalid evidence {proof}")
    source = (ROOT / path).read_text().splitlines()
    if not 1 <= int(line) <= len(source) or not source[int(line) - 1].strip():
        raise ValueError(f"{case} has missing evidence at {proof}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path, help="Go Payday checkout at the pinned revision")
    parser.add_argument("--go-json", type=Path, help="complete go test -json ./cmd -count=1 output")
    args = parser.parse_args()
    expected = inventory(args.checkout)
    with (ROOT / "docs/reference-tests.tsv").open(newline="") as table:
        rows = list(csv.DictReader(table, delimiter="\t"))
    if any(None in r or None in r.values() for r in rows):
        raise ValueError("every ledger row has the eight columns")
    actual = {r["go_test"]: (r["file"], r["line"]) for r in rows}
    if len(actual) != len(rows):
        raise ValueError("duplicate ledger entries")
    if actual != expected:
        added = expected.keys() - actual.keys()
        removed = actual.keys() - expected.keys()
        moved = {n for n in expected.keys() & actual.keys() if expected[n] != actual[n]}
        raise ValueError(f"reference drift: added={sorted(added)} removed={sorted(removed)} moved={sorted(moved)}")
    for row in rows:
        validate(row)
    if args.go_json:
        check_run(args.go_json, set(actual))
    counts = Counter(r["status"] for r in rows)
    print(f"{len(rows)} Go cases: {dict((s, counts[s]) for s in STATUSES)}")
    if args.go_json:
        print(f"All {len(rows)} Go cases ran and passed.")


if __name__ == "__main__":
    main()
