"""Quality gate: stop the pipeline if too much incoming data is bad.

A sudden jump in broken or rejected records usually means an upstream bug
(a new app release sending a different schema). Failing loudly here keeps bad
numbers off the dashboard and alerts the on-call engineer through Airflow.
"""

import argparse
import json
import os
import sys
from pathlib import Path


def check(metrics: dict, max_bad_pct: float = 5.0) -> list[str]:
    problems = []
    total = metrics.get("bronze_rows", 0) + metrics.get("quarantined", 0)
    if metrics.get("silver_events", 0) == 0:
        problems.append("no clean events produced")
    if total:
        bad_pct = 100.0 * (metrics.get("quarantined", 0) + metrics.get("rejected", 0)) / total
        if bad_pct > max_bad_pct:
            problems.append(f"{bad_pct:.1f}% of records were bad (limit {max_bad_pct}%)")
    return problems


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", default=os.getenv("LAKE_DIR", "lake"))
    p.add_argument("--max-bad-pct", type=float, default=float(os.getenv("MAX_BAD_PCT", "5")))
    a = p.parse_args()
    metrics = json.loads((Path(a.lake) / "metrics" / "last_run.json").read_text())
    problems = check(metrics, a.max_bad_pct)
    print(json.dumps(metrics, indent=2))
    if problems:
        print("QUALITY GATE FAILED: " + "; ".join(problems))
        sys.exit(1)
    print("Quality gate passed")


if __name__ == "__main__":
    main()
