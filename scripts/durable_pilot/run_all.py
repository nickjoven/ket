#!/usr/bin/env python3
"""Run every qkl1 recovery-review suite and write docs/durable-pilot/evaluation.json.

Each suite runs in its own temporary stores. The evaluation records the
ket commit under test, tool versions, and per-case verdicts; values that
vary run to run (CIDs, Dolt hashes, temp paths) are left out so two runs
on the same code produce the same file.

Usage: python3 -I scripts/durable_pilot/run_all.py --ket target/debug/ket [--workdir DIR]
"""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
OUT = REPO / "docs" / "durable-pilot" / "evaluation.json"


def run(args):
    r = subprocess.run([sys.executable, "-I", *args], capture_output=True, text=True, timeout=900)
    if r.returncode not in (0, 1):
        raise RuntimeError(f"{args[0]} exited {r.returncode}: {r.stderr[-400:]}")
    return json.loads(r.stdout)


def strip(result):
    """Keep only stable fields: case, verdict, expected, observed."""
    keep = {k: result[k] for k in ("case", "verdict", "expected", "observed", "error") if k in result}
    return keep


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ket", required=True)
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    wd = ["--workdir", a.workdir] if a.workdir else []

    suites = []
    pw = run([str(HERE / "ket_projection_window.py"), "--ket", a.ket, *wd])
    suites.append({"suite": pw["suite"], "results": [strip(r) for r in pw["results"]]})
    ds = run([str(HERE / "dolt_snapshot_probe.py"), "--ket", a.ket, *wd])
    suites.append({"suite": ds["suite"], "results": [strip(r) for r in ds["results"]]})
    pc = run([str(HERE / "provider_cases.py"), *wd])
    suites.append({"suite": pc["suite"], "results": [strip(r) for r in pc["results"]]})
    re_ = run([str(HERE / "reference_eligibility.py")])
    suites.append(
        {
            "suite": re_["suite"],
            "results": [
                {
                    "case": "all_named_cases",
                    "verdict": "as_expected" if not re_["disagreements"] else "finding",
                    "observed": {
                        "own_cases": re_["own_cases"],
                        "contract_cases": re_["contract_cases"],
                        "c1_cases": re_["c1_cases"],
                        "disagreements": re_["disagreements"],
                    },
                }
            ],
        }
    )

    git = lambda *x: subprocess.run(["git", "-C", str(REPO), *x], capture_output=True, text=True).stdout.strip()
    dolt = shutil.which("dolt")
    dolt_version = subprocess.run([dolt, "version"], capture_output=True, text=True).stdout.splitlines()[0] if dolt else None
    tally = {}
    for s in suites:
        for r in s["results"]:
            tally[r["verdict"]] = tally.get(r["verdict"], 0) + 1
    evaluation = {
        "schema_version": 1,
        "task": "qkl1",
        "role": "RECOVERY_REVIEW",
        "contract": {"frozen": "d92296f", "clarification": "7724c54 (C1)"},
        # The last commit touching ket's code, not HEAD: committing this file
        # moves HEAD, but the code under test does not change.
        "ket_under_test": git("log", "-1", "--format=%H", "--", "Cargo.toml", "Cargo.lock", "ket-*"),
        "environment": {"python": sys.version.split()[0], "dolt": dolt_version},
        "fixture_only": True,
        "adapters_covered": [],
        "tally": tally,
        "suites": suites,
    }
    text = json.dumps(evaluation, indent=2, sort_keys=True) + "\n"
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(text)
    print(json.dumps({"out": a.out, "tally": tally}))


if __name__ == "__main__":
    main()
