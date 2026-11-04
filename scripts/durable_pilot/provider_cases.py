#!/usr/bin/env python3
"""qkl1 RECOVERY_REVIEW: fake-provider retry and reconciliation cases.

Drives fake_provider.py in subprocesses so each crash is a real SIGKILL at a
contract hook, then recovers in a new process. Checks the contract's rules:
requests and logical effects are counted separately; with idempotency one
key yields one effect; without it an unacknowledged attempt becomes
`reconciliation_required` and is resolved by reconcile (found: reuse;
absent: a new explicit attempt), never by assuming success. A blind retry
is included as a negative control: it shows the duplicate effect that
reconciliation exists to prevent.

Usage: python3 -I scripts/durable_pilot/provider_cases.py [--out FILE]
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import fake_provider as fp  # noqa: E402


def op(d, *flags, crash=None, payload="result-A", key=None):
    env = dict(os.environ)
    env.pop("QKL1_CRASH", None)
    if crash:
        env["QKL1_CRASH"] = crash
    args = [sys.executable, "-I", str(HERE / "fake_provider.py"), "run", "--dir", str(d), "--payload", payload]
    if key:
        args += ["--key", key]
    r = subprocess.run(args + list(flags), env=env, capture_output=True, text=True, timeout=60)
    out = json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else None
    return r.returncode, out


def counts(d):
    return {
        "requests": len(fp._read(Path(d) / "provider" / "requests.jsonl")),
        "effects": len(fp._read(Path(d) / "provider" / "effects.jsonl")),
        "journal": [e["event"] for e in fp._read(Path(d) / "client" / "journal.jsonl")],
    }


def chain_ok(d):
    """Every journal event's prev is the hash of the one before it."""
    import hashlib

    events = fp._read(Path(d) / "client" / "journal.jsonl")
    for i, e in enumerate(events):
        want = hashlib.sha256(json.dumps(events[i - 1], sort_keys=True).encode()).hexdigest() if i else None
        if e["prev"] != want or e["seq"] != i + 1:
            return False
    return True


def case_idempotent_retry_after_effect(d):
    rc1, _ = op(d, "--idempotent", key="K1", crash="after_effect_before_reply")
    rc2, out = op(d, "--idempotent", key="K1")
    c = counts(d)
    obs = {
        "first_killed": rc1 == -9,
        "final_status": out and out["status"],
        "requests": c["requests"],
        "effects": c["effects"],
        "interrupted_attempt_retained": c["journal"].count("started") == 2,
        "journal_chain_ok": chain_ok(d),
    }
    exp = {"first_killed": True, "final_status": "completed", "requests": 2, "effects": 1,
           "interrupted_attempt_retained": True, "journal_chain_ok": True}
    return exp, obs


def case_reconcile_found(d):
    rc1, _ = op(d, crash="after_effect_before_reply")
    rc2, out = op(d)
    c = counts(d)
    obs = {
        "first_killed": rc1 == -9,
        "final_status": out and out["status"],
        "reused_found_effect": bool(out and out["reused"]),
        "requests": c["requests"],
        "effects": c["effects"],
        "journal": c["journal"],
    }
    exp = {"first_killed": True, "final_status": "completed", "reused_found_effect": True,
           "requests": 1, "effects": 1,
           "journal": ["started", "reconciliation_required", "reconciled_found"]}
    return exp, obs


def case_reconcile_absent(d):
    rc1, _ = op(d, crash="before_send")
    rc2, out = op(d)
    c = counts(d)
    obs = {
        "first_killed": rc1 == -9,
        "final_status": out and out["status"],
        "requests": c["requests"],
        "effects": c["effects"],
        "journal": c["journal"],
    }
    exp = {"first_killed": True, "final_status": "completed", "requests": 2, "effects": 1,
           "journal": ["started", "reconciliation_required", "reconciled_absent", "started", "outcome"]}
    return exp, obs


def case_blind_retry_duplicates(d):
    # Negative control: without idempotency or reconciliation, a retry after
    # an effect that was never acknowledged repeats the effect.
    rc1, _ = op(d, "--no-reconcile", crash="after_effect_before_reply")
    rc2, out = op(d, "--no-reconcile")
    c = counts(d)
    obs = {"first_killed": rc1 == -9, "final_status": out and out["status"], "effects": c["effects"]}
    exp = {"first_killed": True, "final_status": "completed", "effects": 2}
    return exp, obs


def case_provider_down_stays_uncertain(d):
    rc1, _ = op(d, crash="after_effect_before_reply")
    rc2, down = op(d, "--provider-down")
    after_down = counts(d)
    rc3, up = op(d)
    c = counts(d)
    obs = {
        "first_killed": rc1 == -9,
        "status_while_down": down and down["status"],
        "no_outcome_while_down": "outcome" not in after_down["journal"]
        and "reconciled_found" not in after_down["journal"],
        "status_after_recovery": up and up["status"],
        "effects": c["effects"],
    }
    exp = {"first_killed": True, "status_while_down": "reconciliation_required",
           "no_outcome_while_down": True, "status_after_recovery": "completed", "effects": 1}
    return exp, obs


def case_key_payload_conflict(d):
    p = fp.FakeProvider(Path(d) / "provider", idempotency=True)
    first = p.send("req-1", "K1", "result-A")
    try:
        p.send("req-2", "K1", "result-B")
        conflict = False
    except fp.KeyConflict:
        conflict = True
    same = p.send("req-3", "K1", "result-A")
    c = counts(d)
    obs = {"conflict_raised": conflict, "same_payload_dedupes": same == first,
           "requests": c["requests"], "effects": c["effects"]}
    exp = {"conflict_raised": True, "same_payload_dedupes": True, "requests": 3, "effects": 1}
    return exp, obs


CASES = {
    "idempotent_retry_after_effect": case_idempotent_retry_after_effect,
    "reconcile_found": case_reconcile_found,
    "reconcile_absent": case_reconcile_absent,
    "blind_retry_duplicates": case_blind_retry_duplicates,
    "provider_down_stays_uncertain": case_provider_down_stays_uncertain,
    "key_payload_conflict": case_key_payload_conflict,
}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    results = []
    for name, fn in CASES.items():
        d = Path(tempfile.mkdtemp(prefix="qkl1-provider-", dir=args.workdir))
        try:
            exp, obs = fn(d)
            ok = all(obs.get(k) == v for k, v in exp.items())
            results.append({"case": name, "verdict": "as_expected" if ok else "finding",
                            "expected": exp, "observed": obs})
        except Exception as e:
            results.append({"case": name, "verdict": "harness_error", "error": repr(e)})
        finally:
            shutil.rmtree(d, ignore_errors=True)
    report = {"suite": "provider_cases", "schema_version": 1, "results": results}
    text = json.dumps(report, indent=2, sort_keys=True)
    print(text)
    if args.out:
        Path(args.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
