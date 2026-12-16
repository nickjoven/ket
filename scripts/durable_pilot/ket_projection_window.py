#!/usr/bin/env python3
"""qkl1 RECOVERY_REVIEW: ket's CAS -> SQL projection crash window.

`ket dag create` writes content and node to CAS and then projects the node to
Dolt. This harness puts a real crash (SIGKILL of the ket process group)
exactly between the CAS write and the projection, using a `dolt` shim placed
first on PATH: when ket issues the dag_nodes INSERT, the shim marks a file and
blocks, and the harness kills ket. No ket code is modified. Every case runs in
its own temporary store.

Where the mutation log is written depends on the build. At 6c43923, the build
the committed `evaluation.json` and `evaluation-final.json` record, the log
line came last, after the projection. Since the DAG create recovery change
(`docs/dag-recovery.md`), ket appends `dag:create:intent` before the node
reaches CAS and `dag:create` after it, both before the projection. The harness
counts only the `dag:create` operation, so one create is one logged create on
either build.

Cases:
  baseline             uninterrupted create (the matched comparison)
  crash_in_window      kill after CAS publication, before SQL projection
  projection_fails     dolt fails the projection statement
  no_history_commit    whether create advances Dolt history (HEAD)

Output is JSON: per case, the expectation, what was observed, and a verdict
(`as_expected` or `finding`). CIDs differ between runs (node timestamps), so
only semantic observations are compared.

Expectations encode the qkl1 durability contract (attempt boundaries recorded
durably, uncertain effects reconciled rather than duplicated, failures visible
to the caller), not ket's current documented behaviour. A `finding` is a gap
between the two for the pilot to design around or fix, not necessarily a ket
bug in its own terms.

Usage: python3 -I scripts/durable_pilot/ket_projection_window.py --ket PATH [--out FILE]
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

NODE_INSERT = "INSERT IGNORE INTO dag_nodes"

SHIM = """#!/bin/sh
case "$*" in
  *"$KET_SHIM_MATCH"*)
    [ -n "$KET_SHIM_MARK" ] && : > "$KET_SHIM_MARK"
    case "$KET_SHIM_MODE" in
      block) exec sleep 600 ;;
      fail) echo "dolt shim: injected failure" >&2; exit 1 ;;
    esac ;;
esac
exec "$KET_REAL_DOLT" "$@"
"""


class Store:
    """An isolated ket store with an optional dolt shim on PATH."""

    def __init__(self, ket, real_dolt, parent):
        self.ket = ket
        self.real_dolt = real_dolt
        self.root = Path(tempfile.mkdtemp(prefix="ket-qkl1-", dir=parent))
        self.shim_dir = self.root / "shim"
        self.shim_dir.mkdir()
        shim = self.shim_dir / "dolt"
        shim.write_text(SHIM)
        shim.chmod(0o755)
        self.run("init")

    def env(self, mode=None, mark=None):
        env = dict(os.environ)
        env["KET_REAL_DOLT"] = self.real_dolt
        env["KET_SHIM_MATCH"] = NODE_INSERT
        env["KET_SHIM_MODE"] = mode or ""
        env["KET_SHIM_MARK"] = str(mark) if mark else ""
        env["PATH"] = f"{self.shim_dir}{os.pathsep}{env.get('PATH', '')}"
        return env

    def run(self, *args, mode=None):
        return subprocess.run(
            [self.ket, *args],
            cwd=self.root,
            env=self.env(mode),
            capture_output=True,
            text=True,
            timeout=120,
        )

    def nodes_in_cas(self):
        """CIDs of CAS blobs that parse as DAG nodes."""
        found = []
        for blob in sorted((self.root / ".ket" / "cas").iterdir()):
            try:
                data = json.loads(blob.read_bytes())
            except (ValueError, UnicodeDecodeError):
                continue
            if isinstance(data, dict) and "output_cid" in data and "parents" in data:
                found.append(blob.name)
        return found

    def logged_creates(self):
        """Log lines whose operation is exactly `dag:create`.

        A log line is `timestamp | operation | detail`. The operation is
        compared whole: `dag:create:intent` and `dag:recover` are different
        operations and are not creates.
        """
        log = self.root / ".ket" / "log"
        if not log.exists():
            return []
        found = []
        for line in log.read_text().splitlines():
            fields = [f.strip() for f in line.split("|")]
            if len(fields) >= 2 and fields[1] == "dag:create":
                found.append(line)
        return found

    def verify(self):
        r = self.run("verify-projection")
        text = (r.stdout + r.stderr).strip()
        return {"exit": r.returncode, "clean": "clean" in text and r.returncode == 0, "text": text[-400:]}

    def dolt(self, *args):
        r = subprocess.run(
            [self.real_dolt, *args],
            cwd=self.root / ".ket" / "ket.db",
            capture_output=True,
            text=True,
            timeout=60,
        )
        return r.stdout

    def head(self):
        return self.dolt("log", "-n", "1", "--oneline").split()[0] if self.dolt("log", "-n", "1", "--oneline") else ""

    def close(self):
        shutil.rmtree(self.root, ignore_errors=True)


def kill_group(p):
    """SIGKILL the process group of `p` and reap it; a group already gone is fine."""
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    p.wait()


def verdict(expected, observed):
    return "as_expected" if all(observed.get(k) == v for k, v in expected.items()) else "finding"


def case_baseline(s):
    r = s.run("--json", "dag", "create", "payload")
    observed = {
        "exit": r.returncode,
        "nodes_in_cas": len(s.nodes_in_cas()),
        "projection_clean": s.verify()["clean"],
        "logged_creates": len(s.logged_creates()),
    }
    expected = {"exit": 0, "nodes_in_cas": 1, "projection_clean": True, "logged_creates": 1}
    return expected, observed, {}


def case_crash_in_window(s):
    mark = s.root / "shim-reached"
    p = subprocess.Popen(
        [s.ket, "--json", "dag", "create", "payload"],
        cwd=s.root,
        env=s.env("block", mark),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    deadline = time.monotonic() + 60
    while not mark.exists():
        if p.poll() is not None or time.monotonic() > deadline:
            kill_group(p)
            raise RuntimeError("ket never reached the projection statement")
        time.sleep(0.02)
    kill_group(p)

    orphans = s.nodes_in_cas()
    after_crash = s.verify()
    logged = len(s.logged_creates())
    rebuild = s.run("rebuild-projection")
    healed = s.verify()
    # A caller that retries the create gets a second logical node: the node
    # timestamp is part of its CID, so the retry is not the same identity.
    retry = s.run("--json", "dag", "create", "payload")
    retry_cid = json.loads(retry.stdout)["node_cid"] if retry.returncode == 0 else None
    observed = {
        "killed_with_node_in_cas": len(orphans) == 1,
        "projection_clean_after_crash": after_crash["clean"],
        "logged_creates_after_crash": logged,
        "rebuild_exit": rebuild.returncode,
        "projection_clean_after_rebuild": healed["clean"],
        "retry_reuses_identity": retry_cid in orphans,
        "nodes_in_cas_after_retry": len(s.nodes_in_cas()),
    }
    expected = {
        "killed_with_node_in_cas": True,
        "projection_clean_after_crash": False,
        "logged_creates_after_crash": 1,
        "rebuild_exit": 0,
        "projection_clean_after_rebuild": True,
        "retry_reuses_identity": True,
        "nodes_in_cas_after_retry": 1,
    }
    notes = {"verify_after_crash": after_crash["text"]}
    return expected, observed, notes


def case_projection_fails(s):
    r = s.run("--json", "dag", "create", "payload", mode="fail")
    observed = {
        "exit": r.returncode,
        "stderr_mentions_failure": "fail" in r.stderr.lower() or "warn" in r.stderr.lower(),
        "nodes_in_cas": len(s.nodes_in_cas()),
        "projection_clean": s.verify()["clean"],
        "logged_creates": len(s.logged_creates()),
    }
    expected = {
        "exit": 1,
        "stderr_mentions_failure": True,
        "nodes_in_cas": 1,
        "projection_clean": False,
        "logged_creates": 1,
    }
    return expected, observed, {"stderr": r.stderr.strip()[-300:]}


def case_no_history_commit(s):
    before = s.head()
    s.run("--json", "dag", "create", "payload")
    after = s.head()
    status = s.dolt("status")
    observed = {
        "head_advanced": before != after,
        "working_set_dirty": "modified" in status,
    }
    expected = {"head_advanced": False, "working_set_dirty": True}
    return expected, observed, {"meaning": "create projects to the Dolt working set only; a history checkpoint must be explicit"}


CASES = {
    "baseline": case_baseline,
    "crash_in_window": case_crash_in_window,
    "projection_fails": case_projection_fails,
    "no_history_commit": case_no_history_commit,
}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ket", required=True, help="ket binary under test")
    ap.add_argument("--dolt", default=shutil.which("dolt"), help="real dolt binary")
    ap.add_argument("--workdir", default=None, help="parent for temporary stores")
    ap.add_argument("--out", default=None, help="write JSON here as well as stdout")
    ap.add_argument("--keep", action="store_true", help="keep stores for inspection")
    args = ap.parse_args()
    if not args.dolt:
        sys.exit("dolt not found; these cases need a real Dolt")

    results = []
    for name, fn in CASES.items():
        s = Store(os.path.abspath(args.ket), args.dolt, args.workdir)
        try:
            expected, observed, notes = fn(s)
            results.append(
                {
                    "case": name,
                    "verdict": verdict(expected, observed),
                    "expected": expected,
                    "observed": observed,
                    "notes": notes,
                }
            )
        except Exception as e:  # a harness failure is a result, not a crash
            results.append({"case": name, "verdict": "harness_error", "error": repr(e)})
        finally:
            if args.keep:
                print(f"kept {s.root}", file=sys.stderr)
            else:
                s.close()

    report = {"suite": "ket_projection_window", "schema_version": 1, "results": results}
    text = json.dumps(report, indent=2, sort_keys=True)
    print(text)
    if args.out:
        Path(args.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
