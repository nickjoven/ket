#!/usr/bin/env python3
"""qkl1 RECOVERY_REVIEW: test real Dolt snapshot syntax before relying on it.

The qkl1 receipt binds run_manifest_cid + dolt_commit + verification CID, and
queries must pin the snapshot they read. This probe runs against an isolated
ket store and the installed dolt, and records which of these hold:

  checkpoint      an explicit `dolt add` + `dolt commit` after projection yields
                  a commit hash that differs from the init HEAD
  as_of           `SELECT ... AS OF '<hash>'` returns exactly the rows at the
                  checkpoint, not rows projected afterwards
  diff            `dolt_diff_dag_nodes` between the checkpoint and the working
                  set shows the later rows as added
  history         `dolt_history_dag_nodes` keeps the checkpoint's rows
  tamper_detect   deleting a projected row is caught by `ket verify-projection`
  tamper_heal     `ket rebuild-projection` restores it from CAS
  history_kept    after the heal, AS OF the checkpoint is unchanged (history
                  was not rewritten by the heal)

A second check, `publication_sequence`, runs the frozen d92296f order on a
fresh store: put fixed node bytes, `rebuild-projection`, `verify-projection`
clean, explicit `dolt add -A && dolt commit`. Expected per the contract: the
explicit commit succeeds and is a distinct checkpoint made after
verification. It also records whether `--allow-empty` provides one.

Also recorded, not judged: whether `rebuild-projection` itself advances Dolt
HEAD (the protocol's "incidental checkpoint"), and its commit message, so
the receipt cannot mistake it for the verified publication checkpoint.

Usage: python3 -I scripts/durable_pilot/dolt_snapshot_probe.py --ket PATH [--out FILE]
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


class Store:
    def __init__(self, ket, dolt, parent):
        self.ket, self.dolt_bin = ket, dolt
        self.root = Path(tempfile.mkdtemp(prefix="ket-qkl1-dolt-", dir=parent))
        self.ket_run("init")

    def ket_run(self, *args):
        return subprocess.run([self.ket, *args], cwd=self.root, capture_output=True, text=True, timeout=120)

    def create(self, payload):
        r = self.ket_run("--json", "dag", "create", payload)
        if r.returncode != 0:
            raise RuntimeError(r.stderr)
        return json.loads(r.stdout)["node_cid"]

    def dolt(self, *args, check=True):
        r = subprocess.run(
            [self.dolt_bin, *args],
            cwd=self.root / ".ket" / "ket.db",
            capture_output=True,
            text=True,
            timeout=60,
        )
        if check and r.returncode != 0:
            raise RuntimeError(f"dolt {' '.join(args)}: {r.stderr.strip()}")
        return r

    def sql_cids(self, query):
        out = self.dolt("sql", "-r", "csv", "-q", query).stdout
        return sorted(line.strip() for line in out.splitlines()[1:] if line.strip())

    def head(self):
        return self.dolt("sql", "-r", "csv", "-q", "SELECT HASHOF('HEAD')").stdout.splitlines()[1].strip()

    def verify_clean(self):
        r = self.ket_run("verify-projection")
        return r.returncode == 0 and "clean" in (r.stdout + r.stderr)

    def close(self):
        shutil.rmtree(self.root, ignore_errors=True)


def probe(s):
    obs, notes = {}, {}
    init_head = s.head()
    first = sorted([s.create("evidence-1"), s.create("evidence-2")])

    s.dolt("add", "-A")
    s.dolt("commit", "-m", "qkl1 probe checkpoint")
    ckpt = s.head()
    obs["checkpoint"] = ckpt != init_head and len(ckpt) == 32
    notes["checkpoint"] = ckpt

    later = s.create("evidence-3")

    as_of = s.sql_cids(f"SELECT cid FROM dag_nodes AS OF '{ckpt}' ORDER BY cid")
    obs["as_of"] = as_of == first
    notes["as_of_rows"] = len(as_of)

    added = s.sql_cids(
        "SELECT to_cid FROM dolt_diff_dag_nodes "
        f"WHERE from_commit = '{ckpt}' AND to_commit = 'WORKING' AND diff_type = 'added'"
    )
    obs["diff"] = added == [later]

    hist = s.sql_cids(f"SELECT cid FROM dolt_history_dag_nodes WHERE commit_hash = '{ckpt}' ORDER BY cid")
    obs["history"] = hist == first

    s.dolt("sql", "-q", f"DELETE FROM dag_nodes WHERE cid = '{first[0]}'")
    obs["tamper_detect"] = not s.verify_clean()
    before_heal = s.head()
    heal = s.ket_run("rebuild-projection")
    after_heal = s.head()
    notes["rebuild_advances_head"] = before_heal != after_heal
    notes["rebuild_commit_message"] = (
        re.sub(r"\x1b\[[0-9;]*m", "", s.dolt("log", "-n", "1", "--oneline").stdout).strip().split(" ", 1)[-1]
        if before_heal != after_heal
        else None
    )
    obs["tamper_heal"] = heal.returncode == 0 and s.verify_clean()
    obs["history_kept"] = s.sql_cids(f"SELECT cid FROM dag_nodes AS OF '{ckpt}' ORDER BY cid") == first
    return obs, notes


def publication_sequence(s):
    """The frozen order, with the explicit checkpoint's real exit status."""
    content = subprocess.run(
        [s.ket, "put", "-"], input="fixture-input", cwd=s.root, capture_output=True, text=True
    ).stdout
    content_cid = next(w for w in content.split() if len(w) == 64)
    node = (
        '{"agent":"qkl1","kind":"memory","meta":[],"output_cid":"%s",'
        '"parents":[],"timestamp":"2026-11-04T00:00:00Z"}' % content_cid
    )
    (s.root / "node.json").write_text(node)
    s.ket_run("put", "node.json")
    s.ket_run("rebuild-projection")
    rebuild_head = s.head()
    verified = s.verify_clean()
    s.dolt("add", "-A")
    explicit = s.dolt("commit", "-m", "qkl1 publication checkpoint", check=False)
    after_explicit = s.head()
    empty = s.dolt("commit", "--allow-empty", "-m", "qkl1 publication checkpoint", check=False)
    after_empty = s.head()
    obs = {
        "verified_before_checkpoint": verified,
        "explicit_commit_succeeds": explicit.returncode == 0,
        "explicit_commit_is_new_head": after_explicit != rebuild_head,
    }
    notes = {
        "explicit_commit_output": (explicit.stdout + explicit.stderr).strip()[-200:],
        "allow_empty_exit": empty.returncode,
        "allow_empty_is_new_head": after_empty != rebuild_head,
    }
    return obs, notes


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ket", required=True)
    ap.add_argument("--dolt", default=shutil.which("dolt"))
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    if not args.dolt:
        sys.exit("dolt not found")
    version = subprocess.run([args.dolt, "version"], capture_output=True, text=True).stdout.strip()
    results = []
    for name, fn in (("snapshot", probe), ("publication_sequence", publication_sequence)):
        s = Store(os.path.abspath(args.ket), args.dolt, args.workdir)
        try:
            obs, notes = fn(s)
            verdict = "as_expected" if all(obs.values()) else "finding"
            results.append({"case": name, "verdict": verdict, "observed": obs, "notes": notes})
        except Exception as e:
            results.append({"case": name, "verdict": "harness_error", "error": repr(e)})
        finally:
            s.close()
    version = version.splitlines()[0] if version else ""
    report = {"suite": "dolt_snapshot_probe", "schema_version": 1, "dolt_version": version, "results": results}
    text = json.dumps(report, indent=2, sort_keys=True)
    print(text)
    if args.out:
        Path(args.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
