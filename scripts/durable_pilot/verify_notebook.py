#!/usr/bin/env python3
"""Build docs/durable-pilot/verify.ipynb, and optionally execute it in place.

The notebook re-derives, from raw bytes and real processes, the qkl1
recovery-review claims that are hardest to check by reading the report:
input provenance, the lemma policy finding (with a counterfactual fix), a
real SIGKILL restart, ket's CAS-to-SQL crash window, and the C1 Dolt
checkpoint. Jupyter is not required: --execute runs the cells in one
namespace, as a kernel would, and stores their output in the notebook.

Usage: python3 -P scripts/durable_pilot/verify_notebook.py [--execute]
(-P, not -I: the lemma adapter needs blake3 from user site-packages.)
"""

import argparse
import contextlib
import io
import json
import os
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
OUT = REPO / "docs" / "durable-pilot" / "verify.ipynb"

CELLS = [
    ("markdown", r"""# qkl1 recovery review: verify the hard parts

Each section below re-derives one claim from `docs/durable-pilot/report.md`
from raw bytes and real processes, rather than from the harness's summary
verdicts. Every check prints `PASS` or `FAIL`, and the last cell collects
them. For a **finding**, `PASS` means *the defect reproduced*.

| Section | Claim |
|---|---|
| 1 | The adapter code and fixture under test are the bytes that were announced on the bus. |
| 2 | **L1:** in lemma `assess()`, asking about another policy hides a verified gate failure (blocked becomes unknown). The one-line counterfactual fix restores `blocked`. |
| 3 | A real SIGKILL after a stored outcome resumes without recomputing it, and gives the uninterrupted run's outputs. |
| 4 | **ket finding:** a crash between CAS and the SQL projection leaves an unlogged node, and a retry makes a second node. A failed projection exits 0. |
| 5 | **C1:** after `rebuild-projection`, a plain `dolt commit` fails; `--allow-empty` gives a distinct checkpoint whose `AS OF` holds the node. |

**Needs:** a built `ket` (`cargo build -p ket-cli`), `dolt` on `PATH`,
Python with `blake3`, the lemma adapter source (the delivery's `lemma.patch`
applied to any directory), and the QUOD `fixture-transfer.json`. Set
`QKL1_KET`, `QKL1_LEMMA_SRC`, `QKL1_TRANSFER` and optionally `QKL1_BUNDLE`
(the bus bundle) if the defaults below don't exist. Everything runs in a
fresh temporary directory. Nothing touches a live store, service or run.
"""),
    ("code", r"""import hashlib, importlib.util, inspect, io, json, os, re, shutil, signal, sqlite3
import subprocess, sys, tarfile, tempfile, time
from pathlib import Path

def find_repo():
    start = Path(os.environ.get("QKL1_REPO", Path.cwd())).resolve()
    for c in [start, *start.parents]:
        if (c / "scripts/durable_pilot/reference_eligibility.py").exists():
            return c
    raise RuntimeError("run inside the ket worktree, or set QKL1_REPO")

REPO = find_repo()
# Defaults are where the reviewing session unpacked the delivery.
SCRATCH = Path("/tmp/claude-1000/-home-nick/d5878264-e765-451f-874d-14809e4a0d62/scratchpad/lemma-v1")
KET = Path(os.environ.get("QKL1_KET", REPO / "target/debug/ket")).resolve()
LEMMA_SRC = Path(os.environ.get("QKL1_LEMMA_SRC", SCRATCH / "src/lemma/src")).resolve()
TRANSFER = Path(os.environ.get("QKL1_TRANSFER", SCRATCH / "delivery/fixture-transfer.json")).resolve()
BUNDLE = Path(os.environ.get("QKL1_BUNDLE", SCRATCH / "bundle.json")).resolve()
DOLT = shutil.which("dolt")

for name, p in [("ket", KET), ("lemma src", LEMMA_SRC / "lemma/run_manifest.py"),
                ("transfer", TRANSFER), ("bus bundle (optional)", BUNDLE)]:
    print(f"{name:22} {'ok     ' if p.exists() else 'MISSING'} {p}")
print(f"{'dolt':22} {'ok     ' if DOLT else 'MISSING'} {DOLT}")

# The adapter runs `ket` by name, so the build under test goes first on PATH.
os.environ["PATH"] = f"{KET.parent}{os.pathsep}{os.environ['PATH']}"
sys.path[:0] = [str(REPO / "scripts/durable_pilot"), str(LEMMA_SRC)]
WORK = Path(tempfile.mkdtemp(prefix="qkl1-verify-"))
CHECKS = {}

def check(name, ok, detail=""):
    CHECKS[name] = bool(ok)
    print(("PASS  " if ok else "FAIL  ") + name + (f"  ({detail})" if detail else ""))

def sha256(b):
    return hashlib.sha256(b).hexdigest()
"""),
    ("markdown", r"""## 1. Provenance: these are the announced bytes

LEMMA announced its delivery at bus seq 1165: a ket bundle of 115827 bytes
with SHA-256 `25f84a3e…`, whose packet carries `delivery.tar.gz`. The chain
checked here is: bundle hash → import into a fresh ket store → the tar blob's
CID → the tar's `fixture-transfer.json` and `lemma.patch` → the module and
transfer this notebook tests. If the bus bundle isn't available, only the
last link (the hashes recorded in `evaluation.json`) is checked.
"""),
    ("code", r"""ANNOUNCED_BUNDLE = "25f84a3e276caa9204111e737ece1fd6913c83f50c6f525ae746bd59d0147f85"
PACKET = "67dbd05a016f2f732c67e63619927cb95e97d7e8b9f4e7e3a9f0bf7479b0513a"
TAR_CID = "75d396cc749d53be637e33cbb39fd84d703e23f69df0a14c2872681e03ec33a7"

module_bytes = (LEMMA_SRC / "lemma/run_manifest.py").read_bytes()
transfer_bytes = TRANSFER.read_bytes()
recorded = json.loads((REPO / "docs/durable-pilot/evaluation.json").read_text())["adapters_covered"][0]
check("module matches evaluation.json", sha256(module_bytes) == recorded["module_sha256"], recorded["commit"])
check("transfer matches evaluation.json", sha256(transfer_bytes) == recorded["quod_transfer_sha256"],
      recorded["quod_producer_commit"])

if BUNDLE.exists():
    raw = BUNDLE.read_bytes()
    check("bundle matches bus announcement", sha256(raw) == ANNOUNCED_BUNDLE, f"{len(raw)} bytes")
    home = WORK / "provenance"
    subprocess.run([KET, "init", "--home", home], check=True, capture_output=True)
    print(subprocess.run([KET, "--home", home, "import", BUNDLE], capture_output=True, text=True).stdout.strip())
    packet = json.loads(subprocess.run([KET, "--home", home, "get", PACKET], capture_output=True, check=True).stdout)
    print("packet node output:", packet["output_cid"])
    tar_bytes = subprocess.run([KET, "--home", home, "get", TAR_CID], capture_output=True, check=True).stdout
    with tarfile.open(fileobj=io.BytesIO(tar_bytes)) as tar:
        names = tar.getnames()
        inner_transfer = tar.extractfile("fixture-transfer.json").read()
        patch = tar.extractfile("lemma.patch").read()
    print("tar members:", names)
    check("tested transfer is the delivered one", inner_transfer == transfer_bytes)
    # The patch only adds files, so re-applying it to an empty tree must
    # reproduce the tested module byte for byte.
    tree = WORK / "patch-tree"
    tree.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=tree, check=True)
    subprocess.run(["git", "apply", "-"], cwd=tree, input=patch, check=True)
    check("tested module is the delivered patch",
          (tree / "src/lemma/run_manifest.py").read_bytes() == module_bytes)
else:
    print("bus bundle not available: skipped the bus-to-module chain")
"""),
    ("markdown", r"""## 2. Finding L1: a requested policy change hides a verified failure

Build two real manifests from the QUOD transfer: a passing baseline, and a run
whose calibration genuinely fails (checkpoint modulus 1 gives 3 of 6
correct). Assess each under the manifest's own policy and under a different
policy.

The frozen precedence says a verified, applicable failing gate is `blocked`
before any other row, including "context or policy changed".
"""),
    ("code", r"""import lemma_crosscheck as lc
from lemma import run_manifest as rm
lc.rm = rm

fx = lc.Fixture(WORK / "l1", TRANSFER)
base, _ = fx.build("baseline")
failed, failed_outputs = fx.build("failed-calibration", roles=fx.failed_calibration_roles())
OTHER_POLICY = fx.other_policy_cid()
print("calibration metrics of the failed run:", fx.cas.json(failed_outputs["metrics_cid"]))

def show(module, label, manifest_cid, policy=None):
    a = module.assess(manifest_cid, requested_context=fx.context,
                      requested_policy_cid=fx.policy_cid if policy is None else policy,
                      execution="completed", **fx.kw)["assessment"]
    gates = ", ".join(f"{g['gate']}={g['verdict']}" for g in a["gates"])
    print(f"{label:34} -> {a['eligibility']:18} domain={a['domain_gate']:7} [{gates}]")
    for r in a["reasons"]:
        print(f"{'':37}reason: {r}")
    return a["eligibility"]

print()
r = {
    "base": show(rm, "baseline, same policy", base),
    "base_other": show(rm, "baseline, other policy", base, OTHER_POLICY),
    "failed": show(rm, "failed calibration, same policy", failed),
    "failed_other": show(rm, "failed calibration, other policy", failed, OTHER_POLICY),
}
print()
check("control: baseline eligible", r["base"] == "eligible")
check("control: failed run blocked", r["failed"] == "blocked")
check("L1 reproduced: failed + other policy is not blocked", r["failed_other"] != "blocked", r["failed_other"])
check("L1 reproduced: policy change is not needs_revalidation", r["base_other"] != "needs_revalidation", r["base_other"])
"""),
    ("markdown", r"""The cause: the *requested* policy is checked inside the manifest-identity
block. Any failure there sets `identity_ok = False`, and every gate then fails
its applicability check and is recorded as `unknown`.
"""),
    ("code", r"""lines, first = inspect.getsourcelines(rm.assess)
for n, line in enumerate(lines, first):
    if any(k in line for k in ("requested_policy_cid", "identity_ok", "unsupported required-input")):
        print(f"run_manifest.py:{n}: {line.rstrip()}")
"""),
    ("markdown", r"""**Counterfactual.** Load a copy of the module with only the requested-policy
condition removed from the identity block, and re-assess the *same* stored
manifests. If L1's diagnosis is right, the failure is `blocked` again and the
policy change becomes `needs_revalidation` (through the existing `changed`
test). This is a diagnosis aid, not the proposed patch: a real fix should
still validate the requested policy, but only after row 1.
"""),
    ("code", r"""OLD = "            and canonical(cas.json(requested_policy_cid)) == canonical(POLICY),\n"
source = Path(rm.__file__).read_text()
assert source.count(OLD) == 1, "adapter source changed; update OLD"
fixed = importlib.util.module_from_spec(importlib.util.spec_from_loader("run_manifest_counterfactual", loader=None))
exec(compile(source.replace(OLD, "            and True,\n"), "run_manifest_counterfactual", "exec"), fixed.__dict__)

f = {
    "base": show(fixed, "baseline, same policy", base),
    "base_other": show(fixed, "baseline, other policy", base, OTHER_POLICY),
    "failed": show(fixed, "failed calibration, same policy", failed),
    "failed_other": show(fixed, "failed calibration, other policy", failed, OTHER_POLICY),
}
print()
check("counterfactual: failed + other policy blocked", f["failed_other"] == "blocked")
check("counterfactual: policy change needs_revalidation", f["base_other"] == "needs_revalidation")
check("counterfactual: controls unchanged", (f["base"], f["failed"]) == (r["base"], r["failed"]))
"""),
    ("markdown", r"""## 3. A real SIGKILL after a stored outcome

A child process runs `execute_fixture` and kills itself with SIGKILL right
after the `evaluate` step stores its outcome, before acknowledging it. The
journal is read straight from the adapter's SQLite file and CAS. A new
process then resumes. It must not run `evaluate` again, and its outputs must
equal an uninterrupted run's.
"""),
    ("code", r"""key = fx.input_key(dict(fx.roles), fx.context)
clean = rm.execute_fixture(key, journal_dir=WORK / "clean", **fx.kw)
code_cid = fx.cas.json(key)["code_cid"]
STEP = {rm.digest(rm.canonical({"schema_version": 1, "logical_run_key": key, "step": s, "code_cid": code_cid})): s
        for s in ("quod_fixture", "evaluate", "calibrate")}

def journal(d):
    db = sqlite3.connect(d / "attempts.sqlite3")
    try:
        rows = db.execute("SELECT seq, cid FROM events ORDER BY seq").fetchall()
    finally:
        db.close()
    out = []
    for seq, cid in rows:
        e = fx.cas.json(cid)
        out.append((seq, STEP[e["step_key"]], e["event"], e["attempt_id"][:10]))
        print(f"  {seq:>2} {STEP[e['step_key']]:13} {e['event']:15} attempt {e['attempt_id'][:10]}")
    return out

killed = WORK / "killed"
child = subprocess.run([sys.executable, "-P", "-c", lc.CHILD, str(LEMMA_SRC), key, str(killed),
                        str(fx.home), "evaluate", "after_outcome"], capture_output=True, timeout=300)
print("child exit status:", child.returncode, "(-9 is SIGKILL)")
print("journal after the kill:")
before = journal(killed)
calls = []
resumed = rm.execute_fixture(key, journal_dir=killed, hook=lambda s, b: calls.append((s, b)), **fx.kw)
print("hook calls during resume:", calls)
print("journal after resume:")
after = journal(killed)
print()
check("child was SIGKILLed", child.returncode == -signal.SIGKILL)
check("kill left evaluate stored but unacknowledged", before[-1][1:3] == ("evaluate", "outcome_stored"))
check("resume did not recompute evaluate", ("evaluate", "before_outcome") not in calls)
check("resume acknowledged the stored outcome",
      any(e[1:] == ("evaluate", "acknowledged", before[-1][3]) for e in after))
check("resumed outputs equal uninterrupted run",
      all(resumed[k] == clean[k] for k in ("metrics_cid", "calibration_cid")))
"""),
    ("markdown", r"""## 4. ket finding: the CAS-to-SQL crash window

A `dolt` shim, first on `PATH`, blocks the `dag_nodes` INSERT. The harness
SIGKILLs ket's whole process group while it is blocked there: a real crash
after the node reached CAS and before projection. ket is not modified.
"""),
    ("code", r"""import ket_projection_window as kpw

s = kpw.Store(str(KET), DOLT, str(WORK))
mark = s.root / "shim-reached"
p = subprocess.Popen([str(KET), "--json", "dag", "create", "payload"], cwd=s.root, env=s.env("block", mark),
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
deadline = time.monotonic() + 60
while not mark.exists() and p.poll() is None and time.monotonic() < deadline:
    time.sleep(0.02)
os.killpg(p.pid, signal.SIGKILL)
p.wait()
orphans = s.nodes_in_cas()
print("node blobs in CAS:", orphans)
logged_after_crash = s.logged_creates()
print("dag:create lines in the mutation log:", logged_after_crash)
v = s.verify()
print("verify-projection:", v["exit"], v["text"])
retry = json.loads(s.run("--json", "dag", "create", "payload").stdout)["node_cid"]
print("retry created:", retry)
print()
check("shim was reached before the kill", mark.exists())
check("finding: node in CAS with no log line", len(orphans) == 1 and not logged_after_crash)
check("verify-projection detects the gap", not v["clean"])
check("finding: retry makes a second node", retry not in orphans and len(s.nodes_in_cas()) == 2)
rebuild = s.run("rebuild-projection")
check("rebuild-projection heals the projection", rebuild.returncode == 0 and s.verify()["clean"])
s.close()

s = kpw.Store(str(KET), DOLT, str(WORK))
failing = s.run("--json", "dag", "create", "payload", mode="fail")
print("\nwith the INSERT failing: exit", failing.returncode, "| stderr:", failing.stderr.strip()[-200:])
check("finding: a failed projection exits 0", failing.returncode == 0)
check("verify-projection catches it", not s.verify()["clean"])
s.close()
"""),
    ("markdown", r"""## 5. C1: the publication checkpoint

`rebuild-projection` makes its own Dolt commit. In the frozen d92296f
order, the plain `dolt commit` after it has nothing to commit and fails,
leaving HEAD on the rebuild's commit, which was made before verification.
C1 uses `--allow-empty`.
"""),
    ("code", r"""import dolt_snapshot_probe as dsp

d = dsp.Store(str(KET), DOLT, str(WORK))
node_cid, rebuild_head, verified = dsp._publish_fixed_node(d)
print("fixed node:", node_cid, "| verified clean:", verified)
last = re.sub(r"\x1b\[[0-9;]*m", "", d.dolt("log", "-n", "1", "--oneline").stdout).strip()
print("HEAD after rebuild-projection:", rebuild_head, "| last commit:", last)
d.dolt("add", "-A")
plain = d.dolt("commit", "-m", "qkl1 publication checkpoint", check=False)
print("plain commit: exit", plain.returncode, "|", (plain.stdout + plain.stderr).strip())
empty = d.dolt("commit", "--allow-empty", "-m", "qkl1-publication", check=False)
ckpt = d.head()
as_of = d.sql_cids(f"SELECT cid FROM dag_nodes AS OF '{ckpt}' ORDER BY cid")
print("allow-empty commit: exit", empty.returncode, "| HEAD", ckpt)
print("AS OF checkpoint:", as_of)
print()
check("d92296f: plain commit fails after rebuild", plain.returncode != 0)
check("C1: allow-empty commit succeeds", empty.returncode == 0)
check("C1: checkpoint differs from rebuild commit", ckpt != rebuild_head)
check("C1: AS OF checkpoint holds the node", node_cid in as_of)
d.close()
"""),
    ("markdown", "## Summary"),
    ("code", r"""for name, ok in CHECKS.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")
print(f"\n{sum(CHECKS.values())}/{len(CHECKS)} checks pass")
if os.environ.get("QKL1_KEEP"):
    print("kept", WORK)
else:
    shutil.rmtree(WORK, ignore_errors=True)
"""),
]


def build():
    cells = []
    for kind, text in CELLS:
        cell = {"cell_type": kind, "metadata": {}, "source": text.strip("\n").splitlines(True)}
        if kind == "code":
            cell.update(execution_count=None, outputs=[])
        cells.append(cell)
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def execute(nb):
    """Run code cells in one namespace, like a kernel; stop at the first error."""
    ns = {"__name__": "__main__"}
    count = 0
    for cell in nb["cells"]:
        if cell["cell_type"] != "code":
            continue
        count += 1
        out, err = io.StringIO(), io.StringIO()
        error = None
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                exec(compile("".join(cell["source"]), f"<cell {count}>", "exec"), ns)
            except Exception as exc:
                error = exc
        cell["execution_count"] = count
        for name, buf in (("stdout", out), ("stderr", err)):
            if buf.getvalue():
                cell["outputs"].append(
                    {"output_type": "stream", "name": name, "text": buf.getvalue().splitlines(True)}
                )
        if error is not None:
            cell["outputs"].append(
                {
                    "output_type": "error",
                    "ename": type(error).__name__,
                    "evalue": str(error),
                    "traceback": traceback.format_exception(error),
                }
            )
            return False, ns
    return True, ns


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--execute", action="store_true", help="run the cells and store their output")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    nb = build()
    ok, ns = True, {}
    if a.execute:
        os.chdir(REPO)
        ok, ns = execute(nb)
    Path(a.out).write_text(json.dumps(nb, indent=1, ensure_ascii=False) + "\n")
    checks = ns.get("CHECKS", {})
    print(json.dumps({"out": a.out, "completed": ok, "checks": len(checks),
                      "passing": sum(checks.values())}))
    return 0 if ok and all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
