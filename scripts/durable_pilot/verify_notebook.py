#!/usr/bin/env python3
"""Build docs/durable-pilot/verify.ipynb, and optionally execute it in place.

The notebook re-derives, from raw bytes and real processes, the qkl1
recovery-review claims that are hardest to check by reading the report:
input provenance, the lemma policy finding (with a counterfactual fix), a
real SIGKILL restart, ket's CAS-to-SQL crash window, and the C1 Dolt
checkpoint. Jupyter is not required: --execute runs the cells in one
namespace, as a kernel would, and stores their output in the notebook.

Section 4 asserts ket's behaviour since the DAG create recovery change
(docs/dag-recovery.md). On a build from before it, such as 6c43923, the two
"closed" checks fail, because that build still has the defects.

Sections 1 to 3 need the imported final closeout (lemma adapter source, QUOD
fixture transfer, bus bundle), which is not in this repository: set
QKL1_CLOSEOUT to its directory. The setup cell prints placeholders, not
paths. A run that stops on an error stores a traceback, which does contain
local paths: do not commit such a notebook.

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
them. L1 checks the fix and retains the old source as a negative control.
Section 4 checks ket as it is since the DAG create recovery change
(`docs/dag-recovery.md`): for a check marked **closed**, `PASS` means the
defect recorded at `6c43923` no longer reproduces; for the check marked
**open**, `PASS` means the behaviour still reproduces.

| Section | Claim |
|---|---|
| 1 | The adapter code and fixture under test are the bytes that were announced on the bus. |
| 2 | **L1 regression:** final adapter preserves `blocked` across requested-policy changes; the delivered baseline reproduces the old defect. |
| 3 | A real SIGKILL after a stored outcome resumes without recomputing it, and gives the uninterrupted run's outputs. |
| 4 | **ket crash window:** a crash between CAS and the SQL projection now leaves a logged node, and a failed projection now exits nonzero (both were findings at `6c43923`, closed since). A blind `dag create` retry still makes a second node. |
| 5 | **C1:** after `rebuild-projection`, a plain `dolt commit` fails; `--allow-empty` gives a distinct checkpoint whose `AS OF` holds the node. |

**Needs:** a built `ket` (`cargo build -p ket-cli`), `dolt` on `PATH`,
Python with `blake3`, the lemma adapter source (the delivery's `lemma.patch`
applied to any directory), and the QUOD `fixture-transfer.json`. The last
two are not in this repository: set `QKL1_CLOSEOUT` to the directory holding
the imported final closeout, or set `QKL1_LEMMA_SRC`, `QKL1_TRANSFER` and
`QKL1_BUNDLE` (the bus bundle) one by one. `QKL1_KET` overrides the ket
binary. Everything runs in a fresh temporary directory. Nothing touches a
live store, service or run. The setup cell prints placeholders, not paths.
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
# The imported final closeout is not in this repository and has no default
# location: QKL1_CLOSEOUT names its directory. Unset, the inputs show MISSING.
SCRATCH = Path(os.environ.get("QKL1_CLOSEOUT") or REPO / "QKL1_CLOSEOUT-is-not-set").resolve()
KET = Path(os.environ.get("QKL1_KET", REPO / "target/debug/ket")).resolve()
LEMMA_SRC = Path(os.environ.get("QKL1_LEMMA_SRC", SCRATCH / "lemma/src")).resolve()
TRANSFER = Path(os.environ.get("QKL1_TRANSFER", SCRATCH / "archive/fixture-transfer.json")).resolve()
BUNDLE = Path(os.environ.get("QKL1_BUNDLE", SCRATCH / "closeout.bundle.json")).resolve()
DOLT = shutil.which("dolt")

def shown(p):
    # Placeholders, not machine paths: this output is stored in the notebook.
    for root, label in ((SCRATCH, "$QKL1_CLOSEOUT"), (REPO, "<repo>")):
        if p.is_relative_to(root):
            return f"{label}/{p.relative_to(root).as_posix()}"
    return f"<elsewhere>/{p.name}"

for name, p in [("ket", KET), ("lemma src", LEMMA_SRC / "lemma/run_manifest.py"),
                ("transfer", TRANSFER), ("bus bundle", BUNDLE)]:
    print(f"{name:22} {'ok     ' if p.exists() else 'MISSING'} {shown(p)}")
print(f"{'dolt':22} {'ok     ' if DOLT else 'MISSING'} {'dolt on PATH' if DOLT else ''}")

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

The complete closeout transfer announced at seq 1306/1309 is verified by its
SHA-256, imported into a fresh store, and unpacked by CID. Its full patch must
match the tested module and tests. Reversing its delta must recover the recorded
164567b module hash; reapplying it must recover the tested final module.
"""),
    ("code", r"""ANNOUNCED_BUNDLE = "30940334b1c1d17af5fba90b020b47d6202886691ec8f958ed46c106e42409e2"
PACKET = "225e1c3729edf5d6f81307eec3fb157d084505ad7e0f7b68f5fa29b4487f9b4b"
TAR_CID = "a9ffb5a7cbdb19d9433a155673d5edaf15135559fde32b4bd5e8af00be1c112f"
module_bytes = (LEMMA_SRC / "lemma/run_manifest.py").read_bytes()
transfer_bytes = TRANSFER.read_bytes()
raw = BUNDLE.read_bytes()
check("closeout bundle matches bus announcement", sha256(raw) == ANNOUNCED_BUNDLE and len(raw) == 245959)
home = WORK / "provenance"
subprocess.run([KET, "init", "--home", home], check=True, capture_output=True)
subprocess.run([KET, "--home", home, "import", BUNDLE], check=True, capture_output=True)
packet = json.loads(subprocess.run([KET, "--home", home, "get", PACKET], capture_output=True, check=True).stdout)
print("packet node output:", packet["output_cid"])
tar_bytes = subprocess.run([KET, "--home", home, "get", TAR_CID], capture_output=True, check=True).stdout
with tarfile.open(fileobj=io.BytesIO(tar_bytes)) as tar:
    inner_transfer = tar.extractfile("fixture-transfer.json").read()
    patch = tar.extractfile("lemma-full.patch").read()
    delta = tar.extractfile("lemma-closeout.patch").read()
check("tested transfer is the delivered one", inner_transfer == transfer_bytes)
tree = WORK / "patch-tree"
tree.mkdir()
subprocess.run(["git", "init", "-q"], cwd=tree, check=True)
subprocess.run(["git", "apply", "-"], cwd=tree, input=patch, check=True)
check("tested module is the delivered final patch", (tree / "src/lemma/run_manifest.py").read_bytes() == module_bytes)
check("tested tests are the delivered final patch", (tree / "tests/test_run_manifest.py").read_bytes() == (LEMMA_SRC.parent / "tests/test_run_manifest.py").read_bytes())
subprocess.run(["git", "apply", "--reverse", "-"], cwd=tree, input=delta, check=True)
BASELINE_SOURCE = (tree / "src/lemma/run_manifest.py").read_text()
check("delta starts at recorded 164567b module", sha256(BASELINE_SOURCE.encode()) == "8eaf8f29b2e64eac73d24d57c301434e1a4fc23e6c08e33ff306933c9e3673f2")
subprocess.run(["git", "apply", "-"], cwd=tree, input=delta, check=True)
check("delta reproduces final module", (tree / "src/lemma/run_manifest.py").read_bytes() == module_bytes)
"""),
    ("markdown", r"""## 2. L1 regression: a requested policy change preserves a verified failure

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
check("L1 fixed: failed + other policy blocked", r["failed_other"] == "blocked", r["failed_other"])
check("L1 fixed: policy change needs_revalidation", r["base_other"] == "needs_revalidation", r["base_other"])
"""),
    ("markdown", r"""The old cause was a *requested* policy check inside the manifest-identity
block. The final adapter validates requested policy after applicable failure
precedence. The source below shows the current checks.
"""),
    ("code", r"""lines, first = inspect.getsourcelines(rm.assess)
for n, line in enumerate(lines, first):
    if any(k in line for k in ("requested_policy_cid", "identity_ok", "unsupported required-input")):
        print(f"run_manifest.py:{n}: {line.rstrip()}")
"""),
    ("markdown", r"""**Baseline control.** Execute the exact old module reconstructed by reversing
the delivered delta. It must reproduce both old L1 outcomes on these same
stored manifests, while the final adapter must satisfy the corrected precedence.
"""),
    ("code", r"""old = importlib.util.module_from_spec(importlib.util.spec_from_loader("run_manifest_baseline", loader=None))
exec(compile(BASELINE_SOURCE, "run_manifest_baseline", "exec"), old.__dict__)
f = {
    "base": show(old, "164567b baseline, same policy", base),
    "base_other": show(old, "164567b baseline, other policy", base, OTHER_POLICY),
    "failed": show(old, "164567b failed, same policy", failed),
    "failed_other": show(old, "164567b failed, other policy", failed, OTHER_POLICY),
}
check("old source reproduces L1 failure masking", f["failed_other"] == "unknown")
check("old source reproduces L1 policy masking", f["base_other"] == "unknown")
check("fix preserves controls", (f["base"], f["failed"]) == (r["base"], r["failed"]))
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
    ("markdown", r"""## 4. ket: the CAS-to-SQL crash window

A `dolt` shim, first on `PATH`, blocks the `dag_nodes` INSERT. The harness
SIGKILLs ket's whole process group while it is blocked there: a real crash
after the node reached CAS and before projection. ket is not modified.

At `6c43923` this section recorded two findings: the crash left a node in CAS
with no `dag:create` log line, and a failed projection exited 0. Both are
closed since the DAG create recovery change (`docs/dag-recovery.md`): the log
line is written before the projection, and a failed projection exits nonzero
and names the node to recover. One behaviour is unchanged by design: `dag
create` is a new timestamped event each time, so a blind retry makes a second
node. The supported path is `dag recover <recorded-node-cid>`, which
`scripts/test_dag_recovery.py` tests; this notebook does not.
"""),
    ("code", r"""import ket_projection_window as kpw

s = kpw.Store(str(KET), DOLT, str(WORK))
mark = s.root / "shim-reached"
p = subprocess.Popen([str(KET), "--json", "dag", "create", "payload"], cwd=s.root, env=s.env("block", mark),
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
deadline = time.monotonic() + 60
while not mark.exists() and p.poll() is None and time.monotonic() < deadline:
    time.sleep(0.02)
kpw.kill_group(p)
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
check("closed: the interrupted create is logged with its node CID",
      len(orphans) == 1 and len(logged_after_crash) == 1
      and logged_after_crash[0].split("|")[-1].strip() == orphans[0])
check("verify-projection detects the gap", not v["clean"])
check("open: a blind retry makes a second node", retry not in orphans and len(s.nodes_in_cas()) == 2)
rebuild = s.run("rebuild-projection")
check("rebuild-projection heals the projection", rebuild.returncode == 0 and s.verify()["clean"])
s.close()

s = kpw.Store(str(KET), DOLT, str(WORK))
failing = s.run("--json", "dag", "create", "payload", mode="fail")
print("\nwith the INSERT failing: exit", failing.returncode, "| stderr:", failing.stderr.strip()[-200:])
check("closed: a failed projection exits nonzero", failing.returncode != 0)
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
