#!/usr/bin/env python3
"""qkl1 RECOVERY_REVIEW: drive the LEMMA adapter's assess() and compare it
with reference_eligibility.evaluate().

Each case applies one known mutation to a real manifest (built from the
actual QUOD fixture transfer) and states, in reference_eligibility's terms,
the abstract situation that mutation creates. The case's expectation is
reference_eligibility's answer for that situation, not the adapter's, so
a disagreement is a finding about one of the two readings.

Restart cases run execute_fixture in a child process and SIGKILL it at a
hook boundary, then resume in a new process. They check that the resumed
outputs equal an uninterrupted run's, and that a failed gate stays failed.

The adapter is imported from --lemma-src (the directory holding the
`lemma` package). Everything runs in a temporary ket store. ket must be on
PATH; the adapter calls it by name.

Usage: python3 -P scripts/durable_pilot/lemma_crosscheck.py --lemma-src DIR --transfer FILE
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import reference_eligibility as ref  # noqa: E402

rm = None  # the lemma.run_manifest module, imported in main()


def gate(verdict="pass", context="c1", role=None):
    return ref._gate(verdict, context=context, role=role)


def situation(*, quod="pass", calibration="pass", quod_context="c1", inputs="verified",
              execution="completed", requested_context="c1", policy_matches=True):
    """An abstract reference case: two role-tagged gates and one input set."""
    return ref._case(
        gates=[gate(quod, quod_context, "quod_evidence"), gate(calibration, role="calibration")],
        inputs=[{"required": True, "integrity": inputs}],
        execution=execution,
        requested_context=requested_context,
        policy_matches=policy_matches,
    )


class Fixture:
    """A real baseline manifest plus helpers to build mutated ones."""

    def __init__(self, root, transfer):
        self.root = Path(root)
        self.home = self.root / ".ket"
        subprocess.run(["ket", "init", "--home", str(self.home)], check=True, capture_output=True)
        self.kw = {"ket_executable": "ket", "ket_home": self.home}
        self.cas = rm.Cas(**self.kw)
        self.receipt = rm.import_fixture(json.loads(Path(transfer).read_text()), **self.kw)
        self.context = self.receipt["context"]
        self.policy_cid = self.cas.put(rm.POLICY)
        self.roles = {
            "quod_evidence": self.receipt["quod_evidence_cid"],
            "corpus_manifest": self.receipt["corpus_manifest_cid"],
            "corpus_shards": self.receipt["shard_cids"][0],
            "split_manifest": self.context["split_manifest_cid"],
            "tokenizer": self.context["tokenizer_cid"],
            "config": self.cas.put(rm.fixture("config", rule="integer-modulus")),
            "checkpoint": self.cas.put(rm.fixture("checkpoint", modulus=2)),
            "code": self.cas.put(
                rm.fixture("code", source_cid=self.cas.put_bytes(Path(rm.__file__).read_bytes()))
            ),
            "env_lock": self.cas.put(
                rm.fixture(
                    "environment",
                    implementation=platform.python_implementation(),
                    python=platform.python_version(),
                    scope="CPU-only",
                )
            ),
        }

    def input_key(self, roles, context):
        bindings = {r: [{"cid": v, "kind": "blob", "required": True}] for r, v in roles.items()}
        inputs = rm.document(
            "input-manifest",
            operation="lemma.fixture_eval/v1",
            code_cid=roles["code"],
            env_lock_cid=roles["env_lock"],
            policy_cid=self.policy_cid,
            context_cid=self.cas.put(context),
            roles=bindings,
        )
        return self.cas.put(inputs)

    def seal(self, name, roles, context, outputs, key):
        bindings = {r: [{"cid": v, "kind": "blob", "required": True}] for r, v in roles.items()}
        for role in ("metrics", "calibration"):
            bindings[role] = [{"cid": outputs[role + "_cid"], "kind": "blob", "required": True}]
        for entries in bindings.values():
            for b in entries:
                b.update(node_cid=None, unavailable_reason=None)
        manifest = rm.document(
            "run-manifest",
            run_id=name,
            logical_run_key=key,
            policy_cid=self.policy_cid,
            context_cid=self.cas.put(context),
            context=context,
            execution="completed",
            attempt_journal_head_cid=outputs["attempt_journal_head_cid"],
            roles=bindings,
            sealed_timestamp=rm.STAMP,
        )
        return rm.seal_manifest(manifest, **self.kw)["manifest_cid"]

    def build(self, name, roles=None, context=None):
        roles = dict(self.roles if roles is None else roles)
        context = dict(self.context if context is None else context)
        key = self.input_key(roles, context)
        outputs = rm.execute_fixture(key, journal_dir=self.root / name, **self.kw)
        return self.seal(name, roles, context, outputs, key), outputs

    def failed_calibration_roles(self):
        return dict(self.roles, checkpoint=self.cas.put(rm.fixture("checkpoint", modulus=1)))

    def failed_quod(self):
        """A verified quod gate that fails: one shard row is wrong, the check says so."""
        shard = self.cas.json(self.receipt["shard_cids"][0])
        shard["rows"][1]["y"] = 0
        shard_cid = self.cas.put(shard)
        corpus = self.cas.put(rm.fixture("corpus", row_count=6, shard_cids=[shard_cid]))
        context = dict(self.context, corpus_manifest_cid=corpus)
        context_cid = self.cas.put(context)
        proof = self.cas.put(
            rm.fixture(
                "check",
                gate_id="fixture-known-answer",
                corpus_manifest_cid=corpus,
                shard_cids=[shard_cid],
                passed=False,
            )
        )
        evidence = self.cas.json(self.receipt["quod_evidence_cid"])
        evidence.update(
            context_cid=context_cid,
            corpus={"manifest_cid": corpus, "shard_cids": [shard_cid]},
            gate_verdict="fail",
        )
        evidence["checks"][0].update(context_cid=context_cid, verdict="fail", evidence_cid=proof)
        roles = dict(
            self.roles,
            quod_evidence=self.cas.put(evidence),
            corpus_manifest=corpus,
            corpus_shards=shard_cid,
        )
        return roles, context

    def other_policy_cid(self):
        return self.cas.put(dict(rm.POLICY, semantics="all_required_v2"))

    def assess(self, manifest_cid, context, *, policy_cid=None, execution="completed"):
        return rm.assess(
            manifest_cid,
            requested_context=context,
            requested_policy_cid=self.policy_cid if policy_cid is None else policy_cid,
            execution=execution,
            **self.kw,
        )["assessment"]

    def blob_path(self, value):
        return self.home / "cas" / value


def judge(name, assessment, want_case, note=None):
    want = ref.evaluate(want_case)
    got = {"domain": assessment["domain_gate"], "eligibility": assessment["eligibility"]}
    result = {
        "case": name,
        "verdict": "as_expected" if got == want else "finding",
        "expected": want,
        "observed": got,
    }
    if got != want:
        result["adapter_reasons"] = assessment["reasons"]
    if note:
        result["note"] = note
    return result


def eligibility_cases(fx):
    out = []
    ctx = fx.context
    new_pin = dict(ctx, mathlib_pin="changed-pin")
    base, _ = fx.build("baseline")
    out.append(judge("baseline", fx.assess(base, ctx), situation()))
    out.append(judge("changed_pin", fx.assess(base, new_pin), situation(requested_context="c2")))
    out.append(
        judge(
            "interrupted_changed_pin",
            fx.assess(base, new_pin, execution="interrupted"),
            situation(execution="interrupted", requested_context="c2"),
        )
    )
    out.append(
        judge(
            "changed_policy",
            fx.assess(base, ctx, policy_cid=fx.other_policy_cid()),
            situation(policy_matches=False),
            note="the adapter supports exactly one policy",
        )
    )

    failed_cal, _ = fx.build("failed-calibration", roles=fx.failed_calibration_roles())
    out.append(
        judge("failed_calibration", fx.assess(failed_cal, ctx), situation(calibration="fail"))
    )
    out.append(
        judge(
            "failed_calibration_changed_pin",
            fx.assess(failed_cal, new_pin),
            situation(calibration="fail", requested_context="c2"),
        )
    )
    out.append(
        judge(
            "failed_calibration_changed_policy",
            fx.assess(failed_cal, ctx, policy_cid=fx.other_policy_cid()),
            situation(calibration="fail", policy_matches=False),
            note="protocol row 1: a verified failing gate blocks before any policy row",
        )
    )

    roles, qctx = fx.failed_quod()
    failed_quod, outputs = fx.build("failed-quod", roles=roles, context=qctx)
    out.append(judge("failed_quod", fx.assess(failed_quod, qctx), situation(quod="fail")))
    # A required input the quod gate does not read goes missing: the
    # verified failure must still block.
    metrics = fx.blob_path(outputs["metrics_cid"])
    saved = metrics.read_bytes()
    metrics.unlink()
    try:
        out.append(
            judge(
                "failed_quod_missing_metrics",
                fx.assess(failed_quod, qctx),
                situation(quod="fail", calibration="unknown", inputs="missing"),
            )
        )
    finally:
        metrics.write_bytes(saved)
    tok = fx.blob_path(roles["tokenizer"])
    saved = tok.read_bytes()
    tok.write_bytes(b"corrupt")
    try:
        out.append(
            judge(
                "failed_quod_corrupt_tokenizer",
                fx.assess(failed_quod, qctx),
                situation(quod="fail", inputs="corrupt"),
            )
        )
    finally:
        tok.write_bytes(saved)
    out.append(
        judge(
            "failed_quod_interrupted_changed_policy",
            fx.assess(failed_quod, qctx, policy_cid=fx.other_policy_cid(), execution="interrupted"),
            situation(quod="fail", execution="interrupted", policy_matches=False),
        )
    )

    # A failing quod assertion bound to another context is not evidence.
    evidence = fx.cas.json(fx.receipt["quod_evidence_cid"])
    evidence["context_cid"] = fx.cas.put(dict(ctx, mathlib_pin="other"))
    evidence["gate_verdict"] = "fail"
    wrong = fx.cas.put(evidence)
    manifest = fx.cas.json(base)
    manifest["roles"]["quod_evidence"][0].update(cid=wrong, node_cid=None)
    wrong_ctx = rm.seal_manifest(manifest, **fx.kw)["manifest_cid"]
    out.append(
        judge(
            "wrong_context_quod_fail",
            fx.assess(wrong_ctx, ctx),
            situation(quod="fail", quod_context="c0"),
        )
    )
    return out


CHILD = """
import os, signal, sys
sys.path.insert(0, sys.argv[1])
from lemma import run_manifest as rm
step, boundary = sys.argv[5], sys.argv[6]
def hook(s, b):
    if s == step and b == boundary:
        os.kill(os.getpid(), signal.SIGKILL)
rm.execute_fixture(sys.argv[2], journal_dir=sys.argv[3], ket_executable="ket",
                   ket_home=sys.argv[4], hook=hook)
"""


def restart_cases(fx, lemma_src):
    """SIGKILL at every step/boundary, resume in a new process, compare."""
    out = []
    for label, roles, want in (
        ("pass", dict(fx.roles), situation()),
        ("failed_calibration", fx.failed_calibration_roles(), situation(calibration="fail")),
    ):
        key = fx.input_key(roles, fx.context)
        clean = rm.execute_fixture(key, journal_dir=fx.root / f"clean-{label}", **fx.kw)
        for step in ("quod_fixture", "evaluate", "calibrate"):
            for boundary in ("before_outcome", "after_outcome"):
                name = f"restart_{label}_{step}_{boundary}"
                journal = fx.root / name
                child = subprocess.run(
                    [sys.executable, "-P", "-c", CHILD, lemma_src, key, str(journal),
                     str(fx.home), step, boundary],
                    capture_output=True,
                    timeout=300,
                )
                calls = []
                resumed = rm.execute_fixture(
                    key, journal_dir=journal, hook=lambda s, b: calls.append((s, b)), **fx.kw
                )
                same = all(
                    resumed[k] == clean[k] for k in ("metrics_cid", "calibration_cid",
                                                     "quod_evidence_cid")
                    if k in clean
                )
                rerun_after_outcome = boundary == "after_outcome" and (step, "before_outcome") in calls
                manifest = fx.seal(name, roles, fx.context, resumed, key)
                result = judge(name, fx.assess(manifest, fx.context), want)
                result["observed"].update(
                    killed=child.returncode == -9,
                    outputs_match_uninterrupted=same,
                    stored_outcome_recomputed=rerun_after_outcome,
                )
                result["expected"].update(
                    killed=True, outputs_match_uninterrupted=True, stored_outcome_recomputed=False
                )
                if result["observed"] != result["expected"]:
                    result["verdict"] = "finding"
                out.append(result)
    # A second, separate process re-assesses the failed run: the failure is
    # read from stored evidence, not remembered by the first process.
    roles = fx.failed_calibration_roles()
    key = fx.input_key(roles, fx.context)
    first = fx.seal("restart_reassess", roles, fx.context,
                    rm.execute_fixture(key, journal_dir=fx.root / "clean-failed_calibration",
                                       **fx.kw), key)
    script = (
        "import json,sys\nsys.path.insert(0,sys.argv[1])\nfrom lemma import run_manifest as rm\n"
        "a=rm.assess(sys.argv[2],requested_context=json.loads(sys.argv[3]),"
        "requested_policy_cid=sys.argv[4],execution='completed',ket_executable='ket',"
        "ket_home=sys.argv[5])\nprint(json.dumps([a['assessment_cid'],a['assessment']['eligibility']]))"
    )
    runs = [
        json.loads(
            subprocess.run(
                [sys.executable, "-P", "-c", script, lemma_src, first,
                 json.dumps(fx.context), fx.policy_cid, str(fx.home)],
                capture_output=True, text=True, check=True, timeout=300,
            ).stdout
        )
        for _ in range(2)
    ]
    out.append(
        {
            "case": "failed_gate_reassessed_in_new_processes",
            "verdict": "as_expected" if runs[0] == runs[1] and runs[0][1] == "blocked" else "finding",
            "expected": {"eligibility": "blocked", "same_assessment_cid": True},
            "observed": {"eligibility": runs[0][1], "same_assessment_cid": runs[0][0] == runs[1][0]},
        }
    )
    return out


def main():
    global rm
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lemma-src", required=True, help="directory containing the lemma package")
    ap.add_argument("--transfer", required=True, help="QUOD fixture-transfer.json")
    ap.add_argument("--workdir", default=None)
    a = ap.parse_args()
    lemma_src = os.path.abspath(a.lemma_src)
    sys.path.insert(0, lemma_src)
    from lemma import run_manifest

    rm = run_manifest
    if not shutil.which("ket"):
        sys.exit("ket not on PATH")
    root = tempfile.mkdtemp(prefix="ket-qkl1-lemma-", dir=a.workdir)
    try:
        fx = Fixture(root, a.transfer)
        results = eligibility_cases(fx) + restart_cases(fx, lemma_src)
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print(json.dumps({"suite": "lemma_crosscheck", "schema_version": 1, "results": results},
                     indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
