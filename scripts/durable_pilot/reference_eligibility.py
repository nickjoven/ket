#!/usr/bin/env python3
"""qkl1 RECOVERY_REVIEW: an independent reading of the v1 eligibility rules.

Written from the frozen protocol text (d92296f, "Required-input and context
truth table"), deliberately without reading the contract's own checker, so
that comparing the two exposes ambiguity in the prose rather than repeating
one implementation's choices.

Rules as read:
  A gate assertion counts only if its evidence is verified and its context is
  the manifest's original context; otherwise it is `unknown`, even when the
  unverifiable or wrong-context assertion says `fail`.
  Domain aggregate over applicable required gates: any fail -> fail; else
  any unknown -> unknown; else pass.
  Eligibility, first applicable row wins:
    1. a verified, applicable required gate fails        -> blocked
    2. a required input is missing/corrupt/unverified,
       or an applicable required gate is unknown          -> unknown
    3. execution is not completed                         -> unknown
    4. requested context or policy differs                -> needs_revalidation
    5. otherwise                                          -> eligible

A case is a small dict; see `evaluate`.
"""


def gate_status(gate, original_context):
    """`gate` = {"verified": bool, "context": str, "verdict": pass|fail|unknown}."""
    if not gate["verified"] or gate["context"] != original_context:
        return "unknown"
    return gate["verdict"]


REQUIRED_GATE_ROLES = ("quod_evidence", "calibration")


def cardinality_ok(gates):
    """C1 (7724c54): exactly one required gate per required role, no extras."""
    roles = sorted(g.get("role") for g in gates if g.get("required", True))
    return roles == sorted(REQUIRED_GATE_ROLES)


def domain(gates, original_context):
    statuses = [gate_status(g, original_context) for g in gates if g.get("required", True)]
    if "fail" in statuses:
        return "fail"
    if "unknown" in statuses or not cardinality_ok(gates):
        return "unknown"
    return "pass"


def evaluate(case):
    """
    case = {
      "original_context": str,
      "requested_context": str,
      "policy_matches": bool,
      "execution": "completed" | "interrupted" | "running" | "pending" | "failed",
      "inputs": [{"required": bool, "integrity": "verified"|"missing"|"corrupt"}],
      "gates":  [{"required": bool, "verified": bool, "context": str, "verdict": ...}],
    }
    Returns {"domain": ..., "eligibility": ...}.
    """
    ctx = case["original_context"]
    d = domain(case["gates"], ctx)
    required_gates = [g for g in case["gates"] if g.get("required", True)]
    if any(gate_status(g, ctx) == "fail" for g in required_gates):
        e = "blocked"
    elif (
        any(i["required"] and i["integrity"] != "verified" for i in case["inputs"])
        or any(gate_status(g, ctx) == "unknown" for g in required_gates)
        or not cardinality_ok(case["gates"])
    ):
        e = "unknown"
    elif case["execution"] != "completed":
        e = "unknown"
    elif case["requested_context"] != ctx or not case["policy_matches"]:
        e = "needs_revalidation"
    else:
        e = "eligible"
    return {"domain": d, "eligibility": e}


def _gate(verdict="pass", verified=True, context="c1", role=None):
    return {"required": True, "verified": verified, "context": context, "verdict": verdict, "role": role}


def _case(**kw):
    base = {
        "original_context": "c1",
        "requested_context": "c1",
        "policy_matches": True,
        "execution": "completed",
        "inputs": [{"required": True, "integrity": "verified"}],
        "gates": [_gate(), _gate()],
    }
    base.update(kw)
    # Gates given without a role take the required roles in order, so most
    # cases read as "quod gate, calibration gate".
    for g, role in zip(base["gates"], REQUIRED_GATE_ROLES):
        if g["role"] is None:
            g["role"] = role
    return base


# The protocol's own named situations, as this reading resolves them.
CASES = {
    "all_clear": (_case(), "pass", "eligible"),
    "gate_fail_blocks": (_case(gates=[_gate("fail"), _gate()]), "fail", "blocked"),
    "fail_beats_missing_input": (
        _case(gates=[_gate("fail")], inputs=[{"required": True, "integrity": "missing"}]),
        "fail",
        "blocked",
    ),
    "missing_input_unknown": (_case(inputs=[{"required": True, "integrity": "missing"}]), "pass", "unknown"),
    "corrupt_input_unknown": (_case(inputs=[{"required": True, "integrity": "corrupt"}]), "pass", "unknown"),
    "unverified_fail_is_unknown": (_case(gates=[_gate("fail", verified=False), _gate()]), "unknown", "unknown"),
    "wrong_context_fail_is_unknown": (_case(gates=[_gate("fail", context="c2"), _gate()]), "unknown", "unknown"),
    "incomplete_before_context_change": (
        _case(execution="interrupted", requested_context="c2"),
        "pass",
        "unknown",
    ),
    "old_pass_new_context": (_case(requested_context="c2"), "pass", "needs_revalidation"),
    "policy_change": (_case(policy_matches=False), "pass", "needs_revalidation"),
    "old_fail_stays_blocked_in_new_context": (
        _case(gates=[_gate("fail"), _gate()], requested_context="c2"),
        "fail",
        "blocked",
    ),
    "failed_execution_unknown": (_case(execution="failed"), "pass", "unknown"),
}


# The contract checker's 15 named precedence cases (check_contract.py at
# d92296f), transcribed by hand into this module's terms after the reading
# above was written. The self-test runs this module's evaluator on them; it
# does not import or run check_contract.py, so a transcription error here
# would not be caught mechanically.
_MISSING = [{"required": True, "integrity": "missing"}]
_CORRUPT = [{"required": True, "integrity": "corrupt"}]
CONTRACT_CASES = {
    "one_failed_required_gate": (_case(gates=[_gate("fail"), _gate()]), "fail", "blocked"),
    "missing_metrics": (_case(inputs=_MISSING), "pass", "unknown"),
    "corrupt_checkpoint": (_case(inputs=_CORRUPT), "pass", "unknown"),
    "unknown_gate": (_case(gates=[_gate(), _gate("unknown")]), "unknown", "unknown"),
    "changed_split": (_case(requested_context="c2"), "pass", "needs_revalidation"),
    "changed_policy": (_case(policy_matches=False), "pass", "needs_revalidation"),
    "interrupted": (_case(execution="interrupted"), "pass", "unknown"),
    "failed_gate_with_missing_metrics": (_case(gates=[_gate("fail"), _gate()], inputs=_MISSING), "fail", "blocked"),
    "stale_gate_context": (_case(gates=[_gate(context="c0"), _gate()]), "unknown", "unknown"),
    "old_pass_new_context": (_case(requested_context="c2"), "pass", "needs_revalidation"),
    "old_fail_new_context": (_case(gates=[_gate("fail"), _gate()], requested_context="c2"), "fail", "blocked"),
    "interrupted_changed_context": (_case(execution="interrupted", requested_context="c2"), "pass", "unknown"),
    "failed_changed_context": (_case(execution="failed", requested_context="c2"), "pass", "unknown"),
    "interrupted_changed_context_failed_gate": (
        _case(execution="interrupted", requested_context="c2", gates=[_gate("fail"), _gate()]),
        "fail",
        "blocked",
    ),
    "failed_changed_context_failed_gate": (
        _case(execution="failed", requested_context="c2", gates=[_gate("fail"), _gate()]),
        "fail",
        "blocked",
    ),
}

# C1 cardinality cases. Before C1 the no-gates case was a recorded
# divergence: this reading gave unknown, the d92296f checker's aggregate([])
# gave pass. C1 resolves it in favour of unknown for every malformed set.
C1_CASES = {
    "no_gates": (_case(gates=[]), "unknown", "unknown"),
    "calibration_gate_missing": (_case(gates=[_gate()]), "unknown", "unknown"),
    "duplicate_quod_gate": (
        _case(gates=[_gate(), _gate(role="quod_evidence"), _gate(role="calibration")]),
        "unknown",
        "unknown",
    ),
    "two_quod_no_calibration": (
        _case(gates=[_gate(role="quod_evidence"), _gate(role="quod_evidence")]),
        "unknown",
        "unknown",
    ),
    "malformed_set_with_verified_fail_still_blocks": (
        _case(gates=[_gate("fail")]),
        "fail",
        "blocked",
    ),
}


def self_test():
    bad = []
    for name, (case, want_domain, want_elig) in {**CASES, **CONTRACT_CASES, **C1_CASES}.items():
        got = evaluate(case)
        if got != {"domain": want_domain, "eligibility": want_elig}:
            bad.append((name, got))
    return bad


if __name__ == "__main__":
    import json
    import sys

    bad = self_test()
    print(
        json.dumps(
            {
                "suite": "reference_eligibility",
                "own_cases": len(CASES),
                "contract_cases": len(CONTRACT_CASES),
                "disagreements": bad,
                "c1_cases": len(C1_CASES),
            },
            indent=2,
        )
    )
    sys.exit(1 if bad else 0)
