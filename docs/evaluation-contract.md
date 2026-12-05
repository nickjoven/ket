# Evaluation and Warrant Contract (`ket.evaluation/v1`)

This document specifies the content-addressed contract that separates
**structural node agreement** (`ket.labelling/v1`) from **epistemic content
evaluation** (`ket.evaluation/v1`), together with the read-time policy bridge
(`ket.warrant-policy/v1`) and two-axis audit output (`ket.audit/v1`).

It adheres to [DESIGN.md](../DESIGN.md):
- Every evaluation receipt and policy is a canonical CAS blob (audits by re-hash).
- Every audit report and policy-replay diff is a deterministic read-time fold
  over verified CAS bytes (audits by re-derive + diff; no SQL projection is consulted).
- Existing schemas (`ket.labelling/v1`, `ket.label-policy/v1`,
  `ket.consistency/v1`, `ket.invalidated/v1`, `qkl.*/v1`) are untouched.

---

## 1. Canonical Encoding

All records in this contract serialize as UTF-8 JSON with:
- Closed objects (unknown fields rejected on parse).
- Deterministic key order and compact separators (`serde_json::to_vec` over
  structs with fixed field order, sorted `BTreeSet`s, no whitespace, no trailing newline).
- Lowercase 64-character BLAKE3 hex CIDs.
- No wall-clock timestamps inside identity-bearing record bytes.

---

## 2. `ket.evaluation/v1` (Evaluation Receipt)

An evaluation receipt records a single verifier's judgment of a target DAG node
(and optionally a specific parent edge of that node).

```json
{
  "schema": "ket.evaluation/v1",
  "schema_version": 1,
  "target_node_cid": "<64-hex-cid>",
  "target_output_cid": "<64-hex-cid>",
  "target_edge": null,
  "verifier_class": "mechanical",
  "verifier_id": "cargo-test:ket-dag",
  "verifier_version_cid": "<64-hex-cid-or-null>",
  "context_cid": "<64-hex-cid-or-null>",
  "verdict": "pass",
  "evidence_cids": ["<64-hex-cid>"],
  "calibration_cid": null,
  "summary": "all unit and property tests passed"
}
```

### Storage in CAS and DAG

1. Put the canonical `ket.evaluation/v1` JSON bytes into CAS (`eval_blob_cid`).
2. Wrap it in a `DagNode`:
   - `kind`: `score`
   - `output_cid`: `eval_blob_cid`
   - `parents`: deduplicated, sorted `evidence_cids` that are themselves DAG nodes (or empty if raw blobs)
   - `parent_kinds`: all `grounds` (omitted in canonical encoding when default, never `refutes` against `target_node_cid`)
   - `meta`: includes `("role", "evaluation")` and `("target_node_cid", target_node_cid)`

**Why `target_node_cid` is not a `refutes` parent:** Storing an evaluation in CAS
must never silently alter `ket.labelling/v1`. Noisy or unprivileged evaluators
(such as LLM judges or auto-scorers) remain recorded and inspectable without
polluting the structural attack graph.

### Field Rules

- `target_node_cid` + `target_output_cid`: Pins both the DAG derivation node and
  the exact content bytes it points to. If the resolved target node's
  `output_cid` does not match `target_output_cid`, the receipt is **invalid** and
  never confers warrant.
- `target_edge`: `null` (evaluates the target node itself) or
  `{"parent_cid": "<64-hex-cid>", "kind": "<edge-kind>"}` (evaluates whether the
  parent edge actually entails/supports the target).
- `verifier_class`:
  - `mechanical`: deterministic external oracle (compiler, unit tests, Lean
    kernel, schema validator, deterministic replay).
  - `human`: attributed human audit or SME review.
  - `model`: LLM judge, critique agent, or learned auto-scorer (non-privileged
    by default).
- `verifier_id`: non-empty stable identifier of the verifier.
- `verifier_version_cid`: optional CID pinning the test script, rubric, or
  toolchain manifest.
- `context_cid`: optional CID pinning the environment/context manifest under
  which the evaluation ran.
- `verdict`: `pass`, `fail`, or `inconclusive`.
- `evidence_cids`: sorted, deduplicated list of CAS CIDs for raw logs, exit
  receipts, proof traces, or rubric outputs.
- `calibration_cid`: optional CID of a known-answer calibration record.
- `summary`: concise human-readable summary string.

---

## 3. `ket.warrant-policy/v1` (Read-Time Policy Bridge)

A policy is never sealed into a node. Every audit report embeds the policy and
the BLAKE3 CID of its canonical bytes.

```json
{
  "schema": "ket.warrant-policy/v1",
  "schema_version": 1,
  "label_policy": {
    "support": "all",
    "ignore_attacks_by": []
  },
  "required_context_cid": null,
  "trusted_warrant_classes": ["mechanical", "human"],
  "promote_fail_to_attack": ["mechanical"],
  "require_calibration_for": ["model"],
  "ignore_verifiers": []
}
```

### Freshness and Qualification

For a given target node `N` in a world and an evaluation receipt `E`:
1. **Invalid:** `E.target_output_cid != N.output_cid`, or any CID in
   `E.evidence_cids` is missing from CAS (when present in receipt).
2. **Ignored:** `E.verifier_id` is listed in `ignore_verifiers`.
3. **Uncalibrated:** `E.verifier_class` is in `require_calibration_for` and
   `E.calibration_cid` is `null` (or absent from CAS). Uncalibrated receipts are
   still reported for transparency, but do not confer warrant or promote attacks.
4. **Stale:** `required_context_cid` is `Some(req)` and
   `E.context_cid != Some(req)`.
5. **Fresh:** Valid, not ignored, calibrated (if required), and matching
   `required_context_cid` (when set).

### Warrant Status Derivation (Per Node)

Evaluated over node-level receipts (`target_edge == null`) targeting `N`:

| `warrant` | Condition |
|---|---|
| `failed` | ≥1 fresh `fail` from a class in `trusted_warrant_classes` |
| `verified_mechanical` | No trusted fresh `fail`, and ≥1 fresh `pass` with `verifier_class == "mechanical"` (when `mechanical` is in `trusted_warrant_classes`) |
| `verified_human` | No trusted fresh `fail`, no mechanical pass, and ≥1 fresh `pass` with `verifier_class == "human"` (when `human` is in `trusted_warrant_classes`) |
| `model_only` | No trusted fresh `fail`, no trusted mechanical/human pass, and ≥1 valid `model` receipt exists (fresh or uncalibrated) |
| `stale` | No fresh/model receipts qualify above, and ≥1 `stale` receipt exists |
| `unverified` | No valid receipts exist (or only `inconclusive` / ignored receipts) |

### Structural Defeat Promotion (Read-Time Bridge)

Before computing grounded semantics (`in`/`out`/`contested`/`unknown`):
- Every **fresh** `fail` receipt whose `verifier_class` is in
  `promote_fail_to_attack` injects a **virtual attacker** (itself standing `in`)
  against `target_node_cid`.
- `Labelling` then runs its standard least-fixed-point propagation: a promoted
  failure marks `target_node_cid` as `out` and cascades `out` to downstream
  nodes according to `label_policy.support` (`all` or `any`).
- Under `promote_fail_to_attack: []`, structural standing is bit-identical to
  `ket.labelling/v1`.

---

## 4. `ket.audit/v1` and `ket.audit-diff/v1`

`ket.audit/v1` reports both axes for every non-evaluation node in the world:
- `standing`: `in | out | contested | unknown` (from grounded labelling with any
  promoted virtual attackers)
- `warrant`: `verified_mechanical | verified_human | model_only | failed | stale | unverified`
- `promoted_failures`: evaluation node CIDs whose `fail` promoted to an attack
- `evaluations`: per-receipt diagnostics (`node_cid`, `eval_cid`, `verifier_class`,
  `verifier_id`, `verdict`, `status`: `fresh | stale | uncalibrated | ignored | invalid`)
- `counts`: breakdown of `standing`, `warrant`, and key joint buckets
  (`standing_verified`, `standing_model_only`, `standing_unverified`, `invalidated`, `contested`, `unknown`).

`ket.audit-diff/v1` compares two `ket.audit/v1` reports over the same scope
under two different policies (e.g., model consensus vs. mechanical required) and
lists every node whose `(standing, warrant)` pair changed.
