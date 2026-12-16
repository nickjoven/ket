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
3. `ket eval record` and the MCP tool `ket_eval_record` also mirror the wrapper
   node (and its evidence edges) into the SQL projection when Dolt is
   configured, like every other DAG writer, so `ket verify-projection` stays
   clean. The audit itself never reads the projection.

**The receipt binds the target; wrapper `meta` does not.** The wrapper's `meta`
is an index hint. Anyone who can put a node (`ket put`, MCP `ket_put`, a bundle
import) can write a wrapper with any `meta`, so the audit takes the target, and
every other field, from the receipt blob:

- The receipt is qualified against the node named by the receipt's own
  `target_node_cid`.
- If the wrapper's `meta` carries a `target_node_cid` that differs from the
  receipt's, the wrapper is **invalid**: it confers no warrant and promotes no
  attack on any node. It is listed as `invalid` on the receipt's target and on
  the node the `meta` names (where those are listed in the report), so the
  attempt is visible on both.
- A wrapper whose receipt blob is absent from CAS or does not parse as
  `ket.evaluation/v1` is listed as `invalid` on the node its `meta` names.
  Bytes that are present but fail their CAS integrity check are a storage
  error and abort the audit.

So a receipt recorded for one derivation cannot be re-pointed at another
derivation with the same `output_cid`, for a `pass` or for a `fail`.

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
  The class is **self-declared by whoever records the receipt**. Nothing in
  this contract authenticates it: `ket eval record --class mechanical
  --verdict pass` with no evidence yields `verified_mechanical` under the
  default policy, and an MCP client can record a `human` receipt. A warrant of
  `verified_mechanical` or `verified_human` therefore means "a receipt that
  declares that class exists and qualifies under the policy", not that ket
  checked who or what produced it. A policy can drop a whole class from
  `trusted_warrant_classes` or deny individual verifiers by id through
  `ignore_verifiers`; it has no allow list and no way to authenticate either
  field. Treat write access to the store as the trust boundary. Whether some
  surfaces should be barred from minting `mechanical` or `human` receipts is
  an open design decision.
- `verifier_id`: non-empty stable identifier of the verifier. Also
  self-declared.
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

For an evaluation receipt `E` and the node `N` that `E.target_node_cid` names:
1. **Invalid:** the wrapper's `meta.target_node_cid` differs from
   `E.target_node_cid`; or `E.target_output_cid != N.output_cid`; or
   `E.target_edge` is not a parent edge of `N`; or any CID in
   `E.evidence_cids` is missing from CAS; or the receipt blob is missing or
   does not parse (see "The receipt binds the target" above).
2. **Ignored:** `E.verifier_id` is listed in `ignore_verifiers`.
3. **Uncalibrated:** `E.verifier_class` is in `require_calibration_for` and
   `E.calibration_cid` is `null` (or absent from CAS). Uncalibrated receipts are
   still reported for transparency, but do not confer warrant or promote attacks.
4. **Stale:** `required_context_cid` is `Some(req)` and
   `E.context_cid != Some(req)`. With the default `required_context_cid: null`
   nothing is ever stale, and no policy field pins `verifier_version_cid`.
5. **Fresh:** Valid, not ignored, calibrated (if required), and matching
   `required_context_cid` (when set).

The checks apply in that order, except that staleness is decided before
calibration: a receipt from the wrong context is `stale` whether or not it is
calibrated.

### Warrant Status Derivation (Per Node)

Evaluated over node-level receipts (`target_edge == null`) targeting `N`:

| `warrant` | Condition |
|---|---|
| `failed` | ≥1 fresh `fail` from a class in `trusted_warrant_classes` |
| `verified_mechanical` | No trusted fresh `fail`, and ≥1 fresh `pass` with `verifier_class == "mechanical"` (when `mechanical` is in `trusted_warrant_classes`) |
| `verified_human` | No trusted fresh `fail`, no mechanical pass, and ≥1 fresh `pass` with `verifier_class == "human"` (when `human` is in `trusted_warrant_classes`) |
| `model_only` | No trusted fresh `fail`, no trusted mechanical/human pass, and ≥1 valid `model` receipt exists (fresh or uncalibrated) |
| `stale` | No fresh/model receipts qualify above, and ≥1 `stale` receipt exists |
| `unverified` | None of the rows above applies: there is no node-level receipt, or only receipts that confer nothing (`invalid`, `ignored`, a fresh `inconclusive`, an uncalibrated receipt of a class other than `model`, or a fresh `pass` / `fail` from `mechanical` or `human` when that class is not in `trusted_warrant_classes`) |

### Structural Defeat Promotion (Read-Time Bridge)

Before computing grounded semantics (`in`/`out`/`contested`/`unknown`):
- Every **fresh**, node-level (`target_edge == null`) `fail` receipt whose
  `verifier_class` is in `promote_fail_to_attack` injects a **virtual
  attacker** (itself standing `in`) against `target_node_cid`.
- Edge-level receipts (`target_edge` set) are reported but never promote and
  never count toward `warrant`: an edge-level `fail` changes neither axis.
- `Labelling` then runs its standard least-fixed-point propagation: a promoted
  failure marks `target_node_cid` as `out` and cascades `out` to downstream
  nodes according to `label_policy.support` (`all` or `any`).
- The audit labels the same world as `ket dag label` for the same request:
  the roots and all their ancestors, or every DAG node with `--all`.
  Evaluation nodes are part of that world. They are ordinary nodes to the
  labeller, so a node that rests on an evaluation node is supported by it, and
  a node with `role=evaluation` that carries a real `refutes` edge (which
  `ket eval record` never writes, but a raw put or an import can) attacks its
  target in the audit exactly as it does in `ket.labelling/v1`.
- Under `promote_fail_to_attack: []` no virtual attacker exists, so for every
  node the audit lists, `standing` equals the node's `ket.labelling/v1` label
  under the same `label_policy` and the same roots (or `--all`), and
  `complete` / `missing` equal the labeller's. This is tested against the
  labeller on generated graphs that include evaluation nodes as parents and as
  attackers.
- With promotion enabled, the only difference from `ket.labelling/v1` is the
  virtual attackers. Because grounded labelling has reinstatement, a promoted
  failure can turn a node `out` and thereby turn a node it attacked back `in`.

---

## 4. `ket.audit/v1` and `ket.audit-diff/v1`

`ket.audit/v1` reports both axes for every non-evaluation node in the world.
Evaluation nodes take part in the labelling but are not listed, unless one is
passed explicitly as a root; their CIDs can still appear in a listed node's
`attackers`, `attackers_in`, `support_out` and `unsettled`. Receipts whose
target is an unlisted evaluation node (an evaluation of an evaluation) are
accepted by `ket eval record` but are neither reported nor applied unless
that evaluation node is passed explicitly as a root.
`counts` and `convergent_claims` cover the listed nodes; `missing` and
`complete` cover the whole labelled world.

Per listed node:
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

---

## 5. Known limitations and open decisions

These describe what the code does today. None is settled by this contract.

- **Verifier class and id are self-declared** (see `verifier_class` above).
- **Nothing is stale by default.** `required_context_cid` defaults to `null`
  and no policy field pins `verifier_version_cid`.
- **`scripts/ket-exec-eval.py` cannot tell a harness failure from a candidate
  failure.** The wrapper records `pass` only when the wrapped command exits 0
  and records a mechanical `fail` for every other outcome: any nonzero exit
  status (a usage error, a crash, `127` from a shell that could not find the
  tool), death by signal (recorded as a negative `exit_code`), and a timeout
  (recorded as `exit_code` 124 with `timed_out: true`). Under the default
  policy each of these is promoted to a structural defeat, so an
  infrastructure failure marks the target `out` and `failed` exactly as a
  failing test does. The wrapper has no notion of which exit statuses a given
  verifier uses for "the candidate failed" (conventions differ: `cargo test`
  exits 101 when a test fails, many tools exit 1), so it does not guess. The
  evidence blob keeps `command`, `exit_code`, `timed_out`, stdout and stderr,
  so the cause can be read back from the receipt's evidence, but the audit
  does not look at it. If the executable cannot be started at all, the
  wrapper records nothing and exits with a Python traceback (status 1); it
  also exits 1 when a `ket` command fails, which a caller cannot tell from a
  wrapped command that exited 1. A caller that needs the distinction should
  run the verifier itself and call `ket eval record` with
  `--verdict inconclusive` for outcomes that are not a verdict on the
  candidate. Whether the wrapper should map some outcomes to `inconclusive`,
  or refuse to record them, is an open decision.
- **Evaluations of evaluation nodes** are stored but not applied (section 4).
- **A receipt keeps its force when its evidence is later refuted.** The audit
  checks that each evidence CID is present in CAS. It does not consult the
  standing of an evidence node or of the wrapper node, so a target stays
  `verified_mechanical` after the node cited as evidence is labelled `out`.
- **The audit accepts non-canonical receipt bytes.** Section 1 describes what
  ket writes. Any bytes that parse as a valid `ket.evaluation/v1` object
  (other whitespace or key order included) qualify at audit time.
- **`role=evaluation` in `meta` is what makes a node an evaluation node.** The
  node's `kind` is not checked, so any node carrying that `meta` is labelled
  but left out of the audit's node list.
- **A receipt that does not parse is listed with placeholder fields**
  (`verifier_class: model`, `verifier_id: unknown`, `verdict: inconclusive`).
  Its `status` is `invalid`; do not group such entries by class.
