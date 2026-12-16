# qkl1 durable pilot: recovery review harness

Independent fault injection for the qkl1 pilot (quod evidence, then ket
provenance, then lemma evaluation). Every case runs in its own temporary
store. Nothing here touches a live run, service, checkpoint or quod state.

## Status (2026-12-15)

The review was written against ket `6c43923`. ket has changed since: the DAG
create recovery change (PR #26, `docs/dag-recovery.md`) closed two of the
three things the review recorded about ket's crash window.

| Recorded at `6c43923` | Since PR #26 |
|---|---|
| A crash between CAS and the projection leaves a node with no `dag:create` log line | Closed. `dag:create:intent` and `dag:create` are logged before the projection. |
| A failed projection exits 0 | Closed. It exits 1 and names the node to recover. |
| A blind `dag create` retry makes a second node | Unchanged, by design. `dag recover <node-cid>` is the supported path. |

Recovery itself is tested by `scripts/test_dag_recovery.py`, which CI runs,
not by this harness. The harness case `crash_in_window` still reports
`finding`, for the third row only: its expectation is the qkl1 contract's
(a retry reuses the node's identity), and the frozen protocol already
forbids `dag create` on retry.

Three evaluation files are committed. Each is a record of the build it names,
and `run_all.py` never writes to them unless told to with `--out`.

| File | ket code | lemma adapter | Cases | As expected | Findings |
|---|---|---|---|---|---|
| `docs/durable-pilot/evaluation.json` | `6c43923` | `164567b` | 39 | 34 | 5 |
| `docs/durable-pilot/evaluation-final.json` | `6c43923` | `1a81198` | 39 | 37 | 2 |
| `docs/durable-pilot/evaluation-post-26.json` | `07c60d3` | `1a81198` | 39 | 38 | 1 |

The third file is a rerun on this branch merged with `main`. With the
harness as it is now, a `6c43923` build and the final adapter still
reproduce `evaluation-final.json` byte for byte. `evaluation.json` was not
rerun.

## `ket_projection_window.py`

This script tests ket's own crash window: between a node reaching CAS and that
node being projected to Dolt. A `dolt` shim placed first on `PATH` blocks or
fails the `dag_nodes` INSERT, and the harness SIGKILLs the ket process group
there. ket itself is not modified.

```sh
cargo build -p ket-cli
python3 -I scripts/durable_pilot/ket_projection_window.py --ket target/debug/ket
```

The script needs a real `dolt` on `PATH` (or `--dolt`). It prints JSON with a
verdict per case. Expectations follow the qkl1 contract, so a `finding` is a
gap the pilot must design around.

A logged create is a log line whose operation is exactly `dag:create`.
Since PR #26 a healthy create also writes `dag:create:intent`; that line is
an attempted write, not a create, and is not counted. (An earlier version of
this script matched the substring and so reported the healthy control case as
a finding on any build with PR #26.)

## `dolt_snapshot_probe.py`

Tests real Dolt syntax before the receipt relies on it: an explicit
checkpoint commit, `AS OF '<hash>'`, `dolt_diff_dag_nodes`,
`dolt_history_dag_nodes`, and projection tamper detection and heal, with
history left intact. Verified on dolt 2.1.10.

## `fake_provider.py` and `provider_cases.py`

These implement the frozen contract's `FakeProvider` (`send`, `reconcile`,
requests and effects logged separately, hooks `before_send` and
`after_effect_before_reply`), plus a reference `DurableClient` with a
hash-chained attempt journal. The cases crash the process for real at each
hook and recover in a new process:
- an idempotent retry produces one effect from two requests;
- without idempotency, reconciliation finds the effect and reuses it, or
  finds nothing and starts a new explicit attempt;
- a down provider leaves the attempt `reconciliation_required`, never
  successful;
- the same key with a different payload fails;
- a blind retry is the negative control: it duplicates the effect.

```sh
python3 -I scripts/durable_pilot/provider_cases.py
```

## `reference_eligibility.py`

An evaluator written from the protocol prose, checked against its own
cases, the contract checker's named cases and C1's gate-count rule.

## `lemma_crosscheck.py`

Drives the lemma adapter's real `assess()` and `execute_fixture()` from the
actual QUOD fixture transfer. Each case applies one known mutation and
expects what `reference_eligibility` says for the resulting situation:
changed pin or policy, failed calibration or quod gate, a missing or corrupt
input beside a verified failure, and a failure bound to another context.
Restart cases SIGKILL `execute_fixture` at every step and boundary in a child
process, resume in a new one, and check the outputs equal an uninterrupted
run's and a stored outcome is not recomputed.

```sh
PATH=$(pwd)/target/debug:$PATH python3 -P scripts/durable_pilot/lemma_crosscheck.py \
    --lemma-src LEMMA/src --transfer fixture-transfer.json
```

`-P` rather than `-I`, because the adapter imports `blake3` from user
site-packages.

## `run_all.py`

Runs every suite and writes the evaluation to the file named by `--out`,
which is required and has no default, so a rerun cannot overwrite a committed
record by accident. The output is deterministic: run-varying values are left
out. `docs/durable-pilot/report.md` explains the results. With `--lemma-src`,
`--transfer`, `--lemma-head` and `--quod-head`, it also runs the lemma
cross-check and records the adapter module's and transfer's SHA-256 under
`adapters_covered`. The lemma source and the transfer are not in this
repository.

`ket_under_test` comes from the git history of the checkout the script runs
in, not from the `--ket` binary. Build the binary from that same checkout.

## `verify_notebook.py` and `docs/durable-pilot/verify.ipynb`

A notebook that re-derives the claims that are hardest to check by reading:
the delivery's provenance from the bus bundle down to the tested bytes; the
lemma policy finding (L1), with a counterfactual one-line fix that restores
`blocked`; a real SIGKILL restart read straight from the adapter's journal;
ket's crash window; and the C1 Dolt checkpoint. Each check prints `PASS` or
`FAIL`. Jupyter is optional:

```sh
QKL1_CLOSEOUT=/path/to/qkl1-final-closeout \
    python3 -P scripts/durable_pilot/verify_notebook.py --execute   # rebuild, run, store outputs
```

`--execute` rewrites the committed notebook with the new run's output; add
`--out FILE` to write somewhere else. The lemma adapter source, the QUOD
transfer and the bus bundle are not in this repository and have no default
location. `QKL1_CLOSEOUT` names the directory holding the imported final
closeout; `QKL1_LEMMA_SRC`, `QKL1_TRANSFER` and `QKL1_BUNDLE` override its
parts, and `QKL1_KET` the ket binary. The setup cell prints placeholders,
not paths on the machine that ran it. A run that stops on an error stores a
traceback, which does contain local paths: do not commit such a notebook.

Section 4 asserts ket's behaviour since PR #26: the interrupted create is
logged with its node CID, a failed projection exits nonzero, and a blind
retry still makes a second node. On the merge of this branch with `main`
all 29 checks pass. On a `6c43923` build 27 pass and the two checks marked
"closed" fail, because that build still has the two defects.

## Final closeout on NUC

`docs/durable-pilot/closeout-nuc.json` records the integration of the seq 1306
closeout, made against ket `6c43923`. The notebook verifies the full final
transfer, reverses the delta to check the recorded 164567b module hash, then
checks the L1 fix with the old module as a negative control. Earlier
`evaluation.json` and `report.md` remain the historical review of 164567b.

The closeout recorded 29 of 29 notebook checks on that build, with section 4
then asserting the two ket defects. Section 4 has since been rewritten for
ket after PR #26 (see Status above), so that count is no longer what a
`6c43923` build gives.

Set `QKL1_CLOSEOUT` to the directory of imported closeout artifacts, or use
the individual overrides above. The retained original notebook run is
`verify-original.ipynb` in that directory. When the closeout was written the
ket crash-window findings were open; two of the three have been closed since
(see Status above). The closeout accepts only the bounded synthetic adapter
integration.
