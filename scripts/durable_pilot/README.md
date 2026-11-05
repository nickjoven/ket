# qkl1 durable pilot: recovery review harness

Independent fault injection for the qkl1 pilot (quod evidence, then ket
provenance, then lemma evaluation). Every case runs in its own temporary
store. Nothing here touches a live run, service, checkpoint or quod state.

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

Runs every suite and writes `docs/durable-pilot/evaluation.json`. The output
is deterministic: run-varying values are left out. `docs/durable-pilot/report.md`
explains the results. With `--lemma-src`, `--transfer`, `--lemma-head` and
`--quod-head`, it also runs the lemma cross-check and records the adapter
module's and transfer's SHA-256 under `adapters_covered`.

## `verify_notebook.py` and `docs/durable-pilot/verify.ipynb`

A notebook that re-derives the claims that are hardest to check by reading:
the delivery's provenance from the bus bundle down to the tested bytes; the
lemma policy finding (L1), with a counterfactual one-line fix that restores
`blocked`; a real SIGKILL restart read straight from the adapter's journal;
ket's crash window; and the C1 Dolt checkpoint. Each check prints `PASS` or
`FAIL`. Jupyter is optional:

```sh
python3 -P scripts/durable_pilot/verify_notebook.py --execute   # rebuild, run, store outputs
```

Paths default to where this session unpacked the delivery. Override them with
`QKL1_KET`, `QKL1_LEMMA_SRC`, `QKL1_TRANSFER` and `QKL1_BUNDLE`.

## Final closeout on NUC

`docs/durable-pilot/closeout-nuc.json` records the integration of the seq 1306
closeout. The notebook now verifies the full final transfer, reverses the
delta to check the recorded 164567b module hash, then checks the L1 fix with
the old module as a negative control. Its 29 checks pass. Earlier
`evaluation.json` and `report.md` remain the historical review of 164567b.

Defaults now use `~/handoff/in/qkl1-final-closeout`; set `QKL1_CLOSEOUT` to
relocate the imported artifacts, or use the individual overrides above.
The retained original notebook run is `verify-original.ipynb` in that handoff
directory. Ket crash-window findings remain open; this accepts only the
bounded synthetic adapter integration.
