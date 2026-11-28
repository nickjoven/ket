# qkl1 recovery review: report

Role: RECOVERY_REVIEW (NucBoxk11, Claude session d5878264).
Contract: frozen `d92296f`, with coordinator clarification C1 (`7724c54`).
ket code under test: `6c43923`.
Adapters under test: lemma `164567b` (module SHA-256 `8eaf8f29…`), fed by the
QUOD v2 fixture transfer from producer `86c7c8a`. Both came from the LEMMA
delivery bundle on the bus (seq 1165, bundle SHA-256 `25f84a3e…`, verified).

This report covers ket's own crash windows, the Dolt receipt mechanics, the
fake provider, an independent reading of the eligibility rules, and the
lemma adapter's `assess()` and `execute_fixture()` against that reading.
Every result is from synthetic fixtures in isolated temporary stores.
Nothing here exercises a live run, service, checkpoint, Lean, a solver or a
GPU.

Reproduce:

```sh
cargo build -p ket-cli
PATH=$(pwd)/target/debug:$PATH python3 -I scripts/durable_pilot/run_all.py \
    --ket target/debug/ket --lemma-src LEMMA/src --transfer fixture-transfer.json \
    --lemma-head 164567b --quod-head 86c7c8a
```

`LEMMA` is a tree with the delivery's `lemma.patch` applied. The patch only
adds files, so any directory works as the base.

That command rewrites `evaluation.json`. Two runs on the same code produce
byte-identical files, because run-varying values (CIDs, Dolt hashes, temp
paths) are left out.

## Results

39 cases: 34 as expected, 5 findings (2 about ket, 3 about the lemma
adapter, all from one cause). In every suite, expectations encode
the qkl1 contract, not ket's documented behaviour, so a finding is a gap the
pilot must design around.

### ket's CAS to SQL window (`ket_projection_window.py`)

A `dolt` shim placed first on `PATH` blocks the `dag_nodes` INSERT, and
the harness SIGKILLs ket's process group there: a real crash after CAS
publication and before projection, with no change to ket.

| Case | Verdict | What happened |
|---|---|---|
| baseline | as expected | One node, clean projection, one log line. |
| crash_in_window | **finding** | The node is in CAS but the mutation log has no `dag:create` line, because the log is written last. `verify-projection` detects the gap and `rebuild-projection` heals it. Retrying `dag create` makes a second node, because the timestamp is in the CID, and leaves the first as an orphan. |
| projection_fails | **finding** | A failed projection exits 0 with only a warning, and the log still records the create. |
| no_history_commit | as expected | `dag create` changes only the Dolt working set and never advances HEAD. |

Both findings shaped the contract. The frozen protocol forbids wall-clock
`dag create` on retry and requires fixed canonical node bytes. It also
requires `verify-projection` rather than trusting the exit status. These
remain findings about ket, but the contract no longer depends on the
behaviour.

### Dolt receipt mechanics (`dolt_snapshot_probe.py`, dolt 2.1.10)

| Case | Verdict | What happened |
|---|---|---|
| snapshot | as expected | An explicit checkpoint, then `SELECT ... FROM dag_nodes AS OF '<hash>'`, returns exactly the checkpoint's rows. `dolt_diff_dag_nodes` and `dolt_history_dag_nodes` agree. A deleted projected row is caught and healed, and the heal leaves AS OF history unchanged. |
| publication_sequence_d92296f | as expected (regression record) | The frozen order's plain `dolt commit` after `rebuild-projection` exits 1, "no changes", because the rebuild already committed. HEAD is still the rebuild's commit, made before verification. This was finding 1078. |
| publication_sequence_c1 | as expected | C1's sequence works: `dolt commit --allow-empty` exits 0, gives a HEAD distinct from the rebuild commit, and AS OF that commit contains the node. |

`rebuild-projection` commits under the message `ket rebuild-projection`. A
receipt must never name that commit as the publication checkpoint.

### Fake provider (`fake_provider.py`, `provider_cases.py`)

These implement the contract's `FakeProvider` interface and a reference
client with a hash-chained attempt journal. Each case crashes the process
for real at a contract hook and recovers in a new process.

| Case | Verdict | Requests / effects |
|---|---|---|
| idempotent_retry_after_effect | as expected | 2 / 1 |
| reconcile_found | as expected | 1 / 1; the found effect is reused |
| reconcile_absent | as expected | 2 / 1; one new explicit attempt |
| provider_down_stays_uncertain | as expected | Stays `reconciliation_required` and is never marked completed |
| key_payload_conflict | as expected | Same key with a different payload fails |
| blind_retry_duplicates | as expected (negative control) | 2 effects: why reconciliation exists |

Three mutations were each caught by at least one case: disabling dedupe,
assuming success when the provider is down, and skipping reconciliation.

### Eligibility rules (`reference_eligibility.py`)

An evaluator was written from the protocol prose before reading the
contract's checker. It agrees with its own 12 situations, with all 15 named
precedence cases in `check_contract.py`, and with 5 cases for C1's
gate-count rule.

Before C1 there was one divergence: with no gates, the checker's
`aggregate([])` gave `pass`. C1 now requires exactly one quod gate and one
calibration gate before aggregation. A malformed set can never pass, but a
verified failing gate in it still blocks.

### Lemma adapter against the reference reading (`lemma_crosscheck.py`)

The adapter's own 17 tests also pass on this box against the ket build
above. The cross-check is separate: each case mutates a real manifest built
from the QUOD transfer and expects `reference_eligibility`'s answer.

| Case | Verdict | Adapter result |
|---|---|---|
| baseline, changed pin, interrupted with changed pin | as expected | eligible, needs_revalidation, unknown |
| failed calibration, alone and with a changed pin | as expected | blocked |
| failed quod, alone, with metrics missing, with the tokenizer corrupt | as expected | blocked |
| quod fail bound to another context | as expected | unknown |
| changed policy | **finding** | unknown, expected needs_revalidation |
| failed calibration, changed policy | **finding** | unknown, expected blocked |
| failed quod, interrupted, changed policy | **finding** | unknown, expected blocked |
| 12 restarts: SIGKILL at each of 3 steps x 2 boundaries, passing and failing runs | as expected | outputs equal the uninterrupted run's; no stored outcome recomputed; same eligibility |
| failed run re-assessed in two new processes | as expected | blocked both times, same assessment CID |

The three findings share one cause. `assess()` checks the *requested*
policy inside the same block as the manifest's identity
(`src/lemma/run_manifest.py:596-600`, caught at `:609-610`). A requested policy other than the one
policy the adapter supports sets `identity_ok = False`, and every gate then
fails its applicability check (`:648`) and becomes `unknown`. So:
- a policy change gives `unknown`, not `needs_revalidation`. This is a
  conservative reading, but it differs from the truth table, and the
  `changed` test at `:685` can never fire for policy;
- worse, a verified historical failure is hidden. The run moves from
  `blocked` to `unknown` because someone asked about another policy. That
  breaks precedence row 1 and the adapter's own
  `historical_failures_terminal: true`. It fails closed (`unknown` is not
  eligible), but the terminal signal is lost.

A fix: verify gates against the manifest's own policy and context only, then
treat a different requested policy as `changed`. If the coordinator wants
unsupported policies to be `unknown`, that check belongs after row 1.

## Final adapter: lemma `1a81198`

LEMMA's closeout (bus 1306/1309, packet `225e1c37`, bundle SHA-256
`30940334…`, verified) fixes L1 in `52b177a` and tightens L3 and L4. Applying
its delta to the reconstructed `164567b` tree and applying its full patch to an
empty base give the same module (SHA-256 `42f1ef59…`). The QUOD v2 fixture is
byte-identical to the one tested above. On this box:

- the adapter's own tests: 23 of 23 pass against the ket build above;
- `lemma_crosscheck.py`: 25 of 25 as expected, including all three L1 cases
  (changed policy now `needs_revalidation`; a failed calibration or a failed
  quod gate with another requested policy now stays `blocked`);
- `run_all.py` with the final adapter (`evaluation-final.json`): 39 cases,
  37 as expected, 2 findings. The 2 are ket's crash-window findings, which
  remain open;
- `verify.ipynb` as updated in `7ce0492` (reviewed below): 29 of 29 checks pass
  on an independent rerun.

`7ce0492`, committed to this branch by another NUC session, turns the
notebook's L1 section into a regression check with the reconstructed `164567b`
module as its negative control, and adds `closeout-nuc.json`. Reviewed: the
provenance chain now covers the final bundle and ties the delta back to the
`164567b` hash recorded here; the negative control is the real old source, not
an edit of the new one. No problems found.

L2 (a failure is still `unknown` when the manifest's *own* policy or context is
invalid) was kept by LEMMA as a documented design choice and accepted by the
Y40 reviewer (bus 1490). The reference evaluator has no case for an invalid
original policy, so this review does not contradict it.

Correction: earlier messages (bus 1250, commit `d1f4387`) counted the
cross-check as "23 of 26". It has 25 cases, and on `164567b` 22 agreed and 3
were the L1 findings, as `evaluation.json` records.

## Not yet covered

- The quod producer's own tests: they need the ee85 source capsule (packet
  `49744664`), which is not on this box. The producer is covered here only
  through the transfer it emitted, which lemma's import verifies. Y40
  Claude 971d24a9 reviewed it read-only (bus 1150-1152), and the fixes are in
  `86c7c8a`.
- An independent check of lemma's `publish_projection` receipt against a
  real sealed manifest. The adapter's own test covers it. The Dolt sequence
  it must follow is checked here by `publication_sequence_c1`.
- Changed split, corpus and gate implementation as *requested* contexts are
  covered by the adapter's tests, not repeated here. This review adds the
  changed pin and policy.

## Limits

The fake provider and reference client are a test double and a reference
caller, not the adapters' code. The lemma adapter is a pure CPU fixture, so
none of its cases reach the provider paths. Agreement between two readings of the
eligibility prose shows the prose is unambiguous on those cases; it does
not show either reading is what a domain expert wants. No result here
says anything about a real quod run, a real lemma evaluation, or Lean.
