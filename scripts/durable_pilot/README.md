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

Cases still to come depend on the coordinator's frozen schema and the two
adapters:
- quod attempt boundaries (before outcome, and after outcome but before the
  acknowledgement);
- fake-provider idempotency;
- eligibility changes (gate, pin, split, missing metrics, corrupt artifact);
- Dolt receipt checks against the frozen receipt schema (the snapshot syntax
  itself is covered by `dolt_snapshot_probe.py`).
