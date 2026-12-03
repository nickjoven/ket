# CAS-backed task and agent state

This is the implementation plan for [#29](https://github.com/nickjoven/ket/issues/29). Start with tasks because they exercise mutable state, concurrent claims, crash recovery, and import of existing rows.

## First slice

- Keep the existing task UUID as the public identifier. Store task snapshots in versioned payloads on `NodeKind::Task` nodes. Link each transition to its preceding snapshot. Record the actor and the projected row values, including timestamps, metadata, and optional fields, so replay can reproduce the row.
- Distinguish task snapshots by an explicit schema identifier. The store already accepts generic task nodes, including nodes whose output is plain text. Replay must continue to accept them.
- Route create, assign, claim, complete, and fail through the same publication path in `ket-agent`. Preserve the conditional claim, and publish result plus terminal status or failure status plus reason as a single transition. Include metadata-only updates in replay coverage.
- Serialize publication per task and check the expected head before publishing. Reject conflicting heads during replay. Use the durable create record as the publication boundary, and let an interrupted SQL write be retried by exact CID. A retry that follows a committed claim must preserve the original execution outcome and must never launch a second agent.
- Import existing rows as versioned baselines with deterministic identity, preserving their timestamps and distinguishing SQL NULL from empty strings. Import under the same publication coordination as writers. Audit row equality before switching the write path. Repeated import must converge without inventing pre-import transitions.
- Extend verification and rebuild together. Derive task rows from the published lineage and replay them in the same SQL transaction as their DAG rows. Refuse to replace legacy task rows before migration is verified, and test the upgrade with a populated pre-migration store.

The first slice passes when task commands preserve their existing IDs and behavior, lineage shows state changes, a crash between publication and projection can be reconciled by CID, and deleting and rebuilding the migrated SQL projection returns the same task rows. Exercise concurrent claims, interrupted migration, replay conflicts, and failure metadata in that gate.

## Follow-on slices

1. Apply the same baseline and replay rules to agent registrations, keyed by agent name.
2. Store score records with their existing IDs and timestamps. Preserve neutral measurements and add explicit confirm/refute intent for epistemic scores. Keep calibration payloads and their projected fields under the rebuild gate.
3. Extend the projection CI gate to cover all four tables. Decide separately whether tracked paths are durable records or local cache state, and document how soft links and CDOM are handled.

The original issue's task assignment and status SQL escaping concern is already addressed on main. The migration covers reconstructibility and lineage.
