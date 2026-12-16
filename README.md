# Ket $|\psi\rangle$

**Purpose:** Content-addressable substrate for multi-agent memory systems — BLAKE3-hashed, immutable storage with Merkle DAG provenance, scoring, and MCP integration. The infrastructure layer for externalizing LLM memory, lineage, and traversal control.

Every artifact (code, reasoning, scores) is BLAKE3-hashed, deduplicated, and stored in an immutable content-addressed store with a queryable SQL mirror powered by [Dolt](https://github.com/dolthub/dolt). Built for multi-agent workflows where provenance, lineage, and scoring matter.

Ket implements the substrate architecture described in [*A Content-Addressed Adaptive Knowledge Substrate for Distributed Epistemic Coordination*](https://github.com/nickjoven/jfk-dsa/blob/main/joven_knowledge_substrate.md#a-content-addressed-adaptive-knowledge-substrate-for-distributed-epistemic-coordination) (Joven, 2026) — a systems-layer approach to LLM reasoning failures that externalizes memory persistence, provenance, and traversal control into a deterministic, content-addressed infrastructure. The paper's core primitives (Merkle DAG nodes, depth scoring, tiered operations, delta chains, and fixed-point convergence) map directly to ket's crate architecture; see the paper's §9.2 for the full mapping.

**New here?** Read [the five-second demo](docs/DEMO.md) — context, tokens,
retrieval and generation, and what changes about each when the substrate is
content-addressed. Or run it: `./docs/demo.sh`. Two more domains live in
[`docs/demos/`](docs/demos/): research claims with typed edges and
supersession, and a parallel multi-agent review that fans out and back in
with nothing to lock. Each ends with a graph (`ket graph --format mermaid`).
[`docs/demos/obsoleted.sh`](docs/demos/obsoleted/README.md) scores ket
against naive chunk-RAG on 13 HTTP RFCs, with a planted rumour, a late
supersession and an edit to a shared copy.
The same pages are published at <https://nickjoven.github.io/ket/>.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                     ket-cli                         │
│           30+ commands, --json output               │
├──────────┬──────────┬───────────┬───────────────────┤
│ ket-mcp  │ket-agent │ ket-score │     ket-cdom      │
│ 20 tools │  tasks   │ 4 dims    │   tree-sitter     │
│ JSON-RPC │ routing  │ auto/peer │   Rust + Python   │
├──────────┼──────────┴───────────┴───────────────────┤
│ ket-opt  │  WQS binary search · tier allocation     │
│ calibrate│  Lagrangian relaxation · provenance      │
├──────────┴──────────────────────────────────────────┤
│                     ket-dag                         │
│        Merkle DAG · lineage · soft links            │
├─────────────────────────────────────────────────────┤
│          ket-cas            │        ket-sql        │
│   BLAKE3 flat-file blobs    │  Dolt versioned SQL   │
└─────────────────────────────┴───────────────────────┘
```

**Dual storage model** — CAS is the immutable source of truth; Dolt SQL is the queryable, versioned mirror. A `repair` command reconciles if they drift.

## Workspace Crates

| Crate | Purpose |
|-------|---------|
| **ket-cas** | BLAKE3 content-addressed blob store (`.ket/cas/<hash>`) |
| **ket-dag** | Merkle DAG for provenance — parent chains, soft links, export/import bundles |
| **ket-sql** | Dolt SQL wrapper — 9 tables, versioned commits, lineage queries |
| **ket-mcp** | MCP server (stdio JSON-RPC) exposing 20 tools for Claude and other agents. Dolt is optional — CAS-only tools work without it. |
| **ket-agent** | Multi-agent orchestration — task lifecycle, subprocess spawning, context injection |
| **ket-score** | Scoring engine — correctness, efficiency, style, completeness — with auto-scoring via `cargo build/test/clippy` |
| **ket-opt** | WQS binary search optimizer — Lagrangian relaxation for compute tier allocation across DAG nodes |
| **ket-cdom** | Code Document Object Model — tree-sitter parsing for Rust and Python symbol extraction |
| **ket-cli** | CLI binary; run `ket --help` for the full command list |
| **ket-py** | PyO3 Python bindings for CAS and DAG operations |

## Getting Started

Three tiers — start minimal, add capabilities when you need them.

### Tier 1: Just ket (no dependencies beyond Rust)

Everything you need for content-addressed agent memory: store, DAG, lineage, a stateless drift check, MCP server. **15 of 20 MCP tools work at this tier.**

```sh
# Install (puts `ket` on your PATH)
cargo install --git https://github.com/nickjoven/ket ket-cli

# ...or build from a clone, and run it as ./target/release/ket
cargo build --release

# Initialize a ket store
ket init

# Store a file and get its content ID
ket put myfile.rs

# Create a DAG node with lineage
ket dag create "initial reasoning" --kind reasoning --agent claude

# Stateless drift check: has this file changed since that CID? (no Dolt)
ket dag drift src/main.rs <cid>

# Start the MCP server (for Claude integration)
ket mcp
```

**Prerequisites:** Rust (stable, 2021 edition). That's it.

> Persistent drift tracking (`ket track add` / `ket drift`) and symbol search
> (`ket scan` indexing + `ket cdom <query>`) write to and read the Dolt
> projection, so they belong to Tier 2. The stateless `ket dag drift <path>
> <cid>` above, and the MCP `ket_check_drift` tool, need only the CAS.

### Tier 2: Add Docker (scoring, tasks, SQL queries)

Docker runs Dolt in a container — you never install it directly. This unlocks scoring, task delegation, SQL queries, and calibration. **All 20 MCP tools.**

```sh
# Start the Dolt sidecar
docker compose --profile full up -d dolt

# Sync CAS → SQL
ket repair

# Now scoring and tasks work
ket agent register claude
ket task create "Implement auth module" --by claude
ket scores auto <cid> --agent claude --dir .
ket calibrate run <root_cid> --max-cost 50
```

**Prerequisites:** Rust + Docker.

### Tier 3: Full Docker (no Rust needed)

Run everything in containers. Good for trying ket without installing Rust.

```sh
# Build the image
docker compose build

# Initialize a ket store
docker compose run --rm ket init

# Store a file (mount your project into /data)
docker compose run --rm -v "$PWD":/data/project ket put /data/project/myfile.rs

# DAG operations
docker compose run --rm ket dag create "initial reasoning" --kind reasoning --agent claude
docker compose run --rm ket dag ls
docker compose run --rm ket status
```

The `/data` volume persists your ket store across runs. Add the Dolt sidecar with `docker compose --profile full up -d dolt`.

## CLI Commands

### Content Store
- `ket init` — Initialize `.ket` directory
- `ket put <file>` — Store file, return CID
- `ket get <cid>` — Retrieve content by CID
- `ket verify <cid>` — Check integrity
- `ket cas-stats` — Store size breakdown
- `ket gc [--delete]` — Garbage collect orphan blobs

### DAG & Lineage
- `ket dag create <content>` — Create node (`--kind`, `--parent <cid>[:<kind>]`, `--agent`, `--edge-kind grounds|derives|proposes|confirms|refutes|supersedes`, `--content-file <path|->` for large or dash-shaped content). Parents must exist in the store.
- `ket dag recover <cid>` — Complete logging/projection for a retained node without creating another identity. Partial create failures exit nonzero and retain the CID; reconcile by that CID rather than retrying `create`. See [recovery semantics](docs/dag-recovery.md).
- `ket dag ls` / `ket dag show <cid>` — List/inspect nodes
- `ket dag lineage <cid>` — Trace ancestor chain
- `ket dag invalidated <cid>` — Treat a node as refuted and report downstream support loss as versioned JSON (`--with-recorded-refutations`, `--include-intact`, `--max-nodes N`). Works with CAS alone.
- `ket dag label <cid>... | --all` — Label every node in a view `in`, `out`, `contested` or `unknown` from its support and the refutations in that view (`ket.labelling/v1`). A refuted refutation no longer counts. `--support all` (default) treats support parents as linked premises; `--support any` needs only one standing parent, the reading for citation graphs. `--ignore-attacks-by <agent>` drops one agent's refutations. The report records the policy and its CID. Works with CAS alone.
- `ket dag consistent --a <cid>... --b <cid>...` — Whether two views agree: every node whose status changes when they are combined, with a CID path to where the other view enters (`ket.consistency/v1`). Takes the same policy flags.
- `ket eval record --target <cid> --class mechanical|human|model --verifier <id> --verdict pass|fail|inconclusive` — Record an evaluation receipt for a node (`ket.evaluation/v1`). The class is self-declared, not authenticated. `ket eval policy --preset mechanical|model-consensus` prints a warrant policy. See [docs/evaluation-contract.md](docs/evaluation-contract.md).
- `ket dag audit <cid>... | --all [--policy <preset|file|cid>] [--compare-policy ...]` — Report each node's standing (as `dag label`) and its warrant from recorded evaluations (`ket.audit/v1`). Works with CAS alone.
- `ket dag drift <path> <cid>` — Detect file drift
- `ket link create <from> <to> <rel>` / `ket link ls <cid>` — Soft links (supersedes, contradicts, etc.)
- `ket merge <content> --parents <cid>[:<kind>]...` — Multi-parent merge node (`--edge-kind`, `--content-file`)
- `ket graph [--root <cid>] [--format dot|mermaid|json]` — Render the DAG (`ket dot` is an alias). Edges styled by epistemic kind; labels carry a content preview.
- `ket export <cid>` / `ket import <file|->` — Portable DAG bundles (typed edges preserved; `-` imports from stdin, so `ket export <cid> | ket import -` works)

### Tasks & Agents
- `ket task create <title>` (`--by`, `--context <cid>`, `--parent <id>`) / `ket task ls` / `ket task show <id>` / `ket task assign <id> <agent>`
- `ket agent register <name>` / `ket agent ls` — presets claude/codex/copilot, or any name with `--command "<cli> ..."` (`--model` optional)
- `ket run <task-id>` — Execute an existing task via its assigned agent's command; records the result CID on the task. `--timeout <seconds>` bounds it; an interrupted, timed-out or failed run leaves the task `failed` with the reason. A `running` or `done` task is refused unless `--force`

### Code Intelligence
- `ket scan <path>` — Index symbols (Rust/Python)
- `ket cdom <query> [path]` — Search extracted symbols
- `ket search <text>` — Full-text content search

### Scoring
- `ket scores add <cid>` — Record score (`--dim`, `--value`, `--agent`)
- `ket scores show <cid>` — Scores for a node
- `ket scores profile <agent>` — Agent averages
- `ket scores route <dim>` — Best agent for a dimension
- `ket scores auto <cid>` — Auto-score (build/test/clippy)

### Calibration
- `ket calibrate run <root_cid>` — WQS optimize tier allocation (`--max-cost`, `--max-depth`, `--max-tier3`)
- `ket calibrate inspect <cid>` — Read back a stored calibration
- `ket calibrate history <root_cid>` — All calibrations for a subtree

### Operations
- `ket sql <query>` — Raw SQL against Dolt
- `ket log [-n <count>]` — Mutation log
- `ket status` — Health dashboard
- `ket history` / `ket diff` — Dolt projection checkpoints (commits made at init and on `repair`/`rebuild-projection`). For the fine-grained, per-write event history use `ket log`, the append-only mutation log — that, not Dolt's commit graph, is ket's record of every operation.
- `ket verify-projection` — Audit the SQL projection against the CAS (nodes and edges); exit 0 clean, 1 divergence, 2 env error
- `ket rebuild-projection` — Reconstruct the SQL projection from the CAS, recreating the Dolt db if it was deleted
- `ket repair [--dry-run]` — Reconcile the projection with the CAS: fixes missing, extra, and altered node/edge rows (Dolt-only tables are left intact)
- `ket snapshot create/ls/verify` — Named CAS snapshots
- `ket mcp` — Start the MCP server (stdio JSON-RPC)
- `ket track add/ls/rm` — File drift tracking, needs Dolt (`ket drift` exits 1 on drift/missing, 2 on env error, so it gates: `ket drift && agent`)

### Global Flags
- `--home <path>` — Override `.ket` directory (env: `KET_HOME`)
- `--json` — Structured JSON output

## MCP Integration

Ket exposes 24 tools over MCP (Model Context Protocol) for agent integration.

**Dolt is optional.** The MCP server starts with CAS alone — 19 of 24 tools work without Dolt. Only scoring, tasks, calibration, and soft links require it.

| Tool | What it does | Needs Dolt? |
|------|-------------|-------------|
| `ket_put` | Store content, get CID | No |
| `ket_get` | Retrieve content by CID, re-hashed on read (`verified`) | No |
| `ket_verify` | Check CID integrity | No |
| `ket_dag_link` | Create DAG node with provenance | No |
| `ket_dag_lineage` | Trace ancestry with edge kinds, saturation and any `missing` ancestors | No |
| `ket_invalidated` | Downstream support loss, CID witnesses and completeness | No |
| `ket_label` | Label a view `in`/`out`/`contested`/`unknown` under a support and trust policy | No |
| `ket_consistent` | Whether two views agree, with a CID path for each disagreement | No |
| `ket_eval_record` | Record an evaluation receipt (`ket.evaluation/v1`) for a node; the verifier class is self-declared | No (mirrored to SQL with Dolt) |
| `ket_dag_audit` | Two-axis audit: standing × warrant under a warrant policy (`ket.audit/v1`), or a policy-replay diff | No |
| `ket_dag_ls` | List/filter DAG nodes | No |
| `ket_check_drift` | Detect file changes (expected vs actual CID) | No |
| `ket_search` | Full-text content search | No |
| `ket_status` | Substrate health dashboard | No (enhanced with Dolt) |
| `ket_store_reasoning` | Persist reasoning as DAG node | No |
| `ket_get_reasoning` | Retrieve verified reasoning with its parents, edge kinds and saturation | No |
| `ket_query_cdom` | Search code symbols | No |
| `ket_schema_stats` | Check schema dedup effectiveness | No |
| `decay_status` | Decay-adjusted activation for a node | No |
| `ket_score` | Record quality scores | **Yes** |
| `ket_create_subtask` | Delegate work to agents | **Yes** |
| `ket_calibrate` | Optimize traversal tiers | **Yes** |
| `ket_soft_link` | Create typed semantic edge | **Yes** |
| `ket_soft_link_query` | Query typed semantic edges | **Yes** |

Add to your Claude MCP config:

```json
{
  "mcpServers": {
    "ket": {
      "command": "ket",
      "args": ["mcp"]
    }
  }
}
```

## Retraction propagation

`ket dag invalidated <cid>` and the MCP tool `ket_invalidated` treat the given
node as refuted and return the same `ket.invalidated/v1` JSON report. Only
`grounds` and `derives` parents count as support. Losing every support parent
invalidates a node; losing some weakens it. Weakening alone does not propagate.
Missing or unresolved support yields `unknown`, rather than a false verdict.

Both interfaces scan CAS for downstream candidates; no Dolt database is needed.
The default is a hypothetical single-seed query. Pass
`--with-recorded-refutations` (MCP: `with_recorded_refutations: true`) to include
recorded refutations within that seed's downstream closure. A `supersedes`
replacement halts expansion at the replaced node. Held-back children, missing
support, and truncated discovery are exposed in the report with
`complete: false`. Always inspect that flag before interpreting an empty result.
`--max-nodes` bounds downstream discovery, not the CAS scan or ancestry checks.
CID witness paths show one route; the listed lost support parents justify an
all-support-loss verdict.

For the paper POC, citation edges approximate support: a flagged paper has lost
support under that model, which is not a finding that its conclusions are false.
See the [177-paper XMRV/CFS report](docs/retraction-poc/paper-report.md) for the
pinned OpenAlex/Crossref inputs, results table, CID evidence, scope limits, and
offline replay command. The [synthetic acceptance report](docs/retraction-poc/synthetic-acceptance.md)
separately demonstrates weakening, diamonds, and replacement boundaries.
The [publication protocol and diagnostic](docs/retraction-poc/publication/README.md)
record the remaining research gates; the current POC is not publication-validated.

## Design Principles

- **Content-addressed everything** — Same content = same CID. Deterministic, deduped, immutable.
- **Provenance by default** — Every artifact links to its parents via the Merkle DAG.
- **Dual storage** — CAS is the source of truth; SQL is a queryable mirror. The DAG projection (nodes and edges) is fully rebuildable from the CAS with `ket rebuild-projection`, even after the Dolt db is deleted. The reverse does not hold: SQL stores no blob content, and the annotation tables (soft links, scores, tasks, agents) are primary Dolt state with no CAS upstream.
- **Scoring gates routing** — Historical evaluation across 4 dimensions lets the system learn which agent is best at what.
- **Drift detection** — Tracked files are re-hashed on demand to prevent stale reasoning context.
- **Portable bundles** — DAG subgraphs can be exported and imported across instances.
- **Schema-linked, not schema-enforced** — See below.

## Schemas and Deduplication

Ket's CAS deduplicates by content hash: identical bytes produce identical CIDs. This is exact dedup, not semantic dedup. Two blobs that *mean* the same thing but differ by a trailing newline or key ordering get different CIDs.

Schemas address this without pulling ket above the intelligence line.

### How it works

A schema is any blob you store in CAS — JSON Schema, a struct definition, a prompt template, a plain-English description. Ket does not interpret it. When creating a DAG node, you attach the schema's CID:

```sh
# Store your schema
SCHEMA_CID=$(ket put my_schema.json)

# Create a node whose output conforms to it
ket dag create "structured observation" \
  --kind memory --agent claude --schema $SCHEMA_CID
```

The `schema_cid` field on the node records what shape the output *claims* to have. That's the contract. Enforcement is your problem.

### Why this helps dedup

Content-hash dedup works when semantically equivalent data produces byte-identical output. Schemas make this achievable by constraining the surface area: sorted keys, canonical formatting, required fields only, no optional noise. If agents conform to the schema, equivalent observations hash the same.

### What ket provides

- **`schema_cid` on every node** — optional, stored in the DAG, queryable.
- **Schema stats** — given a schema CID, count total nodes vs. unique output CIDs. If they're equal, the schema isn't producing dedup. If they diverge, it is. This is a pure hash-count query — no semantic understanding needed.
- **Propagation via provenance** — when a schema evolves, the DAG makes the blast radius visible. Query for all nodes with the old schema CID, trace their lineage, migrate explicitly.

### What ket does NOT provide

- Schema validation at ingest. Ket won't reject non-conforming data.
- Schema format opinions. JSON Schema, protobuf, TOML — ket doesn't care.
- Semantic dedup. If two blobs mean the same thing but have different bytes, they get different CIDs. The schema's job is to prevent that from happening.

The substrate stays below the intelligence line. Schemas are a user-side discipline that makes the content-addressing layer work harder for you.

## License

MIT
