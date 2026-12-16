#![allow(clippy::ptr_arg)]

use ket_cas::log;

use clap::{Parser, Subcommand};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "ket",
    about = "Content-addressable substrate for EverMemOS",
    long_about = "\
Content-addressable substrate for multi-agent memory systems.

Ket provides BLAKE3-hashed content storage (CAS), a Merkle DAG for lineage
tracking, Dolt SQL for queryability, tree-sitter code parsing (CDOM), an
MCP server for agent integration, and multi-agent orchestration with scoring.

Every piece of content gets a deterministic CID. Deduplication is free.
Lineage is provable. Drift is detectable. Agents coordinate through
content-addressed reasoning chains.

QUICKSTART:
  ket init                           Create a .ket directory
  ket put myfile.py                  Store a file, get its CID
  ket get <cid>                      Retrieve content by CID
  ket dag create \"note\" --agent me   Create a DAG node
  ket dag lineage <cid>              Trace a node's history
  ket scan src/                      Index code symbols
  ket status                         Show system overview

ENVIRONMENT:
  KET_HOME    Path to .ket directory (default: .ket in current dir)",
    version,
    after_help = "See 'ket <command> -h' for more information on a specific command."
)]
struct Cli {
    /// Path to .ket directory (default: .ket in current dir)
    #[arg(long, global = true, env = "KET_HOME")]
    home: Option<String>,

    /// Emit JSON output (all commands support structured JSON)
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Initialize a new .ket directory
    #[command(long_about = "\
Initialize a new .ket directory with CAS store and optional Dolt database.

Creates:
  .ket/cas/          Content-addressable blob store
  .ket/config.yaml   Agent and system configuration
  .ket/log           Append-only mutation log
  .ket/manifest      DAG head references
  .ket/ket.db/       Dolt SQL database (if dolt is installed)

Example:
  ket init
  ket --home /tmp/myproject/.ket init")]
    Init,

    /// Store a file (or stdin) in CAS, return its BLAKE3 CID
    #[command(long_about = "\
Store content in the content-addressable store and return its CID.

The CID is a 64-character hex string (BLAKE3-256 hash). Identical content
always produces the same CID — deduplication is automatic.

Examples:
  ket put myfile.py              Store a file
  echo 'hello' | ket put -       Store from stdin
  ket --json put myfile.py       Get CID as JSON")]
    Put {
        /// File path to store, or '-' to read from stdin
        path: String,
    },

    /// Retrieve content by CID
    #[command(long_about = "\
Retrieve stored content by its CID.

Outputs raw bytes to stdout (or JSON with --json flag including size).

Examples:
  ket get abc123...def          Print content to stdout
  ket get abc123...def > out    Redirect to file
  ket --json get abc123...def   Get content + metadata as JSON")]
    Get {
        /// Content identifier (64-char hex BLAKE3 hash)
        cid: String,
    },

    /// Verify CID integrity (re-hash and compare)
    #[command(long_about = "\
Verify that stored content matches its CID by re-hashing.

Detects bit-rot or corruption. Exits with code 1 if corrupted.

Example:
  ket verify abc123...def")]
    Verify {
        /// Content identifier to verify
        cid: String,
    },

    /// DAG operations (create nodes, trace lineage, detect drift)
    #[command(long_about = "\
Merkle DAG operations for tracking provenance and lineage.

Nodes represent artifacts (memories, code, reasoning, tasks) linked by
parent edges. Each node points to content in CAS via output_cid.

Node kinds: memory, code, reasoning, task, cdom, score, context

Examples:
  ket dag create 'initial design' --kind reasoning --agent claude
  ket dag create 'revision' --kind code --agent codex --parent <cid>
  ket dag create 'verified' --parent <claim>:confirms --parent <evidence>:grounds
  ket dag create 'corrected claim' --parent <claim>:supersedes
  ket dag lineage <cid>            Walk the parent chain
  ket dag ls                       List all nodes
  ket dag show <cid>               Show node details")]
    Dag {
        #[command(subcommand)]
        action: DagAction,
    },

    /// Record content evaluations and emit warrant policies (ket.evaluation/v1)
    #[command(long_about = "\
Record epistemic content evaluation receipts separately from structural graph edges.

Evaluations are content-addressed CAS blobs wrapped in non-attacking score nodes.
Read-time warrant policies decide whether failures promote into structural defeats.

Examples:
  ket eval record --target <node_cid> --class mechanical --verifier cargo-test --verdict pass
  ket eval policy --preset mechanical")]
    Eval {
        #[command(subcommand)]
        action: EvalAction,
    },

    /// Execute raw SQL against the Dolt database
    #[command(long_about = "\
Execute a SQL query against the Dolt database (CSV output).

The database contains tables: dag_nodes, dag_edges, soft_links,
tasks, agents, scores, context_files, cdom_symbols.

Examples:
  ket sql 'SELECT * FROM dag_nodes LIMIT 5'
  ket sql 'SELECT kind, COUNT(*) FROM dag_nodes GROUP BY kind'")]
    Sql {
        /// SQL query to execute
        query: String,
    },

    /// Task lifecycle management (create, list, assign)
    #[command(long_about = "\
Manage tasks for multi-agent orchestration.

Tasks flow: pending -> assigned -> running -> done/failed.
Requires Dolt database.

Examples:
  ket task create 'Refactor auth module' --by human
  ket task ls
  ket task assign <id> claude")]
    Task {
        #[command(subcommand)]
        action: TaskAction,
    },

    /// Agent registry (register, list agent configs)
    #[command(long_about = "\
Manage the agent registry. Built-in presets: claude, codex, copilot.

Examples:
  ket agent register claude
  ket agent ls")]
    Agent {
        #[command(subcommand)]
        action: AgentAction,
    },

    /// Run a task by spawning an agent subprocess
    #[command(long_about = "\
Execute a task by spawning the assigned agent as a subprocess.

The agent's output is stored as a Reasoning DAG node.
Requires the agent CLI to be installed (e.g., 'claude' for Claude).

A run always ends in a recorded state: `done` with a result, or `failed`
with the phase and reason in the task's meta (`ket task show <id>`). That
includes a timeout and Ctrl-C/SIGTERM, which kill the agent first. A task
that is `running` or `done` is refused unless --force is given.

Examples:
  ket run <task-id> --agent claude --prompt 'Review this code'
  ket run <task-id> --agent codex
  ket run <task-id> --timeout 600
  ket run <task-id> --force          Reclaim a task left `running`")]
    Run {
        /// Task ID to run
        task_id: String,
        /// Agent to run as. Overrides the task's stored assignee; without it
        /// the assignee is used and an unassigned task is refused.
        #[arg(long)]
        agent: Option<String>,
        /// Extra instructions for the agent, appended after the task title
        /// (default: 'Complete the assigned task')
        #[arg(long)]
        prompt: Option<String>,
        /// Kill the agent and fail the task if it is still running after
        /// this many seconds (default: no limit)
        #[arg(long, value_name = "SECONDS")]
        timeout: Option<f64>,
        /// Run a task that is already `running` or `done`. Use it to reclaim
        /// a task whose run was killed before it could record an outcome.
        #[arg(long)]
        force: bool,
    },

    /// Parse source files with tree-sitter and index symbols
    #[command(long_about = "\
Scan source files using tree-sitter to extract symbols (functions, classes,
structs, methods, etc.) and index them in SQL for fast querying.

Supports Rust (.rs) and Python (.py) files. Directories are scanned
recursively, skipping .git, target, node_modules, __pycache__.

Scanned files are automatically tracked for drift detection.

Examples:
  ket scan src/main.rs          Scan a single file
  ket scan src/                 Scan a directory recursively
  ket --json scan .             JSON output with full symbol details")]
    Scan {
        /// File or directory to scan
        path: String,
    },

    /// Query code symbols by name (searches SQL index or a specific file)
    #[command(long_about = "\
Search for code symbols by name across the indexed codebase.

Without a file argument, searches the SQL symbol index (run 'ket scan' first).
With a file argument, parses the file directly with tree-sitter.

Examples:
  ket cdom UserProfile                    Search all indexed files
  ket cdom process_data src/main.py       Search specific file
  ket --json cdom 'Handler'               JSON output")]
    Cdom {
        /// Symbol name to search for (substring match)
        query: String,
        /// Specific file to search (optional — omit to search SQL index)
        path: Option<String>,
    },

    /// Show the append-only mutation log
    #[command(long_about = "\
Display recent entries from the append-only mutation log.

Every CAS put, DAG create, repair, and other mutations are logged
with timestamps for auditability.

Examples:
  ket log                Show last 20 entries
  ket log -n 50          Show last 50 entries
  ket --json log         JSON output")]
    Log {
        /// Number of entries to show
        #[arg(short, long, default_value = "20")]
        n: usize,
    },

    /// Run the MCP (Model Context Protocol) server on stdio
    #[command(long_about = "\
Start the MCP server on stdin/stdout using JSON-RPC over line-delimited JSON.

Exposes CAS, DAG, support-loss, labelling, scoring and task tools, including
ket_invalidated, ket_label and ket_consistent. Use MCP tools/list to
discover their current schemas.

Use with Claude or other MCP-capable agents:
  claude --mcp-config ket.json -p 'store a memory'

MCP config (ket.json):
  {\"mcpServers\": {\"ket\": {\"command\": \"ket\", \"args\": [\"mcp\"]}}}")]
    Mcp,

    /// Agent scoring — record scores, view profiles, route tasks
    #[command(long_about = "\
Score agent outputs across four dimensions and use scores for routing.

Dimensions: correctness, efficiency, style, completeness.
Sources: human review, auto (compile/test/lint), peer (cross-agent).

Examples:
  ket scores add <cid> --agent claude --dim correctness --value 0.9
  ket scores show <cid>              Show all scores for a node
  ket scores profile claude          Agent's average scores
  ket scores route correctness       Best agent for a dimension
  ket scores auto <cid> --agent claude --dir .   Run build/test/clippy")]
    Scores {
        #[command(subcommand)]
        action: ScoreAction,
    },

    /// WQS calibration — optimize traversal tier allocation
    #[command(long_about = "\
Run Lagrangian relaxation (WQS/Aliens trick) to optimally allocate compute
tiers across DAG nodes given budget constraints.

Calibration results are stored as DAG nodes with provenance.

Examples:
  ket calibrate run <root_cid> --max-cost 50
  ket calibrate inspect <result_cid>
  ket calibrate history <root_cid>")]
    Calibrate {
        #[command(subcommand)]
        action: CalibrateAction,
    },

    /// Rebuild SQL index from CAS (CAS is source of truth)
    #[command(long_about = "\
Reconcile the SQL database from the CAS store.

CAS is the source of truth. If SQL is out of sync (crash, partial write),
repair scans all CAS blobs, identifies valid DAG nodes, and syncs them
to SQL using idempotent INSERT IGNORE.

Examples:
  ket repair              Sync missing nodes to SQL
  ket repair --dry-run    Show what would be synced without writing")]
    Repair {
        /// Show what would be synced without actually writing
        #[arg(long)]
        dry_run: bool,
    },

    /// Audit the `dag_edges` projection against the CAS/DAG substrate
    #[command(long_about = "\
Verify the SQL projection matches what the CAS/DAG imply.

Re-derives every edge the sealed DagNodes carry and diffs against
`dag_edges`. Exit codes are the standard drift-check contract:
  0  clean — projection agrees with the substrate
  1  divergence found — projection is stale, orphaned, or wrong-kind
  2  environment error — no .ket / no Dolt / cannot read

Examples:
  ket verify-projection            Human-readable diff summary
  ket verify-projection --json     Machine-readable diff summary")]
    VerifyProjection,

    /// Heal the `dag_edges` projection by replaying the substrate
    #[command(long_about = "\
Rebuild the SQL projection from the sealed CAS/DAG.

Truncates `dag_edges` and re-inserts every edge derivable from the
DagNodes in CAS, inside one transaction. Idempotent — running it twice
leaves the projection bit-identical. After it returns, verify-projection
must be clean; if it isn't, the canonicalization itself is the bug.

Exit codes:
  0  ok — projection healed
  2  environment error — no .ket / no Dolt / write failed

Examples:
  ket rebuild-projection            Replay + report counts
  ket rebuild-projection --json     Machine-readable report")]
    RebuildProjection,

    /// Migrate a stale Dolt schema to the current binary's expected shape
    #[command(long_about = "\
Bring an older .ket Dolt database up to the current binary's expected schema.

Handles two drift cases:
  1. Entire tables missing (e.g. `calibrations` added in a later release)
  2. Individual columns missing from existing tables (e.g. `dag_nodes.schema_cid`)

Missing tables are created via the same DDL as `ket init` (idempotent).
Missing columns are added via `ALTER TABLE ADD COLUMN`. Only nullable columns
or columns with a DEFAULT are added automatically — unsafe NOT-NULL additions
require manual intervention.

Run this after upgrading the ket binary on an existing .ket store, especially
if `ket status` reports `table not found` or `Unknown column` errors. Does not
touch CAS blobs — pair with `ket repair` afterward to sync any DAG nodes that
failed to index under the old schema.

Examples:
  ket migrate              Plan and apply any needed schema migrations
  ket migrate --dry-run    Show the plan without writing")]
    Migrate {
        /// Show what would be migrated without actually writing
        #[arg(long)]
        dry_run: bool,
    },

    /// Show .ket health dashboard (CAS blobs, SQL stats, Dolt HEAD)
    #[command(long_about = "\
Display a health overview of the .ket directory.

Shows: CAS blob count, Dolt HEAD commit, DAG nodes/edges, tasks,
agents, scores, soft links, tracked files, CDOM symbols.

Example:
  ket status")]
    Status,

    /// Show Dolt commit history
    #[command(long_about = "\
Display Dolt version control history.

Dolt tracks every schema and data change with git-like commits.

Examples:
  ket history              Last 10 commits
  ket history -n 50        Last 50 commits")]
    History {
        /// Number of commits to show
        #[arg(short, long, default_value = "10")]
        n: usize,
    },

    /// Show Dolt diff (working changes or between commits)
    #[command(long_about = "\
Show differences in the Dolt database.

Without arguments, shows uncommitted changes (working set vs HEAD).
With commit hashes, shows diff between two points in history.

Examples:
  ket diff                 Working changes vs HEAD
  ket diff <from> <to>     Diff between two commits")]
    Diff {
        /// Starting commit hash
        from: Option<String>,
        /// Ending commit hash
        to: Option<String>,
    },

    /// Manage soft links between DAG nodes (for cycle-safe relations)
    #[command(long_about = "\
Soft links represent relationships that would create cycles in the DAG.

Unlike parent edges (which must be acyclic), soft links can point anywhere.
Useful for: supersedes, contradicts, related_to, refines, etc.

Examples:
  ket link create <from> <to> supersedes
  ket link create <from> <to> contradicts
  ket link ls <cid>")]
    Link {
        #[command(subcommand)]
        action: LinkAction,
    },

    /// Track files for bulk drift detection
    #[command(long_about = "\
Register files for automatic drift detection.

Tracked files have their BLAKE3 hash stored. When you run 'ket drift',
all tracked files are re-hashed and compared — any changes are flagged.

Files scanned with 'ket scan' are auto-tracked.

Examples:
  ket track add src/main.py --agent claude
  ket track ls
  ket track rm src/old.py")]
    Track {
        #[command(subcommand)]
        action: TrackAction,
    },

    /// Check all tracked files for drift (content changes since last hash)
    #[command(long_about = "\
Re-hash all tracked files and compare against stored CIDs.

Reports: OK (unchanged), DRIFTED (content changed), MISSING (file deleted).
Agents should run this before reasoning on context to detect stale state.

Exit codes follow the drift-check contract (same as verify-projection):
  0  clean — every tracked file matches its stored CID
  1  drift — at least one file drifted or is missing
  2  environment error — no .ket / no Dolt / cannot read

Examples:
  ket drift                Human-readable report
  ket drift && run-agent   Gate an agent on fresh context")]
    Drift,

    /// Garbage collect unreferenced CAS blobs
    #[command(long_about = "\
Find and optionally delete CAS blobs not referenced by any DAG node.

A blob is referenced if it's a DAG node, a node's output content, or
a node's parent. Everything else is an orphan (e.g., raw puts without
DAG nodes).

Default is dry run — use --delete to actually remove.

Examples:
  ket gc                   Dry run — show what would be deleted
  ket gc --delete          Actually delete orphan blobs")]
    Gc {
        /// Actually delete unreferenced blobs (default: dry run)
        #[arg(long)]
        delete: bool,
    },

    /// Export a DAG subgraph as a portable JSON bundle
    #[command(long_about = "\
Bundle a DAG node and all its ancestors into a self-contained JSON file.

The bundle includes serialized nodes and their content (base64-encoded),
so it can be imported into another ket instance without any shared state.

Examples:
  ket export <cid> -o reasoning.json    Export to file
  ket export <cid> > bundle.json        Export to stdout
  ket export <cid> | ket import -       Pipe between instances")]
    Export {
        /// Root node CID (this node + all ancestors are included)
        cid: String,
        /// Output file path (default: stdout)
        #[arg(short, long)]
        out: Option<String>,
    },

    /// Import a DAG bundle from another ket instance
    #[command(long_about = "\
Ingest a DAG bundle, storing all nodes and content in the local CAS.

Imported nodes are also synced to SQL if Dolt is available.
Deduplication is automatic — existing blobs are skipped.

Example:
  ket import reasoning.json")]
    Import {
        /// Path to the bundle JSON file
        path: String,
    },

    /// Create a merge node combining multiple parent lineages
    #[command(long_about = "\
Create a DAG node with multiple parents, synthesizing divergent branches.

Useful when two agents work independently and you want to create a
convergent node that captures both reasoning chains.

Examples:
  ket merge 'synthesis' --parents <cid1> <cid2> --agent human
  ket merge 'combined review' --parents <a> <b> <c> --kind reasoning")]
    Merge {
        /// Content for the merge node (use `--` before content starting with a dash)
        #[arg(
            required_unless_present = "content_file",
            conflicts_with = "content_file"
        )]
        content: Option<String>,
        /// Read the content from a file instead (`-` for stdin); avoids argv limits
        #[arg(long, value_name = "PATH")]
        content_file: Option<PathBuf>,
        /// Parent CIDs to merge (at least 2 required), each optionally <cid>[:<kind>]
        #[arg(long, required = true, num_args = 2..)]
        parents: Vec<String>,
        /// Node kind (memory, code, reasoning, task, cdom, score, context)
        #[arg(long, default_value = "reasoning")]
        kind: String,
        /// Agent name
        #[arg(long, default_value = "human")]
        agent: String,
        /// Edge kind for parents given without a suffix:
        /// grounds, derives (default), proposes, confirms, refutes, supersedes
        #[arg(long, default_value = "derives")]
        edge_kind: String,
        /// Schema CID that the output conforms to
        #[arg(long)]
        schema: Option<String>,
    },

    /// Show CAS store statistics (blob counts, sizes, breakdown)
    #[command(long_about = "\
Display detailed CAS store statistics.

Shows total blobs, byte size, and a breakdown into DAG nodes,
content blobs (referenced by nodes), and orphan blobs (unreferenced).

Example:
  ket cas-stats")]
    CasStats,

    /// Output the DAG as a graph: Graphviz DOT, Mermaid, or JSON
    #[command(
        alias = "dot",
        long_about = "\
Render the DAG for visualization.

Nodes are labelled with their short CID, kind, agent, and a one-line
preview of their content. Provenance edges are styled by epistemic kind
(grounds = bold, derives = plain, proposes = dashed, confirms = green,
refutes = red tee, supersedes = dotted). Soft links, when
Dolt is available, appear as dashed grey edges labelled with the relation.

Formats:
  dot       Graphviz — pipe to 'dot': ket graph | dot -Tsvg -o dag.svg
  mermaid   Renders natively in GitHub Markdown and on GitHub Pages
  json      {nodes, edges, soft_links} for any custom renderer

Examples:
  ket graph                            Full DAG as DOT ('ket dot' still works)
  ket graph --format mermaid           Paste into a ```mermaid fence
  ket graph --root <cid> --format json Subgraph from a node, as JSON"
    )]
    Graph {
        /// Scope output to this node and its ancestors
        #[arg(long)]
        root: Option<String>,
        /// Output format: dot, mermaid, json
        #[arg(long, default_value = "dot")]
        format: String,
    },

    /// Full-text search across all CAS content
    #[command(long_about = "\
Search for text across all content stored in CAS.

Case-insensitive substring search. Shows matching CIDs with context lines.
Useful for finding which memories or artifacts mention specific topics.

Examples:
  ket search 'authentication'
  ket search 'TODO' --limit 50
  ket --json search 'error handling'")]
    Search {
        /// Text to search for (case-insensitive substring match)
        query: String,
        /// Maximum number of matching blobs to return
        #[arg(short, long, default_value = "20")]
        limit: usize,
    },

    /// Named snapshots for bookmarking known-good DAG states
    #[command(long_about = "\
Create, list, and verify named snapshots of the DAG.

A snapshot records all current DAG node CIDs. Later, 'verify' re-checks
that all nodes and their content still exist and are uncorrupted.

Examples:
  ket snapshot create v1           Bookmark current state
  ket snapshot ls                  List all snapshots
  ket snapshot verify v1           Check integrity against snapshot")]
    Snapshot {
        #[command(subcommand)]
        action: SnapshotAction,
    },
}

#[derive(Subcommand)]
enum SnapshotAction {
    /// Create a named snapshot of the current DAG state
    Create {
        /// Snapshot name (e.g., v1, pre-refactor, baseline)
        name: String,
    },
    /// List all saved snapshots
    Ls,
    /// Verify all nodes in a snapshot still exist and are uncorrupted
    Verify {
        /// Snapshot name to verify against
        name: String,
    },
}

#[derive(Subcommand)]
enum DagAction {
    /// List all DAG nodes (summary view)
    Ls,
    /// Show full details of a specific node
    Show {
        /// Node CID (64-char hex)
        cid: String,
    },
    /// Create a new DAG node with content
    Create {
        /// Content string to store (becomes the node's output). Use `--` before
        /// content that starts with a dash, or --content-file for large content.
        #[arg(
            required_unless_present = "content_file",
            conflicts_with = "content_file"
        )]
        content: Option<String>,
        /// Read the content from a file instead (`-` for stdin); avoids argv limits
        #[arg(long, value_name = "PATH")]
        content_file: Option<PathBuf>,
        /// Node kind: memory, code, reasoning, task, cdom, score, context
        #[arg(long, default_value = "code")]
        kind: String,
        /// Agent that produced this (human, claude, codex, copilot)
        #[arg(long, default_value = "human")]
        agent: String,
        /// Parent node CID, optionally with its own edge kind: <cid>[:<kind>]. Repeatable.
        #[arg(long)]
        parent: Vec<String>,
        /// Edge kind for parents given without a suffix:
        /// grounds, derives (default), proposes, confirms, refutes, supersedes
        #[arg(long, default_value = "derives")]
        edge_kind: String,
        /// Schema CID that the output conforms to
        #[arg(long)]
        schema: Option<String>,
    },
    /// Complete logging/projection for a retained node without creating a new identity
    #[command(
        long_about = "Recover a node retained by an interrupted or partially failed create.

Use the CID from dag:create:intent, dag:create, or the partial-success output.
Validates retained CAS bytes and dependencies, then completes the missing SQL
projection. Existing conflicting SQL rows require `ket repair`. Repeating this
command preserves node identity. A plain `dag create` is always a new event."
    )]
    Recover {
        /// Retained node CID (64 lowercase hex characters)
        cid: String,
    },
    /// Trace the full ancestry of a node
    Lineage {
        /// Node CID to trace from
        cid: String,
    },
    /// Report support lost downstream when this node is treated as refuted
    Invalidated {
        /// Full node CID (64 lowercase hexadecimal characters)
        cid: String,
        /// Also use recorded refutations inside the downstream closure
        #[arg(long)]
        with_recorded_refutations: bool,
        /// Stop downstream discovery after this many nodes (seed always included)
        #[arg(long)]
        max_nodes: Option<usize>,
        /// Include nodes whose support remains intact
        #[arg(long)]
        include_intact: bool,
    },
    /// Label nodes in, out, contested or unknown from support and refutations
    Label {
        /// Node CIDs; the view is these nodes and all their ancestors
        cids: Vec<String>,
        /// Label every node in the store instead
        #[arg(long, conflicts_with = "cids")]
        all: bool,
        #[command(flatten)]
        policy: LabelPolicyArgs,
    },
    /// Report whether two views agree, and every node whose status differs
    Consistent {
        /// Root CIDs of the first view (repeatable)
        #[arg(long = "a", required = true)]
        a: Vec<String>,
        /// Root CIDs of the second view (repeatable)
        #[arg(long = "b", required = true)]
        b: Vec<String>,
        #[command(flatten)]
        policy: LabelPolicyArgs,
    },
    /// Two-axis audit: structural standing x epistemic warrant (ket.audit/v1)
    Audit {
        /// Node CIDs; the view is these nodes and all their ancestors
        cids: Vec<String>,
        /// Audit every non-evaluation node in the store instead
        #[arg(long, conflicts_with = "cids")]
        all: bool,
        /// Warrant policy: 'mechanical', 'model-consensus', a JSON file path, or a CAS CID
        #[arg(long, default_value = "mechanical")]
        policy: String,
        /// Optional second policy for offline policy-replay diff (ket.audit-diff/v1)
        #[arg(long = "compare-policy")]
        compare_policy: Option<String>,
        /// Optional support rule override ('all' or 'any')
        #[arg(long, value_parser = ["all", "any"])]
        support: Option<String>,
        /// Optional required context_cid override for freshness checking
        #[arg(long = "required-context")]
        required_context: Option<String>,
    },
    /// Check if a file has changed since a CID was recorded
    Drift {
        /// File path to check
        path: String,
        /// CID that was recorded when the file was last known-good
        cid: String,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum EvalAction {
    /// Record a ket.evaluation/v1 receipt in CAS + DAG
    Record {
        /// Target DAG node CID being evaluated
        #[arg(long)]
        target: String,
        /// Optional asserted target output_cid (defaults to the target node's output_cid)
        #[arg(long = "target-output")]
        target_output: Option<String>,
        /// Optional target parent edge in '<parent_cid>:<edge_kind>' form
        #[arg(long = "target-edge")]
        target_edge: Option<String>,
        /// Verifier privilege class: mechanical, human, or model (self-declared, not authenticated)
        #[arg(long = "class", value_parser = ["mechanical", "human", "model"])]
        verifier_class: String,
        /// Stable verifier identifier (e.g. 'cargo-test:ket-dag', 'claude-judge:v1')
        #[arg(long)]
        verifier: String,
        /// Optional CID pinning verifier code, rubric, or toolchain manifest
        #[arg(long = "verifier-version")]
        verifier_version: Option<String>,
        /// Optional CID pinning execution context/environment manifest
        #[arg(long)]
        context: Option<String>,
        /// Evaluation verdict: pass, fail, or inconclusive
        #[arg(long, value_parser = ["pass", "fail", "inconclusive"])]
        verdict: String,
        /// Evidence blob or DAG node CID(s) in CAS (repeatable)
        #[arg(long)]
        evidence: Vec<String>,
        /// Optional known-answer calibration blob CID in CAS
        #[arg(long)]
        calibration: Option<String>,
        /// Concise human-readable summary
        #[arg(long, default_value = "")]
        summary: String,
        /// Agent recording the evaluation node
        #[arg(long, default_value = "human")]
        agent: String,
    },
    /// Emit canonical ket.warrant-policy/v1 JSON (optionally store in CAS with --put)
    Policy {
        /// Base preset: mechanical or model-consensus
        #[arg(long, default_value = "mechanical", value_parser = ["mechanical", "model-consensus"])]
        preset: String,
        /// Support rule override: all or any
        #[arg(long, value_parser = ["all", "any"])]
        support: Option<String>,
        /// Required context_cid for freshness checking
        #[arg(long = "required-context")]
        required_context: Option<String>,
        /// Store the canonical policy bytes in CAS and include its CID
        #[arg(long)]
        put: bool,
    },
}

#[derive(Subcommand)]
enum TaskAction {
    /// Create a task
    Create {
        /// Task title
        title: String,
        /// Creator
        #[arg(long, default_value = "human")]
        by: String,
        /// Context node CID this task reasons over; a run's result parents to
        /// it, giving the result lineage
        #[arg(long)]
        context: Option<String>,
        /// Parent task id (for subtasks)
        #[arg(long)]
        parent: Option<String>,
    },
    /// List tasks
    Ls,
    /// Show task details
    Show {
        /// Task ID
        id: String,
    },
    /// Assign task to agent
    Assign {
        /// Task ID
        id: String,
        /// Agent name
        agent: String,
    },
}

#[derive(Subcommand)]
enum AgentAction {
    /// Register an agent
    Register {
        /// Agent name: a preset (claude, codex, copilot) or any name when
        /// --command is given
        name: String,
        /// Invocation command for a custom agent; the prompt is appended as
        /// the final argument and the task's context, if any, is written to
        /// its stdin. Overrides the preset for this name.
        #[arg(long)]
        command: Option<String>,
        /// Model identifier to record (optional)
        #[arg(long)]
        model: Option<String>,
    },
    /// List agents
    Ls,
}

#[derive(Subcommand)]
enum ScoreAction {
    /// Record a score for a DAG node
    Add {
        /// CID of the node being scored
        node_cid: String,
        /// Agent that produced the node's content
        #[arg(long)]
        agent: String,
        /// Who is recording this score (human, auto:compile, peer:claude)
        #[arg(long, default_value = "human")]
        scorer: String,
        /// Scoring dimension: correctness, efficiency, style, completeness
        #[arg(long)]
        dim: String,
        /// Score value between 0.0 (worst) and 1.0 (best)
        #[arg(long)]
        value: f64,
        /// Free-text evidence or justification
        #[arg(long, default_value = "")]
        evidence: String,
    },
    /// Show all scores recorded for a node
    Show {
        /// Node CID
        node_cid: String,
    },
    /// Show an agent's aggregated scoring profile (averages per dimension)
    Profile {
        /// Agent name (claude, codex, copilot, human)
        agent: String,
    },
    /// Find the best agent for a given dimension based on historical scores
    Route {
        /// Dimension to optimize for: correctness, efficiency, style, completeness
        dim: String,
    },
    /// Auto-score by running cargo build, test, and clippy
    #[command(long_about = "\
Automatically score a node by running build tools in the working directory.

Runs: cargo build (correctness), cargo test (completeness), cargo clippy (style).
Records scores and returns results.")]
    Auto {
        /// Node CID to score
        node_cid: String,
        /// Agent that produced the code
        #[arg(long)]
        agent: String,
        /// Working directory containing the Cargo project
        #[arg(long, default_value = ".")]
        dir: String,
    },
}

#[derive(Subcommand)]
enum CalibrateAction {
    /// Run WQS calibration on a DAG subtree
    Run {
        /// Root CID of the subtree to calibrate
        root: String,
        /// Maximum total compute cost
        #[arg(long, default_value = "50.0")]
        max_cost: f64,
        /// Maximum depth to explore
        #[arg(long, default_value = "20")]
        max_depth: u32,
        /// Maximum number of Tier 3 (Deep) calls
        #[arg(long, default_value = "5")]
        max_tier3: u32,
        /// Agent name
        #[arg(long, default_value = "claude")]
        agent: String,
    },
    /// Inspect a stored calibration result
    Inspect {
        /// CID of the calibration DAG node
        cid: String,
    },
    /// Show calibration history for a subtree root
    History {
        /// Root CID
        root: String,
    },
}

#[derive(Subcommand)]
enum LinkAction {
    /// Create a soft link between two nodes
    Create {
        /// Source node CID
        from: String,
        /// Target node CID
        to: String,
        /// Relation type (e.g., supersedes, related_to, contradicts, refines)
        relation: String,
    },
    /// List all soft links involving a node (both directions)
    Ls {
        /// Node CID to query
        cid: String,
    },
}

#[derive(Subcommand)]
enum TrackAction {
    /// Track a file for drift detection
    Add {
        /// File path to track
        path: String,
        /// Agent tracking this file
        #[arg(long, default_value = "human")]
        agent: String,
    },
    /// List tracked files
    Ls,
    /// Remove a file from tracking
    Rm {
        /// File path to untrack
        path: String,
    },
}

fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli) {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}

fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let base = ket_dir(&cli.home);

    match cli.command {
        Commands::Init => cmd_init(&base, cli.json),
        Commands::Put { path } => cmd_put(&base, &path, cli.json),
        Commands::Get { cid } => cmd_get(&base, &cid, cli.json),
        Commands::Verify { cid } => cmd_verify(&base, &cid, cli.json),
        Commands::Dag { action } => cmd_dag(&base, action, cli.json),
        Commands::Eval { action } => cmd_eval(&base, action, cli.json),
        Commands::Sql { query } => cmd_sql(&base, &query, cli.json),
        Commands::Task { action } => cmd_task(&base, action, cli.json),
        Commands::Agent { action } => cmd_agent(&base, action, cli.json),
        Commands::Run {
            task_id,
            agent,
            prompt,
            timeout,
            force,
        } => cmd_run(
            &base,
            &task_id,
            agent.as_deref(),
            prompt.as_deref(),
            timeout,
            force,
            cli.json,
        ),
        Commands::Scan { path } => cmd_scan(&base, &path, cli.json),
        Commands::Cdom { query, path } => cmd_cdom(&base, &query, path.as_deref(), cli.json),
        Commands::Log { n } => cmd_log(&base, n, cli.json),
        Commands::Mcp => cmd_mcp(&base),
        Commands::Scores { action } => cmd_scores(&base, action, cli.json),
        Commands::Calibrate { action } => cmd_calibrate(&base, action, cli.json),
        Commands::Repair { dry_run } => cmd_repair(&base, dry_run, cli.json),
        Commands::VerifyProjection => cmd_verify_projection(&base, cli.json),
        Commands::RebuildProjection => cmd_rebuild_projection(&base, cli.json),
        Commands::Migrate { dry_run } => cmd_migrate(&base, dry_run, cli.json),
        Commands::Status => cmd_status(&base, cli.json),
        Commands::History { n } => cmd_history(&base, n, cli.json),
        Commands::Diff { from, to } => cmd_diff(&base, from.as_deref(), to.as_deref(), cli.json),
        Commands::Link { action } => cmd_link(&base, action, cli.json),
        Commands::Track { action } => cmd_track(&base, action, cli.json),
        Commands::Drift => cmd_drift(&base, cli.json),
        Commands::Gc { delete } => cmd_gc(&base, delete, cli.json),
        Commands::Export { cid, out } => cmd_export(&base, &cid, out.as_deref(), cli.json),
        Commands::Import { path } => cmd_import(&base, &path, cli.json),
        Commands::Merge {
            content,
            content_file,
            parents,
            kind,
            agent,
            edge_kind,
            schema,
        } => cmd_merge(
            &base,
            &read_content(content, content_file)?,
            &parents,
            &kind,
            &agent,
            &edge_kind,
            schema.as_deref(),
            cli.json,
        ),
        Commands::CasStats => cmd_cas_stats(&base, cli.json),
        Commands::Graph { root, format } => cmd_graph(&base, root.as_deref(), &format),
        Commands::Search { query, limit } => cmd_search(&base, &query, limit, cli.json),
        Commands::Snapshot { action } => cmd_snapshot(&base, action, cli.json),
    }
}

/// Edge rows for the SQL projection, read from the sealed node — never from a
/// CLI flag — so the projection can only ever say what CAS says. This is the
/// single write path for `dag_edges.edge_kind`; verify-projection re-derives
/// the same rows via `parent_links()` and diffs.
fn projected_edges(node: &ket_dag::DagNode) -> Vec<(String, i32, &'static str)> {
    node.parent_links()
        .enumerate()
        .map(|(i, (p, k))| (p.as_str().to_string(), i as i32, k.as_str()))
        .collect()
}

fn edge_refs<'a>(edges: &'a [(String, i32, &'static str)]) -> Vec<(&'a str, i32, &'a str)> {
    edges.iter().map(|(p, i, k)| (p.as_str(), *i, *k)).collect()
}

fn parse_node_kind(kind: &str) -> Result<ket_dag::NodeKind, Box<dyn std::error::Error>> {
    Ok(match kind {
        "memory" => ket_dag::NodeKind::Memory,
        "code" => ket_dag::NodeKind::Code,
        "reasoning" => ket_dag::NodeKind::Reasoning,
        "task" => ket_dag::NodeKind::Task,
        "cdom" => ket_dag::NodeKind::Cdom,
        "score" => ket_dag::NodeKind::Score,
        "context" => ket_dag::NodeKind::Context,
        _ => return Err(format!("Unknown kind: {kind}").into()),
    })
}

/// The reading rules for `dag label` and `dag consistent`.
#[derive(clap::Args, Debug)]
struct LabelPolicyArgs {
    /// How much support a node needs: all of its grounds/derives parents
    /// (linked premises), or any one of them (alternatives; use this on
    /// citation graphs)
    #[arg(long, default_value = "all", value_parser = ["all", "any"])]
    support: String,
    /// Do not count refutations written by this agent (repeatable)
    #[arg(long = "ignore-attacks-by", value_name = "AGENT")]
    ignore_attacks_by: Vec<String>,
}

impl LabelPolicyArgs {
    fn policy(&self) -> ket_dag::label::Policy {
        ket_dag::label::Policy {
            support: ket_dag::label::SupportRule::parse(&self.support)
                .expect("clap restricts --support to known rules"),
            ignore_attacks_by: self.ignore_attacks_by.iter().cloned().collect(),
        }
    }
}

fn well_formed_cids(raw: &[String]) -> Result<Vec<ket_cas::Cid>, Box<dyn std::error::Error>> {
    raw.iter()
        .map(|c| {
            let cid = ket_cas::Cid::from(c.as_str());
            if cid.is_well_formed() {
                Ok(cid)
            } else {
                Err(format!("cid must be 64 lowercase hexadecimal characters: {c}").into())
            }
        })
        .collect()
}

fn parse_edge_kind(kind: &str) -> Result<ket_dag::EdgeKind, Box<dyn std::error::Error>> {
    ket_dag::EdgeKind::parse(kind).ok_or_else(|| {
        let known: Vec<&str> = ket_dag::EdgeKind::ALL.iter().map(|k| k.as_str()).collect();
        format!("Unknown edge kind: {kind} ({})", known.join(", ")).into()
    })
}

/// A parent reference that is about to be sealed into a node. Nodes are
/// immutable, so a malformed or dangling parent would be permanent: it must
/// be a well-formed CID that exists in this store.
fn resolve_parent(
    cas: &ket_cas::Store,
    raw: &str,
) -> Result<ket_cas::Cid, Box<dyn std::error::Error>> {
    let cid = ket_cas::Cid::from(raw);
    if !cid.is_well_formed() {
        return Err(
            format!("Malformed parent CID {raw:?} (expected 64 lowercase hex chars)").into(),
        );
    }
    if !cas.exists(&cid) {
        return Err(format!("Parent not found in store: {raw}").into());
    }
    // A parent is a node in the DAG, not any blob. Sealing a content/schema
    // blob as a parent produced a node whose `lineage` silently dead-ended.
    let bytes = cas.get(&cid)?;
    if ket_dag::DagNode::from_bytes(&bytes).is_err() {
        return Err(format!(
            "Parent {} is not a DAG node (it is a content blob)",
            &raw[..12.min(raw.len())]
        )
        .into());
    }
    Ok(cid)
}

/// A projection sync happens after the node is already sealed in CAS (the
/// source of truth). If Dolt rejects it, warn and point at `ket repair`
/// rather than failing the command and making the caller retry into a
/// duplicate — but never swallow it silently, which used to lose rows.
fn warn_if_projection_failed(result: Result<(), ket_sql::SqlError>) {
    if let Err(e) = result {
        eprintln!("warning: projection sync failed (run `ket repair`): {e}");
    }
}

/// Validate every direct CAS dependency before projecting an externally retained
/// node. In particular, schema/parent strings must be CIDs and timestamp must
/// be an RFC3339 value, never arbitrary text interpolated into SQL.
fn validate_retained_node(
    cas: &ket_cas::Store,
    node: &ket_dag::DagNode,
) -> Result<(), Box<dyn std::error::Error>> {
    chrono::DateTime::parse_from_rfc3339(&node.timestamp)?;
    if !node.parent_kinds.is_empty() && node.parent_kinds.len() != node.parents.len() {
        return Err("retained node parent kinds are misaligned".into());
    }
    let mut parents = std::collections::HashSet::new();
    for parent in &node.parents {
        if !parents.insert(parent.as_str()) {
            return Err("retained node has duplicate parents".into());
        }
        if !cas.verify(parent)? {
            return Err(format!("parent integrity check failed: {parent}").into());
        }
        resolve_parent(cas, parent.as_str())?;
    }
    for cid in std::iter::once(&node.output_cid).chain(node.schema_cid.iter()) {
        if !cas.verify(cid)? {
            return Err(format!("dependency integrity check failed: {cid}").into());
        }
    }
    Ok(())
}

/// Complete a CAS publication, preserving its identity even on partial failure.
/// This intentionally does not infer retry identity from equal content.
fn finish_retained_node(
    base: &PathBuf,
    cid: &ket_cas::Cid,
    node: &ket_dag::DagNode,
    event: &str,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut projection = "not_attempted";
    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        // Publication is already durable in CAS; record it before SQL can block.
        // A log error is partial success, never an unqualified successful create.
        log::append(&base.join("log"), event, cid.as_str())?;
        if !base.join("ket.db").exists() {
            projection = "not_configured";
            return Ok(());
        }
        projection = "failed";
        let db = open_db(base)?;
        let edges = projected_edges(node);
        db.sync_dag_node(
            cid.as_str(),
            &node.kind.to_string(),
            &node.agent,
            &node.timestamp,
            node.output_cid.as_str(),
            "",
            &edge_refs(&edges),
            node.schema_cid.as_ref().map(|s| s.as_str()),
        )?;
        // INSERT IGNORE can leave a conflicting row untouched. Check the exact
        // target row and incoming edges before claiming it is projected.
        let expected = ket_sql::NodeRow {
            cid: cid.as_str().to_string(),
            kind: node.kind.to_string(),
            agent: node.agent.clone(),
            created_at: node.timestamp.clone(),
            output_cid: node.output_cid.as_str().to_string(),
            schema_cid: node
                .schema_cid
                .as_ref()
                .map(|s| s.as_str())
                .unwrap_or("")
                .to_string(),
        };
        let rows: Vec<_> = db
            .dag_node_rows()?
            .into_iter()
            .filter(|r| r.cid == cid.as_str())
            .collect();
        let mut actual: Vec<_> = db
            .dag_edges()?
            .into_iter()
            .filter(|e| e.child_cid == cid.as_str())
            .map(|e| (e.parent_cid, e.ordinal, e.edge_kind))
            .collect();
        let mut expected_edges: Vec<_> = edges
            .iter()
            .map(|(p, i, k)| (p.clone(), i64::from(*i), k.to_string()))
            .collect();
        actual.sort();
        expected_edges.sort();
        if rows != vec![expected] || actual != expected_edges {
            return Err("retained node projection conflicts with CAS; run `ket repair`, then recover the same CID".into());
        }
        projection = "synced";
        Ok(())
    })();
    if json {
        let mut obj = serde_json::json!({
            "node_cid": cid.as_str(), "content_cid": node.output_cid.as_str(),
            "retained": true, "projection": projection,
            "status": if result.is_ok() { "complete" } else { "partial" },
            "recovery": { "command": "dag recover", "node_cid": cid.as_str() },
        });
        if let Some(ref schema) = node.schema_cid {
            obj["schema_cid"] = serde_json::json!(schema);
        }
        if let Err(ref e) = result {
            obj["error"] = serde_json::json!(e.to_string());
        }
        println!("{}", serde_json::to_string_pretty(&obj)?);
    } else {
        println!("Node CID:    {cid}");
        println!("Content CID: {}", node.output_cid);
        println!("Projection:  {projection}");
        if let Some(ref schema) = node.schema_cid {
            println!("Schema CID:  {schema}");
        }
    }
    result.map_err(|e| {
        format!(
            "node {cid} is retained in CAS; logging/projection incomplete: {e}. \
         Do not retry dag create; use ket --home <same-store> dag recover {cid}"
        )
        .into()
    })
}

/// Parse `--parent <cid>[:<kind>]`. A parent without a suffix takes `default`.
/// CIDs are hex, so the colon is unambiguous.
fn parse_parent_link(
    cas: &ket_cas::Store,
    spec: &str,
    default: ket_dag::EdgeKind,
) -> Result<(ket_cas::Cid, ket_dag::EdgeKind), Box<dyn std::error::Error>> {
    match spec.split_once(':') {
        Some((cid, kind)) => Ok((resolve_parent(cas, cid)?, parse_edge_kind(kind)?)),
        None => Ok((resolve_parent(cas, spec)?, default)),
    }
}

/// Node content from the positional argument or `--content-file` (`-` = stdin).
fn read_content(
    content: Option<String>,
    file: Option<PathBuf>,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    match (content, file) {
        (Some(c), _) => Ok(c.into_bytes()),
        (None, Some(p)) if p.as_os_str() == "-" => {
            let mut buf = Vec::new();
            std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf)?;
            Ok(buf)
        }
        (None, Some(p)) => Ok(fs::read(&p).map_err(|e| format!("read {}: {e}", p.display()))?),
        (None, None) => Err("content required".into()),
    }
}

/// Record an event that has already happened. The write it describes is
/// sealed by the time this runs, so a log failure is reported, not turned
/// into a failed command that would leave the caller believing nothing was
/// written (and retrying into a duplicate node).
fn log_event(log_path: &Path, event: &str, detail: &str) {
    if let Err(e) = log::append(log_path, event, detail) {
        eprintln!("warning: {event} succeeded but the log append failed: {e}");
    }
}

fn cmd_init(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    if base.exists() {
        return Err(format!("{} already exists", base.display()).into());
    }

    fs::create_dir_all(base)?;

    // Create CAS directory
    let cas_dir = base.join("cas");
    ket_cas::Store::init(&cas_dir)?;

    // Create empty log and manifest
    fs::write(base.join("log"), "")?;
    fs::write(base.join("manifest"), "")?;

    // Create config.yaml
    let config = serde_json::json!({
        "agents": {
            "claude": {
                "cli_command": "claude -p --output-format json",
                "mcp_capable": true,
                "model": "claude-sonnet-4-5-20250929"
            }
        }
    });
    fs::write(
        base.join("config.yaml"),
        serde_json::to_string_pretty(&config)?,
    )?;

    // Try to init Dolt DB
    let db_path = base.join("ket.db");
    let dolt_result = ket_sql::DoltDb::init(&db_path);

    if json {
        let dolt_ok = dolt_result.is_ok();
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "initialized": true,
                "path": base.display().to_string(),
                "cas": cas_dir.display().to_string(),
                "dolt": dolt_ok,
            }))?
        );
    } else {
        println!("Initialized ket at {}", base.display());
        println!("  CAS store: {}", cas_dir.display());
        match dolt_result {
            Ok(_) => println!("  Dolt DB:   {}", db_path.display()),
            Err(e) => println!("  Dolt DB:   skipped ({e})"),
        }
    }

    // Log the init event
    let log_path = base.join("log");
    log_event(&log_path, "init", &base.display().to_string());

    Ok(())
}

fn cmd_put(base: &PathBuf, path: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;

    let cid = if path == "-" {
        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut std::io::stdin(), &mut data)?;
        cas.put(&data)?
    } else {
        cas.put_file(std::path::Path::new(path))?
    };

    // Log the put
    let log_path = base.join("log");
    log_event(&log_path, "put", &format!("{path} -> {cid}"));

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "cid": cid.as_str(),
                "path": path,
            }))?
        );
    } else {
        println!("{cid}");
    }

    Ok(())
}

fn cmd_get(base: &PathBuf, cid: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let data = cas.get(&ket_cas::Cid::from(cid))?;

    if json {
        let content = String::from_utf8_lossy(&data).into_owned();
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "cid": cid,
                "content": content,
                "size": data.len(),
            }))?
        );
    } else {
        std::io::Write::write_all(&mut std::io::stdout(), &data)?;
    }

    Ok(())
}

fn cmd_verify(base: &PathBuf, cid: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let valid = cas.verify(&ket_cas::Cid::from(cid))?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "cid": cid,
                "valid": valid,
            }))?
        );
    } else if valid {
        println!("OK: {cid}");
    } else {
        println!("CORRUPTED: {cid}");
        std::process::exit(1);
    }

    Ok(())
}

fn cmd_dag(
    base: &PathBuf,
    action: DagAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    match action {
        DagAction::Ls => {
            // List all CIDs in CAS that are valid DAG nodes
            let cids = cas.list()?;
            let mut nodes = Vec::new();
            for cid in &cids {
                if let Ok(node) = dag.get_node(cid) {
                    nodes.push((cid.clone(), node));
                }
            }

            if json {
                let items: Vec<serde_json::Value> = nodes
                    .iter()
                    .map(|(cid, node)| {
                        let mut obj = serde_json::json!({
                            "cid": cid.as_str(),
                            "kind": node.kind.to_string(),
                            "agent": node.agent,
                            "timestamp": node.timestamp,
                            "output_cid": node.output_cid.as_str(),
                            "parents": node.parents.len(),
                        });
                        if let Some(ref s) = node.schema_cid {
                            obj["schema_cid"] = serde_json::json!(s.as_str());
                        }
                        obj
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&items)?);
            } else if nodes.is_empty() {
                println!("No DAG nodes.");
            } else {
                for (cid, node) in &nodes {
                    let schema_suffix = if let Some(ref s) = node.schema_cid {
                        format!("  schema:{}", &s.as_str()[..12])
                    } else {
                        String::new()
                    };
                    println!(
                        "{}  {}  {}  {}  parents:{}{}",
                        &cid.as_str()[..12],
                        node.kind,
                        node.agent,
                        &node.timestamp[..19],
                        node.parents.len(),
                        schema_suffix
                    );
                }
            }
        }
        DagAction::Show { cid } => {
            let node = dag.get_node(&ket_cas::Cid::from(cid.as_str()))?;
            if json {
                println!("{}", serde_json::to_string_pretty(&node)?);
            } else {
                println!("CID:        {cid}");
                println!("Kind:       {}", node.kind);
                println!("Agent:      {}", node.agent);
                println!("Timestamp:  {}", node.timestamp);
                println!("Output CID: {}", node.output_cid);
                println!("Parents:    {}", node.parents.len());
                for (i, (p, k)) in node.parent_links().enumerate() {
                    println!("  [{i}] {p}  ({k})");
                }
                if let Some(ref s) = node.schema_cid {
                    println!("Schema:     {s}");
                }
                if !node.meta.is_empty() {
                    println!("Meta:");
                    for (k, v) in &node.meta {
                        println!("  {k}: {v}");
                    }
                }
            }
        }
        DagAction::Create {
            content,
            content_file,
            kind,
            agent,
            parent,
            edge_kind,
            schema,
        } => {
            let node_kind = parse_node_kind(&kind)?;
            let edge = parse_edge_kind(&edge_kind)?;
            let content = read_content(content, content_file)?;

            // The edge kind is part of the node's identity (sealed in CAS),
            // not a projection-side annotation. `new_typed` canonicalizes:
            // all-`derives` is byte-identical to the untyped form.
            let parent_links: Vec<(ket_cas::Cid, ket_dag::EdgeKind)> = parent
                .iter()
                .map(|p| parse_parent_link(&cas, p, edge))
                .collect::<Result<_, _>>()?;
            let content_cid = cas.put(&content)?;
            let mut node =
                ket_dag::DagNode::new_typed(node_kind, parent_links, content_cid.clone(), &agent);
            if let Some(ref s) = schema {
                node = node.with_schema(ket_cas::Cid::from(s.as_str()));
            }
            validate_retained_node(&cas, &node)?;
            let bytes = node.to_bytes()?;
            let node_cid = ket_cas::hash_bytes(&bytes);
            // Intent is an attempted publication, not proof that CAS was written.
            // Append strictly before publishing the timestamped identity so even
            // an immediate crash after CAS can be reconciled by its exact CID.
            log::append(&base.join("log"), "dag:create:intent", node_cid.as_str())?;
            cas.put(&bytes)?;
            finish_retained_node(base, &node_cid, &node, "dag:create", json)?;
        }
        DagAction::Recover { cid } => {
            let cid = ket_cas::Cid::from(cid);
            if !cas.verify(&cid)? {
                return Err(format!("retained node integrity check failed: {cid}").into());
            }
            let node = dag.get_node(&cid)?;
            validate_retained_node(&cas, &node)?;
            finish_retained_node(base, &cid, &node, "dag:recover", json)?;
        }
        DagAction::Lineage { cid } => {
            let start = ket_cas::Cid::from(cid.as_str());
            let report = dag.lineage_report(&start, None)?;
            // A start CID that is absent (or is raw content) has no lineage
            // to show; saying "none found" and exiting 0 would read as an
            // answer about a node that was never looked at.
            if report.entries.is_empty() {
                let why = if report.missing.contains(&start) {
                    "not in the store"
                } else {
                    "not a DAG node"
                };
                return Err(format!("no lineage: {cid} is {why}").into());
            }
            let absent = |c: &ket_cas::Cid| report.missing.contains(c);
            if json {
                // Still one array of nodes. What the walk could not follow is
                // reported on the node that references it (`missing_parents`),
                // so an incomplete chain never looks like a complete one.
                let items: Vec<serde_json::Value> = report
                    .entries
                    .iter()
                    .map(|e| {
                        let (parents, kinds): (Vec<&str>, Vec<&str>) = e
                            .node
                            .parent_links()
                            .map(|(p, k)| (p.as_str(), k.as_str()))
                            .unzip();
                        let missing: Vec<&str> = e
                            .node
                            .parents
                            .iter()
                            .filter(|p| absent(p))
                            .map(|p| p.as_str())
                            .collect();
                        let mut obj = serde_json::json!({
                            "cid": e.cid.as_str(),
                            "kind": e.node.kind.to_string(),
                            "agent": e.node.agent,
                            "timestamp": e.node.timestamp,
                            "depth": e.depth,
                            "parents": parents,
                            "parent_kinds": kinds,
                            "missing_parents": missing,
                        });
                        if let Some(sat) = e.node.saturation() {
                            obj["saturation"] = serde_json::json!(sat);
                        }
                        obj
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&items)?);
            } else {
                // Indent by distance from the start node, not by position in
                // the breadth-first output: sibling parents sit at the same
                // level instead of reading as a parent/grandparent chain.
                for e in &report.entries {
                    let indent = "  ".repeat(e.depth as usize);
                    let sat = e
                        .node
                        .saturation()
                        .map(|s| format!("  saturation:{s}"))
                        .unwrap_or_default();
                    println!(
                        "{indent}{}  {}  {}{sat}",
                        &e.cid.as_str()[..12],
                        e.node.kind,
                        e.node.agent
                    );
                    for (p, k) in e.node.parent_links().filter(|(p, _)| absent(p)) {
                        println!(
                            "{indent}  {}  MISSING ({k} parent, not in this store)",
                            p.as_str().get(..12).unwrap_or(p.as_str())
                        );
                    }
                }
                if !report.missing.is_empty() {
                    println!(
                        "INCOMPLETE: {} ancestor(s) not in this store:",
                        report.missing.len()
                    );
                    for m in &report.missing {
                        println!("  {m}");
                    }
                }
            }
        }
        DagAction::Invalidated {
            cid,
            with_recorded_refutations,
            max_nodes,
            include_intact,
        } => {
            use ket_dag::propagate::{invalidated, CasChildIndex, PropagateOptions, SeedScope};
            if !ket_cas::Cid::from(cid.as_str()).is_well_formed() {
                return Err("cid must be 64 lowercase hexadecimal characters".into());
            }
            // Scan authoritative CAS, so an incomplete SQL projection cannot
            // silently omit downstream papers or resolution evidence.
            let index = CasChildIndex::build(&cas)?;
            let options = PropagateOptions {
                scope: if with_recorded_refutations {
                    SeedScope::WithRecordedRefutations
                } else {
                    SeedScope::SeedOnly
                },
                max_nodes,
                include_intact,
            };
            let report = invalidated(&dag, &index, &ket_cas::Cid::from(cid.as_str()), &options)?;
            // A single versioned representation keeps CLI, MCP and reports
            // interoperable; --json is accepted as for other DAG commands.
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        DagAction::Label { cids, all, policy } => {
            let policy = policy.policy();
            let report = if all {
                ket_dag::label::label_store(&dag, &policy)?
            } else {
                if cids.is_empty() {
                    return Err("give at least one node CID, or --all".into());
                }
                ket_dag::label::label(&dag, &well_formed_cids(&cids)?, &policy)?
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        DagAction::Consistent { a, b, policy } => {
            let report = ket_dag::label::consistency(
                &dag,
                &well_formed_cids(&a)?,
                &well_formed_cids(&b)?,
                &policy.policy(),
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        DagAction::Audit {
            cids,
            all,
            policy,
            compare_policy,
            support,
            required_context,
        } => {
            let mut pol = load_warrant_policy(&cas, &policy)?;
            apply_warrant_overrides(&mut pol, support.as_deref(), required_context.as_deref())?;
            let report = if all {
                ket_dag::eval::audit_store(&dag, &pol)?
            } else {
                if cids.is_empty() {
                    return Err("give at least one node CID, or --all".into());
                }
                ket_dag::eval::audit(&dag, &well_formed_cids(&cids)?, &pol)?
            };

            if let Some(cmp_spec) = compare_policy {
                let mut pol_b = load_warrant_policy(&cas, &cmp_spec)?;
                apply_warrant_overrides(
                    &mut pol_b,
                    support.as_deref(),
                    required_context.as_deref(),
                )?;
                let report_b = if all {
                    ket_dag::eval::audit_store(&dag, &pol_b)?
                } else {
                    ket_dag::eval::audit(&dag, &well_formed_cids(&cids)?, &pol_b)?
                };
                let diff = ket_dag::eval::diff_audits(&report, &report_b);
                if json {
                    println!("{}", serde_json::to_string_pretty(&diff)?);
                } else {
                    print_audit_diff(&diff);
                }
            } else if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_audit_report(&report);
            }
        }
        DagAction::Drift { path, cid } => {
            let drifted = dag.check_drift(
                std::path::Path::new(&path),
                &ket_cas::Cid::from(cid.as_str()),
            )?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "path": path,
                        "expected_cid": cid,
                        "drifted": drifted,
                    }))?
                );
            } else if drifted {
                println!("DRIFTED: {path} has changed since CID {}", &cid[..12]);
                std::process::exit(1);
            } else {
                println!("OK: {path} matches CID {}", &cid[..12]);
            }
        }
    }

    Ok(())
}

fn load_warrant_policy(
    cas: &ket_cas::Store,
    spec: &str,
) -> Result<ket_dag::eval::WarrantPolicy, Box<dyn std::error::Error>> {
    match spec {
        "mechanical" => Ok(ket_dag::eval::WarrantPolicy::default_mechanical()),
        "model-consensus" => Ok(ket_dag::eval::WarrantPolicy::model_consensus()),
        other => {
            let path = std::path::Path::new(other);
            if path.exists() {
                let bytes = std::fs::read(path)?;
                return Ok(ket_dag::eval::WarrantPolicy::from_bytes(&bytes)?);
            }
            let cid = ket_cas::Cid::from(other);
            if cid.is_well_formed() && cas.exists(&cid) {
                let bytes = cas.get(&cid)?;
                return Ok(ket_dag::eval::WarrantPolicy::from_bytes(&bytes)?);
            }
            Err(format!(
                "unknown warrant policy {other:?}: expected 'mechanical', 'model-consensus', a JSON file path, or a CAS CID"
            )
            .into())
        }
    }
}

fn apply_warrant_overrides(
    policy: &mut ket_dag::eval::WarrantPolicy,
    support: Option<&str>,
    required_context: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(s) = support {
        policy.label_policy.support = ket_dag::label::SupportRule::parse(s)
            .ok_or_else(|| format!("unknown support rule: {s}"))?;
    }
    if let Some(ctx) = required_context {
        let cid = ket_cas::Cid::from(ctx);
        if !cid.is_well_formed() {
            return Err(
                format!("required-context must be 64 lowercase hex characters: {ctx}").into(),
            );
        }
        policy.required_context_cid = Some(ctx.to_string());
    }
    Ok(())
}

fn print_audit_report(report: &ket_dag::eval::AuditReport) {
    println!(
        "Audit ({}) policy={} complete={}",
        report.scope,
        &report.policy.cid[..12],
        report.complete
    );
    println!(
        "Summary: standing_verified={} standing_model_only={} standing_unverified={} invalidated={} contested={} unknown={}",
        report.counts.standing_verified,
        report.counts.standing_model_only,
        report.counts.standing_unverified,
        report.counts.invalidated,
        report.counts.contested,
        report.counts.unknown
    );
    println!(
        "{:<14} {:<10} {:<20} {:<12} {:<10} PROMOTED",
        "NODE", "STANDING", "WARRANT", "AGENT", "EVALS"
    );
    for n in &report.nodes {
        let standing = serde_json::to_string(&n.standing)
            .unwrap_or_default()
            .trim_matches('"')
            .to_string();
        let promoted = if n.promoted_failures.is_empty() {
            "-".to_string()
        } else {
            n.promoted_failures
                .iter()
                .map(|c| c[..12.min(c.len())].to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        println!(
            "{:<14} {:<10} {:<20} {:<12} {:<10} {}",
            &n.cid[..12.min(n.cid.len())],
            standing,
            n.warrant.as_str(),
            n.agent,
            n.evaluations.len(),
            promoted
        );
    }
}

fn print_audit_diff(diff: &ket_dag::eval::AuditDiff) {
    println!(
        "Policy replay diff: {} -> {} ({} of {} nodes changed)",
        &diff.policy_a.cid[..12],
        &diff.policy_b.cid[..12],
        diff.changed_count,
        diff.total_compared
    );
    for c in &diff.changes {
        let fmt_s = |s: Option<ket_dag::label::Label>| {
            s.map(|v| {
                serde_json::to_string(&v)
                    .unwrap_or_default()
                    .trim_matches('"')
                    .to_string()
            })
            .unwrap_or_else(|| "-".to_string())
        };
        let fmt_w = |w: Option<ket_dag::eval::Warrant>| {
            w.map(|v| v.as_str().to_string())
                .unwrap_or_else(|| "-".to_string())
        };
        println!(
            "  {}  standing: {} -> {}  |  warrant: {} -> {}",
            &c.cid[..12.min(c.cid.len())],
            fmt_s(c.before_standing),
            fmt_s(c.after_standing),
            fmt_w(c.before_warrant),
            fmt_w(c.after_warrant)
        );
    }
}

fn cmd_eval(
    base: &PathBuf,
    action: EvalAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    match action {
        EvalAction::Record {
            target,
            target_output,
            target_edge,
            verifier_class,
            verifier,
            verifier_version,
            context,
            verdict,
            evidence,
            calibration,
            summary,
            agent,
        } => {
            let cas = open_cas(base)?;
            let dag = ket_dag::Dag::new(&cas);

            let target_cid = ket_cas::Cid::from(target.as_str());
            if !target_cid.is_well_formed() {
                return Err(format!("Malformed target CID: {target}").into());
            }
            let target_node = dag.get_node(&target_cid)?;
            let resolved_output =
                target_output.unwrap_or_else(|| target_node.output_cid.as_str().to_string());

            let parsed_edge = match target_edge {
                Some(spec) => {
                    let (parent_raw, kind_raw) = spec.split_once(':').ok_or_else(|| {
                        format!("--target-edge must be '<parent_cid>:<edge_kind>', got {spec:?}")
                    })?;
                    Some(ket_dag::eval::TargetEdge {
                        parent_cid: parent_raw.to_string(),
                        kind: parse_edge_kind(kind_raw)?,
                    })
                }
                None => None,
            };

            let class = ket_dag::eval::VerifierClass::parse(&verifier_class)
                .ok_or_else(|| format!("Unknown verifier class: {verifier_class}"))?;
            let verdict_val = ket_dag::eval::Verdict::parse(&verdict)
                .ok_or_else(|| format!("Unknown verdict: {verdict}"))?;

            let mut eval = ket_dag::eval::Evaluation::new(
                target,
                resolved_output,
                class,
                verifier,
                verdict_val,
                evidence,
                summary,
            );
            eval.target_edge = parsed_edge;
            eval.verifier_version_cid = verifier_version;
            eval.context_cid = context;
            eval.calibration_cid = calibration;

            let recorded = ket_dag::eval::record_evaluation(&dag, &eval, &agent)?;

            // Project to SQL from the sealed node, like every other DAG
            // writer: an evaluation wrapper is a DAG node, and one the
            // projection does not know leaves `verify-projection` divergent.
            if let Ok(db) = open_db(base) {
                let node_cid = ket_cas::Cid::from(recorded.node_cid.as_str());
                let node = dag.get_node(&node_cid)?;
                let edges = projected_edges(&node);
                warn_if_projection_failed(db.sync_dag_node(
                    node_cid.as_str(),
                    &node.kind.to_string(),
                    &node.agent,
                    &node.timestamp,
                    node.output_cid.as_str(),
                    "",
                    &edge_refs(&edges),
                    node.schema_cid.as_ref().map(|c| c.as_str()),
                ));
            }

            log_event(
                &base.join("log"),
                "eval:record",
                &format!(
                    "node={} eval={} target={} class={} verdict={} agent={}",
                    &recorded.node_cid[..12],
                    &recorded.eval_cid[..12],
                    &eval.target_node_cid[..12],
                    eval.verifier_class,
                    eval.verdict,
                    agent
                ),
            );

            if json {
                println!("{}", serde_json::to_string_pretty(&recorded)?);
            } else {
                println!(
                    "Recorded evaluation node {} (receipt {})",
                    recorded.node_cid, recorded.eval_cid
                );
            }
        }
        EvalAction::Policy {
            preset,
            support,
            required_context,
            put,
        } => {
            let mut pol = match preset.as_str() {
                "mechanical" => ket_dag::eval::WarrantPolicy::default_mechanical(),
                "model-consensus" => ket_dag::eval::WarrantPolicy::model_consensus(),
                other => return Err(format!("Unknown preset: {other}").into()),
            };
            apply_warrant_overrides(&mut pol, support.as_deref(), required_context.as_deref())?;
            let bytes = pol.to_bytes()?;
            let cid = if put {
                let cas = open_cas(base)?;
                cas.put(&bytes)?
            } else {
                pol.cid()?
            };
            if json || !put {
                if put {
                    let val: serde_json::Value = serde_json::from_slice(&bytes)?;
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "cid": cid.as_str(),
                            "policy": val,
                        }))?
                    );
                } else {
                    println!("{}", String::from_utf8(bytes)?);
                }
            } else {
                println!("{}", cid.as_str());
            }
        }
    }
    Ok(())
}

fn cmd_sql(base: &PathBuf, query: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;
    let result = db.query(query)?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "query": query,
                "result": result.trim(),
            }))?
        );
    } else {
        print!("{result}");
    }

    Ok(())
}

fn cmd_task(
    base: &PathBuf,
    action: TaskAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base)?;
    let orch = ket_agent::Orchestrator::new(&cas, &db);

    match action {
        TaskAction::Create {
            title,
            by,
            context,
            parent,
        } => {
            let context_cid = context.as_ref().map(|c| ket_cas::Cid::from(c.as_str()));
            let id = orch.create_task(&title, &by, parent.as_deref(), context_cid.as_ref())?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "id": id,
                        "title": title,
                        "status": "pending",
                    }))?
                );
            } else {
                println!("Created task: {id}");
            }
        }
        TaskAction::Ls => {
            let result = orch.list_tasks()?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "tasks": result.trim(),
                    }))?
                );
            } else {
                print!("{result}");
            }
        }
        TaskAction::Show { id } => {
            let result = db.query(&format!("SELECT * FROM tasks WHERE id = '{id}'"))?;
            print!("{result}");
        }
        TaskAction::Assign { id, agent } => {
            orch.assign_task(&id, &agent)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "id": id,
                        "assigned_to": agent,
                    }))?
                );
            } else {
                println!("Assigned task {id} to {agent}");
            }
        }
    }

    Ok(())
}

fn cmd_agent(
    base: &PathBuf,
    action: AgentAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base)?;
    let orch = ket_agent::Orchestrator::new(&cas, &db);

    match action {
        AgentAction::Register {
            name,
            command,
            model,
        } => {
            let config = match (command, name.as_str()) {
                // An explicit command registers any named agent.
                (Some(cli_command), _) => ket_agent::AgentConfig {
                    name: name.clone(),
                    cli_command,
                    mcp_capable: false,
                    capabilities: vec![],
                    model,
                },
                (None, "claude") => ket_agent::AgentConfig::claude(),
                (None, "codex") => ket_agent::AgentConfig::codex(),
                (None, "copilot") => ket_agent::AgentConfig::copilot(),
                (None, _) => {
                    return Err(format!(
                        "Unknown agent preset: {name}. Use claude/codex/copilot, or pass --command"
                    )
                    .into());
                }
            };
            orch.register_agent(&config)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&config)?);
            } else {
                println!("Registered agent: {name}");
            }
        }
        AgentAction::Ls => {
            let result = orch.list_agents()?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "agents": result.trim(),
                    }))?
                );
            } else {
                print!("{result}");
            }
        }
    }

    Ok(())
}

fn cmd_run(
    base: &PathBuf,
    task_id: &str,
    agent: Option<&str>,
    prompt: Option<&str>,
    timeout: Option<f64>,
    force: bool,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let timeout = match timeout {
        None => None,
        Some(secs) => Some(
            std::time::Duration::try_from_secs_f64(secs)
                .ok()
                .filter(|d| !d.is_zero())
                .ok_or_else(|| {
                    format!("--timeout must be a positive number of seconds, got {secs}")
                })?,
        ),
    };
    let cas = open_cas(base)?;
    let db = open_db(base)?;
    let orch = ket_agent::Orchestrator::new(&cas, &db);

    // The task content: its title and the context it was created against are
    // part of the invocation, not something inferred from lineage afterwards.
    // Looked up first, so an unknown id is "not found" whatever else is
    // missing (a mistyped id with no --agent used to read "not assigned").
    let title = db
        .task_title(task_id)?
        .ok_or_else(|| format!("task {task_id} not found"))?;

    // The agent: an explicit --agent is an override; otherwise the task's
    // stored assignee runs it, and a task nobody was assigned to is refused
    // rather than routed to a default (#20).
    let assignee = db.task_assignee(task_id)?;
    let (agent, agent_source) = match agent {
        // Naming the assignee is not an override of it.
        Some(a) if assignee.as_deref() == Some(a) => (a.to_string(), "assigned"),
        Some(a) => (a.to_string(), "override"),
        None => match assignee {
            Some(a) => (a, "assigned"),
            None => {
                return Err(format!(
                    "task {task_id} is not assigned to any agent; `ket task assign {task_id} <agent>` first, or pass --agent"
                )
                .into())
            }
        },
    };

    // The context's bytes (a DAG node's content or a plain blob) are
    // resolved inside `run_task`, after it has checked the task, the agent
    // and the program: a context that cannot be read fails the task with the
    // reason recorded, but only for a run that would otherwise go ahead.
    let instructions = prompt.unwrap_or("Complete the assigned task");
    let prompt = format!("Task {task_id}: {title}\n\n{instructions}");

    let rt = tokio::runtime::Runtime::new()?;
    let opts = ket_agent::RunOptions { timeout, force };
    let result_cid = rt.block_on(orch.run_task(task_id, &prompt, &agent, &opts))?;

    // Log the run, naming the agent that actually ran and how it was chosen
    let log_path = base.join("log");
    log_event(
        &log_path,
        "run",
        &format!("{task_id} -> {result_cid} (agent {agent}, {agent_source})"),
    );

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "task_id": task_id,
                "agent": agent,
                "agent_source": agent_source,
                "result_cid": result_cid.as_str(),
            }))?
        );
    } else {
        println!("Result CID: {result_cid}");
    }

    Ok(())
}

fn cmd_scan(base: &PathBuf, path: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base).ok(); // SQL index is optional
    let file_path = std::path::Path::new(path);

    let mut snapshots = Vec::new();
    if file_path.is_dir() {
        scan_dir(file_path, &cas, &mut snapshots)?;
    } else {
        match ket_cdom::scan_file(file_path, &cas) {
            Ok(snapshot) => snapshots.push(snapshot),
            Err(e) => return Err(format!("{}: {e}", file_path.display()).into()),
        }
    }

    // Write to SQL symbol index if available
    let mut indexed = 0usize;
    if let Some(ref db) = db {
        for snap in &snapshots {
            let sym_tuples: Vec<(String, String, usize, usize, Option<String>)> = snap
                .symbols
                .iter()
                .map(|s| {
                    (
                        s.name.clone(),
                        s.kind.to_string(),
                        s.start_line,
                        s.end_line,
                        s.parent.clone(),
                    )
                })
                .collect();
            if db
                .sync_cdom_symbols(&snap.file_path, snap.content_cid.as_str(), &sym_tuples)
                .is_ok()
            {
                indexed += 1;
            }
        }
        // Also track each file for drift detection
        for snap in &snapshots {
            let _ = db.track_context_file(&snap.file_path, snap.content_cid.as_str(), "cdom");
        }
    }

    let total_symbols: usize = snapshots.iter().map(|s| s.symbols.len()).sum();

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "files": snapshots.len(),
                "symbols": total_symbols,
                "indexed": indexed,
                "snapshots": snapshots,
            }))?
        );
    } else {
        for snap in &snapshots {
            println!(
                "{} ({}) — {} symbols",
                snap.file_path,
                snap.language,
                snap.symbols.len()
            );
            for sym in &snap.symbols {
                let parent = sym.parent.as_deref().unwrap_or("");
                let parent_str = if parent.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", parent)
                };
                println!(
                    "  {}:{}-{} {}{}",
                    sym.kind, sym.start_line, sym.end_line, sym.name, parent_str
                );
            }
        }
        println!(
            "\n{} files, {} symbols{}",
            snapshots.len(),
            total_symbols,
            if indexed > 0 {
                format!(", {} indexed in SQL", indexed)
            } else {
                String::new()
            }
        );
    }

    Ok(())
}

fn scan_dir(
    dir: &std::path::Path,
    cas: &ket_cas::Store,
    snapshots: &mut Vec<ket_cdom::CdomSnapshot>,
) -> Result<(), Box<dyn std::error::Error>> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.starts_with('.')
                || name == "target"
                || name == "node_modules"
                || name == "__pycache__"
            {
                continue;
            }
            scan_dir(&path, cas, snapshots)?;
        } else if ket_cdom::detect_language(&path).is_some() {
            match ket_cdom::scan_file(&path, cas) {
                Ok(snapshot) => snapshots.push(snapshot),
                Err(e) => eprintln!("Warning: {}: {e}", path.display()),
            }
        }
    }
    Ok(())
}

fn cmd_cdom(
    base: &PathBuf,
    query: &str,
    path: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // If a specific file given, parse it directly
    if let Some(p) = path {
        let symbols = ket_cdom::parse_file(std::path::Path::new(p))?;
        let matches = ket_cdom::query_symbols(&symbols, query);

        if json {
            let results: Vec<serde_json::Value> = matches
                .iter()
                .map(|s| {
                    serde_json::json!({
                        "file": p,
                        "name": s.name,
                        "kind": s.kind.to_string(),
                        "start_line": s.start_line,
                        "end_line": s.end_line,
                        "parent": s.parent,
                    })
                })
                .collect();
            println!("{}", serde_json::to_string_pretty(&results)?);
        } else if matches.is_empty() {
            println!("No symbols matching '{query}' in {p}");
        } else {
            for s in matches {
                println!(
                    "  {p}:{}:{} {} {}",
                    s.start_line,
                    s.kind,
                    s.name,
                    s.parent.as_deref().unwrap_or("")
                );
            }
        }
        return Ok(());
    }

    // No file specified — search the SQL index
    let db = open_db(base)?;
    let result = db.search_symbols(query)?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "query": query,
                "results": result.trim(),
            }))?
        );
    } else if result.lines().count() <= 1 {
        println!("No indexed symbols matching '{query}'. Run `ket scan <dir>` first.");
    } else {
        print!("{result}");
    }

    Ok(())
}

fn cmd_log(base: &PathBuf, n: usize, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let log_path = base.join("log");
    let entries = log::read(&log_path, n)?;

    if json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
    } else if entries.is_empty() {
        println!("No log entries.");
    } else {
        for entry in &entries {
            println!("{}", entry);
        }
    }

    Ok(())
}

fn cmd_mcp(base: &PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base).ok();
    ket_mcp::run_stdio_server(&cas, db.as_ref())?;
    Ok(())
}

fn cmd_scores(
    base: &PathBuf,
    action: ScoreAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;
    let engine = ket_score::ScoringEngine::new(&db);

    match action {
        ScoreAction::Add {
            node_cid,
            agent,
            scorer,
            dim,
            value,
            evidence,
        } => {
            let dimension = ket_score::Dimension::parse(&dim)?;
            let score = ket_score::Score::new(
                ket_cas::Cid::from(node_cid.as_str()),
                &agent,
                &scorer,
                dimension,
                value,
                &evidence,
            )?;
            engine.record(&score)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "recorded": true,
                        "node_cid": node_cid,
                        "dimension": dim,
                        "value": value,
                    }))?
                );
            } else {
                println!("Recorded {dim}={value} for {}", &node_cid[..12]);
            }
        }
        ScoreAction::Show { node_cid } => {
            let result = engine.scores_for(&ket_cas::Cid::from(node_cid.as_str()))?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "node_cid": node_cid,
                        "scores": result.trim(),
                    }))?
                );
            } else {
                print!("{result}");
            }
        }
        ScoreAction::Profile { agent } => {
            let result = engine.agent_profile(&agent)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "agent": agent,
                        "profile": result.trim(),
                    }))?
                );
            } else {
                println!("Agent: {agent}");
                print!("{result}");
            }
        }
        ScoreAction::Route { dim } => {
            let result = engine.route(&dim)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "dimension": dim,
                        "best": result.trim(),
                    }))?
                );
            } else {
                println!("Best agent for {dim}:");
                print!("{result}");
            }
        }
        ScoreAction::Auto {
            node_cid,
            agent,
            dir,
        } => {
            let results = engine.auto_score_code(
                &ket_cas::Cid::from(node_cid.as_str()),
                &agent,
                std::path::Path::new(&dir),
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&results)?);
            } else {
                for r in &results {
                    let icon = if r.value >= 0.8 {
                        "PASS"
                    } else if r.value >= 0.3 {
                        "WARN"
                    } else {
                        "FAIL"
                    };
                    println!(
                        "  [{icon}] {}: {:.1} — {}",
                        r.dimension.as_str(),
                        r.value,
                        r.evidence
                    );
                }
            }
        }
    }

    Ok(())
}

fn cmd_calibrate(
    base: &PathBuf,
    action: CalibrateAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base)?;
    let dag = ket_dag::Dag::new(&cas);

    match action {
        CalibrateAction::Run {
            root,
            max_cost,
            max_depth,
            max_tier3,
            agent,
        } => {
            let constraints = ket_opt::Constraints {
                max_cost,
                max_depth,
                max_tier3_calls: max_tier3,
            };
            let root_cid = ket_cas::Cid::from(root.as_str());
            let (node_cid, result) =
                ket_opt::calibrate(&cas, &dag, &db, &root_cid, &constraints, &agent)?;

            // A calibration is a DAG write like any other; log it so the
            // mutation log is complete (it was the one write path with no line).
            log_event(&base.join("log"), "calibrate", node_cid.as_str());

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "node_cid": node_cid.as_str(),
                        "result": result,
                    }))?
                );
            } else {
                println!("Calibration stored: {}", node_cid.as_str());
                println!(
                    "  Root:       {}",
                    &result.root_cid[..12.min(result.root_cid.len())]
                );
                println!("  Gain:       {:.3}", result.total_gain);
                println!("  Cost:       {:.3}", result.total_cost);
                println!("  Iterations: {}", result.iterations);
                println!(
                    "  Lambdas:    cost={:.4} depth={:.4} tier3={:.4}",
                    result.lambdas.lambda_cost,
                    result.lambdas.lambda_depth,
                    result.lambdas.lambda_tier3,
                );
                println!("  Nodes:      {}", result.allocated_tiers.len());
            }
        }
        CalibrateAction::Inspect { cid } => {
            let result = ket_opt::inspect_calibration(&db, &cid)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&result)?);
            } else {
                println!("Calibration: {}", &cid[..12.min(cid.len())]);
                println!(
                    "  Root:       {}",
                    &result.root_cid[..12.min(result.root_cid.len())]
                );
                println!("  Gain:       {:.3}", result.total_gain);
                println!("  Cost:       {:.3}", result.total_cost);
                println!("  Iterations: {}", result.iterations);
                println!(
                    "  Lambdas:    cost={:.4} depth={:.4} tier3={:.4}",
                    result.lambdas.lambda_cost,
                    result.lambdas.lambda_depth,
                    result.lambdas.lambda_tier3,
                );
            }
        }
        CalibrateAction::History { root } => {
            let results = ket_opt::calibration_history(&db, &root)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&results)?);
            } else {
                println!("Calibration history for {}:", &root[..12.min(root.len())]);
                for (i, r) in results.iter().enumerate() {
                    println!(
                        "  [{}] gain={:.3} cost={:.3} iters={} lambda_cost={:.4}",
                        i, r.total_gain, r.total_cost, r.iterations, r.lambdas.lambda_cost,
                    );
                }
                if results.is_empty() {
                    println!("  (none)");
                }
            }
        }
    }

    Ok(())
}

fn cmd_repair(base: &PathBuf, dry_run: bool, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let db = open_db(base)?;

    // Reconcile the DAG projection with the CAS, the source of truth. This is
    // a full node+edge diff, so it fixes not just *missing* rows but *altered*
    // and *orphan* ones too — an earlier repair only INSERT-IGNOREd missing
    // nodes, so a hand-edited `agent='evil'` row survived it. Only the two
    // DAG-projection tables are reconciled; soft_links, scores, tasks and
    // agents are primary Dolt state with no CAS upstream and are left intact.
    let diff = db.verify_projection(&cas)?;
    let to_fix = diff.missing.len()
        + diff.extra.len()
        + diff.mismatched.len()
        + diff.missing_nodes.len()
        + diff.extra_nodes.len()
        + diff.mismatched_nodes.len();

    if dry_run {
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "dry_run": true,
                    "clean": diff.is_clean(),
                    "nodes": {
                        "missing": diff.missing_nodes.len(),
                        "extra": diff.extra_nodes.len(),
                        "mismatched": diff.mismatched_nodes.len(),
                    },
                    "edges": {
                        "missing": diff.missing.len(),
                        "extra": diff.extra.len(),
                        "mismatched": diff.mismatched.len(),
                    },
                }))?
            );
        } else if diff.is_clean() {
            println!("Repair (dry-run): projection already agrees with the substrate.");
        } else {
            println!(
                "Repair (dry-run): would reconcile {to_fix} divergence(s) — nodes(missing={} extra={} mismatched={}) edges(missing={} extra={} mismatched={}).",
                diff.missing_nodes.len(),
                diff.extra_nodes.len(),
                diff.mismatched_nodes.len(),
                diff.missing.len(),
                diff.extra.len(),
                diff.mismatched.len(),
            );
        }
        return Ok(());
    }

    let report = db.rebuild_projection(&cas)?;
    let _ = db.commit("ket repair: reconcile projection with CAS");

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "dry_run": false,
                "reconciled": to_fix,
                "nodes_written": report.nodes_written,
                "edges_written": report.edges_written,
            }))?
        );
    } else {
        println!(
            "Repair: reconciled {to_fix} divergence(s); projection now holds {} nodes and {} edges.",
            report.nodes_written, report.edges_written
        );
    }

    let log_path = base.join("log");
    log_event(&log_path, "repair", &format!("reconciled={to_fix}"));

    Ok(())
}

fn cmd_migrate(
    base: &PathBuf,
    dry_run: bool,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;
    let steps = db.plan_migration()?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "dry_run": dry_run,
                "steps": steps,
                "applied": !dry_run && !steps.is_empty(),
            }))?
        );
    } else if steps.is_empty() {
        println!("Schema is current. No migration needed.");
    } else {
        let verb = if dry_run { "would apply" } else { "applying" };
        println!(
            "Migration plan ({} step{}):",
            steps.len(),
            if steps.len() == 1 { "" } else { "s" }
        );
        for step in &steps {
            println!("  {verb}: {}", step.describe());
        }
    }

    if !dry_run && !steps.is_empty() {
        db.apply_migration(&steps)?;
        if !json {
            println!("\nMigration applied. Run `ket repair` next if CAS contains nodes that failed to index under the old schema.");
        }
        let log_path = base.join("log");
        log::append(&log_path, "migrate", &format!("applied={}", steps.len()))?;
    }

    Ok(())
}

fn cmd_status(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas_exists = base.join("cas").exists();
    let db_exists = base.join("ket.db").join(".dolt").exists();

    let cas_blobs = if cas_exists {
        let cas = open_cas(base)?;
        cas.list()?.len()
    } else {
        0
    };

    if db_exists {
        let db = open_db(base)?;
        let stats = db.stats()?;
        let head = db.dolt_head().unwrap_or_else(|_| "unknown".into());

        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "path": base.display().to_string(),
                    "cas_blobs": cas_blobs,
                    "dolt_head": head,
                    "db": stats,
                }))?
            );
        } else {
            println!("ket status: {}", base.display());
            println!("  CAS blobs:     {cas_blobs}");
            println!("  Dolt HEAD:     {head}");
            println!("  DAG nodes:     {}", stats.nodes);
            println!("  DAG edges:     {}", stats.edges);
            println!("  Tasks:         {}", stats.tasks);
            println!("  Agents:        {}", stats.agents);
            println!("  Scores:        {}", stats.scores);
            println!("  Soft links:    {}", stats.soft_links);
            println!("  Context files: {}", stats.context_files);
            println!("  CDOM symbols:  {}", stats.symbols);
            println!("  Calibrations:  {}", stats.calibrations);
        }
    } else if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "path": base.display().to_string(),
                "cas_blobs": cas_blobs,
                "dolt": false,
            }))?
        );
    } else {
        println!("ket status: {}", base.display());
        println!("  CAS blobs: {cas_blobs}");
        println!("  Dolt:      not initialized");
    }

    Ok(())
}

fn cmd_history(base: &PathBuf, n: usize, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;
    let history = db.dolt_log(n)?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "history": history.trim(),
            }))?
        );
    } else {
        print!("{history}");
    }

    Ok(())
}

fn cmd_diff(
    base: &PathBuf,
    from: Option<&str>,
    to: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;
    let diff = db.dolt_diff(from, to)?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "from": from,
                "to": to,
                "diff": diff.trim(),
            }))?
        );
    } else if diff.trim().is_empty() {
        println!("No changes.");
    } else {
        print!("{diff}");
    }

    Ok(())
}

fn cmd_link(
    base: &PathBuf,
    action: LinkAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;

    match action {
        LinkAction::Create { from, to, relation } => {
            db.insert_soft_link(&from, &to, &relation)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "from": from,
                        "to": to,
                        "relation": relation,
                    }))?
                );
            } else {
                println!(
                    "Linked {} --[{}]--> {}",
                    &from[..12.min(from.len())],
                    relation,
                    &to[..12.min(to.len())]
                );
            }
        }
        LinkAction::Ls { cid } => {
            let result = db.soft_links_for(&cid)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "cid": cid,
                        "links": result.trim(),
                    }))?
                );
            } else if result.lines().count() <= 1 {
                println!("No soft links for {}", &cid[..12.min(cid.len())]);
            } else {
                print!("{result}");
            }
        }
    }

    Ok(())
}

fn cmd_track(
    base: &PathBuf,
    action: TrackAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(base)?;

    match action {
        TrackAction::Add { path, agent } => {
            let file_path = std::path::Path::new(&path);
            let cid = ket_cas::hash_file(file_path)?;
            db.track_context_file(&path, cid.as_str(), &agent)?;

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "path": path,
                        "cid": cid.as_str(),
                        "agent": agent,
                    }))?
                );
            } else {
                println!("Tracking {} (CID: {})", path, &cid.as_str()[..12]);
            }
        }
        TrackAction::Ls => {
            let result = db.list_context_files()?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "files": result.trim(),
                    }))?
                );
            } else if result.lines().count() <= 1 {
                println!("No tracked files. Use `ket track add <file>` to start tracking.");
            } else {
                print!("{result}");
            }
        }
        TrackAction::Rm { path } => {
            db.untrack_context_file(&path)?;
            if !json {
                println!("Untracked {path}");
            }
        }
    }

    Ok(())
}

fn cmd_drift(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let db = match open_db(base) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("Error: {e}");
            std::process::exit(2);
        }
    };
    let tracked = match db.list_context_files() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("Error: {e}");
            std::process::exit(2);
        }
    };

    let mut drifted = Vec::new();
    let mut ok = Vec::new();
    let mut missing = Vec::new();
    let mut unreadable = Vec::new();

    // Parse CSV: path,cid,tracked_at,agent
    for line in tracked.lines().skip(1) {
        let parts: Vec<&str> = line.splitn(4, ',').collect();
        if parts.len() < 2 {
            continue;
        }
        let path = parts[0];
        let expected_cid = parts[1];

        let file_path = std::path::Path::new(path);
        if !file_path.exists() {
            missing.push(path.to_string());
            continue;
        }

        match ket_cas::hash_file(file_path) {
            Ok(current_cid) => {
                if current_cid.as_str() != expected_cid {
                    drifted.push((path.to_string(), expected_cid.to_string(), current_cid.0));
                } else {
                    ok.push(path.to_string());
                }
            }
            Err(ket_cas::CasError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                missing.push(path.to_string());
            }
            // Present but unreadable is "cannot check", not "gone": exit 2.
            Err(e) => unreadable.push((path.to_string(), e.to_string())),
        }
    }

    if !unreadable.is_empty() {
        for (path, err) in &unreadable {
            eprintln!("Error: cannot read {path}: {err}");
        }
        std::process::exit(2);
    }

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "ok": ok.len(),
                "drifted": drifted.iter().map(|(p, old, new)| {
                    serde_json::json!({"path": p, "expected": old, "actual": new})
                }).collect::<Vec<_>>(),
                "missing": missing,
            }))?
        );
    } else {
        if !drifted.is_empty() {
            println!("DRIFTED ({}):", drifted.len());
            for (path, expected, actual) in &drifted {
                println!(
                    "  {} expected:{} actual:{}",
                    path,
                    short(expected),
                    short(actual)
                );
            }
        }
        if !missing.is_empty() {
            println!("MISSING ({}):", missing.len());
            for path in &missing {
                println!("  {path}");
            }
        }
        if drifted.is_empty() && missing.is_empty() {
            println!("No drift detected. {} files OK.", ok.len());
        } else {
            println!(
                "\n{} OK, {} drifted, {} missing",
                ok.len(),
                drifted.len(),
                missing.len()
            );
        }
    }

    // Drift-check contract: a stale tracked file is exit 1, so a shell gate
    // (`ket drift && agent ...`) refuses to reason on stale context.
    if !drifted.is_empty() || !missing.is_empty() {
        std::process::exit(1);
    }

    Ok(())
}

fn cmd_gc(base: &PathBuf, delete: bool, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    let all_cids = cas.list()?;
    let referenced = dag.referenced_cids()?;

    let mut unreferenced = Vec::new();
    let mut unreferenced_bytes = 0u64;

    for cid in &all_cids {
        if !referenced.contains(cid) {
            let size = cas.blob_size(cid).unwrap_or(0);
            unreferenced.push((cid.clone(), size));
            unreferenced_bytes += size;
        }
    }

    if delete {
        for (cid, _) in &unreferenced {
            cas.delete(cid)?;
        }
    }

    // Log
    if delete && !unreferenced.is_empty() {
        let log_path = base.join("log");
        log_event(
            &log_path,
            "gc",
            &format!(
                "deleted {} blobs ({} bytes)",
                unreferenced.len(),
                unreferenced_bytes
            ),
        );
    }

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "total_blobs": all_cids.len(),
                "referenced": referenced.len(),
                "unreferenced": unreferenced.len(),
                "unreferenced_bytes": unreferenced_bytes,
                "deleted": delete,
            }))?
        );
    } else {
        let verb = if delete { "Deleted" } else { "Would delete" };
        println!(
            "{} {} unreferenced blobs ({} bytes)",
            verb,
            unreferenced.len(),
            unreferenced_bytes
        );
        println!("{} referenced / {} total", referenced.len(), all_cids.len());
        if !delete && !unreferenced.is_empty() {
            println!("\nRun with --delete to actually remove them.");
        }
    }

    Ok(())
}

fn cmd_export(
    base: &PathBuf,
    cid: &str,
    out: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    let bundle = dag.export(&ket_cas::Cid::from(cid))?;
    let serialized = serde_json::to_string_pretty(&bundle)?;

    if let Some(path) = out {
        fs::write(path, &serialized)?;
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "exported": true,
                    "root_cid": cid,
                    "entries": bundle.entries.len(),
                    "file": path,
                }))?
            );
        } else {
            println!("Exported {} nodes to {}", bundle.entries.len(), path);
        }
    } else {
        // Write bundle to stdout
        println!("{serialized}");
    }

    // Log
    let log_path = base.join("log");
    log_event(
        &log_path,
        "export",
        &format!(
            "{} ({} nodes)",
            &cid[..12.min(cid.len())],
            bundle.entries.len()
        ),
    );

    Ok(())
}

fn cmd_import(base: &PathBuf, path: &str, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    // `-` reads the bundle from stdin, so `ket export <cid> | ket import -`
    // works as documented.
    let data = if path == "-" {
        let mut buf = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)?;
        buf
    } else {
        fs::read_to_string(path)?
    };
    let bundle: ket_dag::DagBundle = serde_json::from_str(&data)?;
    let imported = dag.import(&bundle)?;

    // Sync imported nodes to SQL if available. Edge kinds come from the sealed
    // node via `projected_edges` — projecting them all as `derives` (the old
    // behavior) downgraded every grounds/proposes/supersedes edge and left
    // `verify-projection` dirty on any bundle with typed edges.
    let mut sql_synced = 0;
    if let Ok(db) = open_db(base) {
        for entry in &bundle.entries {
            if let Ok(node) = dag.get_node(&entry.node_cid) {
                let edges = projected_edges(&node);
                match db.sync_dag_node(
                    entry.node_cid.as_str(),
                    &node.kind.to_string(),
                    &node.agent,
                    &node.timestamp,
                    node.output_cid.as_str(),
                    "",
                    &edge_refs(&edges),
                    node.schema_cid.as_ref().map(|c| c.as_str()),
                ) {
                    Ok(()) => sql_synced += 1,
                    Err(e) => eprintln!(
                        "warning: projection sync failed for {} (run `ket repair`): {e}",
                        &entry.node_cid.as_str()[..12]
                    ),
                }
            }
        }
    }

    // Log
    let log_path = base.join("log");
    log_event(
        &log_path,
        "import",
        &format!("{} blobs from {}", imported, path),
    );

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "imported_blobs": imported,
                "root_cid": bundle.root_cid.as_str(),
                "entries": bundle.entries.len(),
                "sql_synced": sql_synced,
            }))?
        );
    } else {
        println!(
            "Imported {} new blobs ({} nodes, root: {})",
            imported,
            bundle.entries.len(),
            &bundle.root_cid.as_str()[..12]
        );
        if sql_synced > 0 {
            println!("  {} nodes synced to SQL", sql_synced);
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn cmd_merge(
    base: &PathBuf,
    content: &[u8],
    parents: &[String],
    kind: &str,
    agent: &str,
    edge_kind: &str,
    schema: Option<&str>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    let node_kind = parse_node_kind(kind)?;
    let edge = parse_edge_kind(edge_kind)?;

    // Same <cid>[:<kind>] syntax as `dag create --parent`; the same checks.
    let parent_links: Vec<(ket_cas::Cid, ket_dag::EdgeKind)> = parents
        .iter()
        .map(|p| parse_parent_link(&cas, p, edge))
        .collect::<Result<_, _>>()?;
    let content_cid = cas.put(content)?;
    let mut node = ket_dag::DagNode::new_typed(node_kind, parent_links, content_cid.clone(), agent);
    if let Some(s) = schema {
        node = node.with_schema(ket_cas::Cid::from(s));
    }
    let node_cid = dag.put_node(&node)?;

    // Project to SQL — from the sealed node.
    if let Ok(db) = open_db(base) {
        let node = dag.get_node(&node_cid)?;
        let edges = projected_edges(&node);
        warn_if_projection_failed(db.sync_dag_node(
            node_cid.as_str(),
            kind,
            agent,
            &node.timestamp,
            content_cid.as_str(),
            "",
            &edge_refs(&edges),
            schema,
        ));
    }

    // Log
    let log_path = base.join("log");
    log_event(
        &log_path,
        "merge",
        &format!("{} ({} parents)", node_cid, parents.len()),
    );

    if json {
        let mut obj = serde_json::json!({
            "node_cid": node_cid.as_str(),
            "content_cid": content_cid.as_str(),
            "parents": parents,
            "kind": kind,
            "agent": agent,
        });
        if let Some(s) = schema {
            obj["schema_cid"] = serde_json::json!(s);
        }
        println!("{}", serde_json::to_string_pretty(&obj)?);
    } else {
        println!("Merge node: {node_cid}");
        println!("  Content:  {content_cid}");
        if let Some(s) = schema {
            println!("  Schema:   {s}");
        }
        println!("  Parents:  {}", parents.len());
        for (i, p) in parents.iter().enumerate() {
            println!("    [{i}] {}", &p[..12.min(p.len())]);
        }
    }

    Ok(())
}

/// One node of the rendered graph. `label` is a short, human-readable preview
/// of the node's content (a catbus packet's title/summary, or the first line
/// of a text blob) — the thing that makes a provenance graph legible.
#[derive(serde::Serialize)]
struct GraphNode {
    cid: String,
    kind: String,
    agent: String,
    timestamp: String,
    label: String,
}

#[derive(serde::Serialize)]
struct GraphEdge {
    child: String,
    parent: String,
    ordinal: usize,
    kind: String,
}

#[derive(serde::Serialize)]
struct GraphSoftLink {
    from: String,
    to: String,
    relation: String,
}

#[derive(serde::Serialize)]
struct GraphOut {
    nodes: Vec<GraphNode>,
    edges: Vec<GraphEdge>,
    soft_links: Vec<GraphSoftLink>,
}

/// A one-line preview of a blob, for graph labels. JSON objects with a
/// `title` or `summary` (catbus packets) use that; text uses its first
/// non-empty line; anything else is described, not shown.
fn content_preview(bytes: &[u8], max: usize) -> String {
    let text = match std::str::from_utf8(bytes) {
        Ok(t) => t,
        Err(_) => return format!("({} bytes, binary)", bytes.len()),
    };
    let line = serde_json::from_str::<serde_json::Value>(text)
        .ok()
        .and_then(|v| {
            ["title", "summary"]
                .iter()
                .find_map(|k| v.get(k).and_then(|x| x.as_str()).map(str::to_string))
        })
        .or_else(|| {
            text.lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_default();
    // One line, always: a JSON title with a newline in it must not split a
    // renderer's node statement.
    let line = line.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = line.chars().take(max).collect();
    if line.chars().count() > max {
        out.push('…');
    }
    out
}

/// Escape for a DOT double-quoted string.
fn dot_escape(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\\' => "\\\\".to_string(),
            '"' => "\\\"".to_string(),
            '\n' | '\r' => "\\n".to_string(),
            c => c.to_string(),
        })
        .collect()
}

/// Escape for a Mermaid node or edge label, using entity codes. `#` goes
/// first so the codes themselves survive.
fn mermaid_escape(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '#' => "#35;".to_string(),
            '"' => "#quot;".to_string(),
            '<' => "#lt;".to_string(),
            '>' => "#gt;".to_string(),
            '|' => "#124;".to_string(),
            '`' => "#96;".to_string(),
            '[' => "#91;".to_string(),
            ']' => "#93;".to_string(),
            '\n' | '\r' => " ".to_string(),
            c => c.to_string(),
        })
        .collect()
}

fn collect_graph(
    base: &PathBuf,
    root: Option<&str>,
) -> Result<GraphOut, Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    let mut nodes: Vec<(ket_cas::Cid, ket_dag::DagNode)> = if let Some(root_cid) = root {
        dag.lineage(&ket_cas::Cid::from(root_cid))?
    } else {
        let cids = cas.list()?;
        cids.iter()
            .filter_map(|cid| dag.get_node(cid).ok().map(|n| (cid.clone(), n)))
            .collect()
    };
    // Deterministic order: by timestamp, then CID — so the same substrate
    // always renders the same graph.
    nodes.sort_by(|a, b| {
        a.1.timestamp
            .cmp(&b.1.timestamp)
            .then(a.0.as_str().cmp(b.0.as_str()))
    });

    let mut out = GraphOut {
        nodes: Vec::new(),
        edges: Vec::new(),
        soft_links: Vec::new(),
    };
    for (cid, node) in &nodes {
        let label = cas
            .get(&node.output_cid)
            .map(|b| content_preview(&b, 48))
            .unwrap_or_default();
        out.nodes.push(GraphNode {
            cid: cid.as_str().to_string(),
            kind: node.kind.to_string(),
            agent: node.agent.clone(),
            timestamp: node.timestamp.clone(),
            label,
        });
        for (i, (parent, kind)) in node.parent_links().enumerate() {
            out.edges.push(GraphEdge {
                child: cid.as_str().to_string(),
                parent: parent.as_str().to_string(),
                ordinal: i,
                kind: kind.as_str().to_string(),
            });
        }
    }
    if let Ok(db) = open_db(base) {
        for (cid, _) in &nodes {
            if let Ok(links) = db.soft_links_from(cid.as_str()) {
                // CSV columns: to_cid, relation, created_at. Only the middle
                // one is free text, so split from both ends.
                for line in links.lines().skip(1) {
                    let Some((to, rest)) = line.split_once(',') else {
                        continue;
                    };
                    let relation = rest.rsplit_once(',').map(|(r, _)| r).unwrap_or(rest);
                    let relation = relation
                        .strip_prefix('"')
                        .and_then(|r| r.strip_suffix('"'))
                        .map(|r| r.replace("\"\"", "\""))
                        .unwrap_or_else(|| relation.to_string());
                    out.soft_links.push(GraphSoftLink {
                        from: cid.as_str().to_string(),
                        to: to.to_string(),
                        relation,
                    });
                }
            }
        }
    }
    Ok(out)
}

/// First 12 characters of a CID for labels. Char-based: a sealed parent
/// string is whatever a writer put there, and slicing bytes would panic.
fn short(cid: &str) -> String {
    cid.chars().take(12).collect()
}

fn kind_color(kind: &str) -> &'static str {
    match kind {
        "memory" => "#E8F5E9",
        "code" => "#E3F2FD",
        "reasoning" => "#FFF3E0",
        "task" => "#F3E5F5",
        "cdom" => "#E0F7FA",
        "score" => "#FBE9E7",
        "context" => "#F1F8E9",
        _ => "#FFFFFF",
    }
}

fn render_dot(g: &GraphOut) -> String {
    let mut s = String::new();
    s.push_str("digraph ket {\n  rankdir=BT;\n");
    s.push_str("  node [shape=box, style=filled, fontname=\"monospace\"];\n\n");
    for n in &g.nodes {
        s.push_str(&format!(
            "  \"{}\" [label=\"{}\\n{} · {}\\n{}\", fillcolor=\"{}\"];\n",
            dot_escape(&short(&n.cid)),
            dot_escape(&short(&n.cid)),
            n.kind,
            dot_escape(&n.agent),
            dot_escape(&n.label),
            kind_color(&n.kind)
        ));
    }
    s.push('\n');
    for e in &g.edges {
        let style = match e.kind.as_str() {
            "grounds" => ", style=bold",
            "proposes" => ", style=dashed",
            "confirms" => ", color=\"darkgreen\"",
            "refutes" => ", color=\"firebrick\", arrowhead=tee",
            "supersedes" => ", style=dotted",
            _ => "",
        };
        s.push_str(&format!(
            "  \"{}\" -> \"{}\" [label=\"{}\"{}];\n",
            dot_escape(&short(&e.child)),
            dot_escape(&short(&e.parent)),
            e.kind,
            style
        ));
    }
    for l in &g.soft_links {
        s.push_str(&format!(
            "  \"{}\" -> \"{}\" [style=dashed, label=\"{}\", color=\"gray\"];\n",
            dot_escape(&short(&l.from)),
            dot_escape(&short(&l.to)),
            dot_escape(&l.relation)
        ));
    }
    s.push_str("}\n");
    s
}

fn render_mermaid(g: &GraphOut) -> String {
    // Node ids are identifiers: only [A-Za-z0-9_] survive, so a sealed
    // parent string that is not hex still yields a parseable graph.
    let id = |cid: &str| {
        let safe: String = short(cid)
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        format!("n{safe}")
    };
    let mut s = String::from("graph BT\n");
    for n in &g.nodes {
        s.push_str(&format!(
            "  {}[\"{}<br/>{} · {}<br/>{}\"]\n",
            id(&n.cid),
            mermaid_escape(&short(&n.cid)),
            n.kind,
            mermaid_escape(&n.agent),
            mermaid_escape(&n.label)
        ));
        s.push_str(&format!("  class {} {}\n", id(&n.cid), n.kind));
    }
    for e in &g.edges {
        let arrow = match e.kind.as_str() {
            "grounds" => "==>|grounds|",
            "proposes" => "-.->|proposes|",
            "confirms" => "-->|confirms|",
            "refutes" => "--x|refutes|",
            "supersedes" => "--o|supersedes|",
            _ => "-->",
        };
        s.push_str(&format!("  {} {} {}\n", id(&e.child), arrow, id(&e.parent)));
    }
    for l in &g.soft_links {
        s.push_str(&format!(
            "  {} -.->|{}| {}\n",
            id(&l.from),
            mermaid_escape(&l.relation),
            id(&l.to)
        ));
    }
    for kind in [
        "memory",
        "code",
        "reasoning",
        "task",
        "cdom",
        "score",
        "context",
    ] {
        s.push_str(&format!(
            "  classDef {} fill:{},stroke:#555,color:#111\n",
            kind,
            kind_color(kind)
        ));
    }
    s
}

fn cmd_graph(
    base: &PathBuf,
    root: Option<&str>,
    format: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let g = collect_graph(base, root)?;
    match format {
        "dot" => print!("{}", render_dot(&g)),
        "mermaid" => print!("{}", render_mermaid(&g)),
        "json" => println!("{}", serde_json::to_string_pretty(&g)?),
        other => return Err(format!("Unknown format: {other} (dot, mermaid, json)").into()),
    }
    Ok(())
}

fn cmd_search(
    base: &PathBuf,
    query: &str,
    limit: usize,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let cids = cas.list()?;
    let query_lower = query.to_lowercase();

    let mut results = Vec::new();

    for cid in &cids {
        if results.len() >= limit {
            break;
        }
        if let Ok(data) = cas.get(cid) {
            if let Ok(text) = std::str::from_utf8(&data) {
                let text_lower = text.to_lowercase();
                if text_lower.contains(&query_lower) {
                    // Find matching lines with context
                    let mut match_lines = Vec::new();
                    for (i, line) in text.lines().enumerate() {
                        if line.to_lowercase().contains(&query_lower) {
                            match_lines.push((i + 1, line.to_string()));
                        }
                    }
                    results.push((cid.clone(), data.len(), match_lines));
                }
            }
        }
    }

    if json {
        let items: Vec<serde_json::Value> = results
            .iter()
            .map(|(cid, size, lines)| {
                serde_json::json!({
                    "cid": cid.as_str(),
                    "size": size,
                    "matches": lines.iter().map(|(n, l)| {
                        serde_json::json!({"line": n, "text": l})
                    }).collect::<Vec<_>>(),
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&items)?);
    } else if results.is_empty() {
        println!("No results for '{query}'");
    } else {
        for (cid, size, lines) in &results {
            println!("{}  ({} bytes)", &cid.as_str()[..12], size);
            for (n, line) in lines.iter().take(3) {
                let display = if line.len() > 100 {
                    format!("{}...", &line[..100])
                } else {
                    line.to_string()
                };
                println!("  L{n}: {display}");
            }
            if lines.len() > 3 {
                println!("  ... {} more matches", lines.len() - 3);
            }
        }
        println!("\n{} blobs matched", results.len());
    }

    Ok(())
}

fn cmd_snapshot(
    base: &PathBuf,
    action: SnapshotAction,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let snapshots_dir = base.join("snapshots");

    match action {
        SnapshotAction::Create { name } => {
            fs::create_dir_all(&snapshots_dir)?;

            let cas = open_cas(base)?;
            let dag = ket_dag::Dag::new(&cas);

            // Collect all DAG node CIDs + their output CIDs
            let cids = cas.list()?;
            let mut snapshot_data = Vec::new();

            for cid in &cids {
                if let Ok(node) = dag.get_node(cid) {
                    snapshot_data.push(serde_json::json!({
                        "node_cid": cid.as_str(),
                        "output_cid": node.output_cid.as_str(),
                        "kind": node.kind.to_string(),
                        "agent": node.agent,
                        "timestamp": node.timestamp,
                        "parents": node.parents.len(),
                    }));
                }
            }

            let snapshot = serde_json::json!({
                "name": name,
                "created_at": chrono::Utc::now().to_rfc3339(),
                "total_blobs": cids.len(),
                "dag_nodes": snapshot_data.len(),
                "nodes": snapshot_data,
            });

            let path = snapshots_dir.join(format!("{name}.json"));
            fs::write(&path, serde_json::to_string_pretty(&snapshot)?)?;

            // Log
            let log_path = base.join("log");
            log_event(&log_path, "snapshot:create", &name);

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "name": name,
                        "dag_nodes": snapshot_data.len(),
                        "total_blobs": cids.len(),
                        "path": path.display().to_string(),
                    }))?
                );
            } else {
                println!(
                    "Snapshot '{}': {} DAG nodes, {} total blobs",
                    name,
                    snapshot_data.len(),
                    cids.len()
                );
            }
        }
        SnapshotAction::Ls => {
            if !snapshots_dir.exists() {
                if json {
                    println!("[]");
                } else {
                    println!("No snapshots. Use `ket snapshot create <name>` to create one.");
                }
                return Ok(());
            }

            let mut snaps = Vec::new();
            for entry in fs::read_dir(&snapshots_dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "json") {
                    let data = fs::read_to_string(&path)?;
                    let snap: serde_json::Value = serde_json::from_str(&data)?;
                    snaps.push(snap);
                }
            }

            if json {
                println!("{}", serde_json::to_string_pretty(&snaps)?);
            } else if snaps.is_empty() {
                println!("No snapshots.");
            } else {
                for snap in &snaps {
                    println!(
                        "  {}  {} nodes  {}",
                        snap["name"].as_str().unwrap_or("?"),
                        snap["dag_nodes"],
                        snap["created_at"].as_str().unwrap_or("")
                    );
                }
            }
        }
        SnapshotAction::Verify { name } => {
            let path = snapshots_dir.join(format!("{name}.json"));
            if !path.exists() {
                return Err(format!("Snapshot '{name}' not found").into());
            }

            let data = fs::read_to_string(&path)?;
            let snap: serde_json::Value = serde_json::from_str(&data)?;
            let cas = open_cas(base)?;

            let nodes = snap["nodes"].as_array().unwrap();
            let mut present = 0u64;
            let mut missing = Vec::new();
            let mut corrupted = Vec::new();

            for node in nodes {
                let node_cid = ket_cas::Cid::from(node["node_cid"].as_str().unwrap());
                let output_cid = ket_cas::Cid::from(node["output_cid"].as_str().unwrap());

                if !cas.exists(&node_cid) {
                    missing.push(node_cid.as_str().to_string());
                } else if !cas.verify(&node_cid)? {
                    corrupted.push(node_cid.as_str().to_string());
                } else {
                    present += 1;
                }

                if !cas.exists(&output_cid) {
                    missing.push(output_cid.as_str().to_string());
                } else if !cas.verify(&output_cid)? {
                    corrupted.push(output_cid.as_str().to_string());
                }
            }

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "name": name,
                        "snapshot_nodes": nodes.len(),
                        "present": present,
                        "missing": missing,
                        "corrupted": corrupted,
                        "ok": missing.is_empty() && corrupted.is_empty(),
                    }))?
                );
            } else if missing.is_empty() && corrupted.is_empty() {
                println!(
                    "Snapshot '{}' verified: all {} nodes present and intact",
                    name,
                    nodes.len()
                );
            } else {
                if !missing.is_empty() {
                    println!("MISSING ({}):", missing.len());
                    for cid in &missing {
                        println!("  {}", &cid[..12]);
                    }
                }
                if !corrupted.is_empty() {
                    println!("CORRUPTED ({}):", corrupted.len());
                    for cid in &corrupted {
                        println!("  {}", &cid[..12]);
                    }
                }
                println!(
                    "\n{} nodes OK, {} missing, {} corrupted",
                    present,
                    missing.len(),
                    corrupted.len()
                );
                std::process::exit(1);
            }
        }
    }

    Ok(())
}

fn cmd_cas_stats(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = open_cas(base)?;
    let dag = ket_dag::Dag::new(&cas);

    let all_cids = cas.list()?;
    let total_size = cas.total_size()?;
    let referenced = dag.referenced_cids()?;

    let mut node_count = 0u64;
    let mut content_count = 0u64;
    let mut orphan_count = 0u64;

    for cid in &all_cids {
        if dag.get_node(cid).is_ok() {
            node_count += 1;
        } else if referenced.contains(cid) {
            content_count += 1;
        } else {
            orphan_count += 1;
        }
    }

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "total_blobs": all_cids.len(),
                "total_bytes": total_size,
                "dag_nodes": node_count,
                "content_blobs": content_count,
                "orphan_blobs": orphan_count,
            }))?
        );
    } else {
        println!("CAS Store: {}", cas.root().display());
        println!("  Total blobs:    {}", all_cids.len());
        println!("  Total size:     {} bytes", total_size);
        println!("  DAG nodes:      {node_count}");
        println!("  Content blobs:  {content_count}");
        println!("  Orphan blobs:   {orphan_count}");
    }

    Ok(())
}

// --- Helpers ---

fn ket_dir(home: &Option<String>) -> PathBuf {
    if let Some(h) = home {
        PathBuf::from(h)
    } else {
        PathBuf::from(".ket")
    }
}

fn open_cas(base: &PathBuf) -> Result<ket_cas::Store, Box<dyn std::error::Error>> {
    let cas_dir = base.join("cas");
    Ok(ket_cas::Store::open(cas_dir)?)
}

fn open_db(base: &PathBuf) -> Result<ket_sql::DoltDb, Box<dyn std::error::Error>> {
    let db_path = base.join("ket.db");
    Ok(ket_sql::DoltDb::open(db_path)?)
}

/// Drift-check exit code contract (matches the PORTING.md audit convention).
///
/// 0 = clean · 1 = divergence found · 2 = env error (missing dolt / .ket / io).
fn cmd_verify_projection(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = match open_cas(base) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("verify-projection: cannot open CAS ({e})");
            std::process::exit(2);
        }
    };
    let db = match open_db(base) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("verify-projection: cannot open Dolt ({e})");
            std::process::exit(2);
        }
    };

    let diff = match db.verify_projection(&cas) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("verify-projection: substrate walk failed ({e})");
            std::process::exit(2);
        }
    };

    let missing = diff.missing.len();
    let extra = diff.extra.len();
    let mismatched = diff.mismatched.len();
    let missing_nodes = diff.missing_nodes.len();
    let extra_nodes = diff.extra_nodes.len();
    let mismatched_nodes = diff.mismatched_nodes.len();
    let clean = diff.is_clean();

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "clean": clean,
                "missing": missing,
                "extra": extra,
                "mismatched": mismatched,
                "missing_nodes": missing_nodes,
                "extra_nodes": extra_nodes,
                "mismatched_nodes": mismatched_nodes,
            }))?
        );
    } else if clean {
        println!("verify-projection: clean (projection agrees with substrate)");
    } else {
        println!(
            "verify-projection: divergence — nodes(missing={missing_nodes} extra={extra_nodes} mismatched={mismatched_nodes}) edges(missing={missing} extra={extra} mismatched={mismatched})"
        );
        for n in &diff.missing_nodes {
            println!(
                "  missing node: {} {} {}",
                &n.cid[..12.min(n.cid.len())],
                n.kind,
                n.agent
            );
        }
        for n in &diff.extra_nodes {
            println!(
                "  extra node:   {} {} {}",
                &n.cid[..12.min(n.cid.len())],
                n.kind,
                n.agent
            );
        }
        for row in &diff.missing {
            println!(
                "  missing: {}→{} ord={} kind={}",
                &row.parent_cid[..12.min(row.parent_cid.len())],
                &row.child_cid[..12.min(row.child_cid.len())],
                row.ordinal,
                row.edge_kind
            );
        }
        for row in &diff.extra {
            println!(
                "  extra:   {}→{} ord={} kind={}",
                &row.parent_cid[..12.min(row.parent_cid.len())],
                &row.child_cid[..12.min(row.child_cid.len())],
                row.ordinal,
                row.edge_kind
            );
        }
        for (exp, act) in &diff.mismatched {
            println!(
                "  mismatch: {}→{} exp(ord={},kind={}) act(ord={},kind={})",
                &exp.parent_cid[..12.min(exp.parent_cid.len())],
                &exp.child_cid[..12.min(exp.child_cid.len())],
                exp.ordinal,
                exp.edge_kind,
                act.ordinal,
                act.edge_kind
            );
        }
    }

    if clean {
        std::process::exit(0);
    } else {
        std::process::exit(1);
    }
}

fn cmd_rebuild_projection(base: &PathBuf, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let cas = match open_cas(base) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rebuild-projection: cannot open CAS ({e})");
            std::process::exit(2);
        }
    };
    // Recreate the Dolt db if it is gone: rebuild-projection's whole job is
    // to reconstruct the projection from the CAS, so a missing projection is
    // the case it must handle, not refuse.
    let db = match open_db(base) {
        Ok(d) => d,
        Err(_) => match ket_sql::DoltDb::init(&base.join("ket.db")) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("rebuild-projection: cannot open or create Dolt ({e})");
                std::process::exit(2);
            }
        },
    };

    let report = match db.rebuild_projection(&cas) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("rebuild-projection: replay failed ({e})");
            std::process::exit(2);
        }
    };
    // Commit the projection so `ket history`/`diff` show a checkpoint rather
    // than freezing at the two init commits. Best-effort: the CAS and log are
    // the source of truth, not this Dolt commit.
    let _ = db.commit("ket rebuild-projection");

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "nodes_purged": report.nodes_purged,
                "nodes_written": report.nodes_written,
                "edges_purged": report.edges_purged,
                "edges_written": report.edges_written,
            }))?
        );
    } else {
        println!(
            "rebuild-projection: nodes purged {} · wrote {}; edges purged {} · wrote {}",
            report.nodes_purged, report.nodes_written, report.edges_purged, report.edges_written
        );
    }
    Ok(())
}
