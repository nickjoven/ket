//! MCP (Model Context Protocol) server for Ket.
//!
//! Exposes Ket operations as MCP tools over stdio JSON-RPC.
//! Tools: ket_put, ket_get, ket_verify, ket_dag_link, ket_dag_lineage,
//!        ket_invalidated, ket_label, ket_consistent, ket_check_drift, ket_query_cdom, ket_store_reasoning,
//!        ket_create_subtask, ket_get_reasoning, ket_score,
//!        ket_schema_stats, ket_dag_ls, ket_status, ket_search,
//!        decay_status.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("Unknown tool: {0}")]
    UnknownTool(String),
    #[error("Invalid params: {0}")]
    InvalidParams(String),
    #[error("CAS error: {0}")]
    Cas(#[from] ket_cas::CasError),
    #[error("DAG error: {0}")]
    Dag(#[from] ket_dag::DagError),
    #[error("Propagation error: {0}")]
    Propagate(#[from] ket_dag::propagate::PropagateError),
    #[error("Evaluation error: {0}")]
    Eval(#[from] ket_dag::eval::EvalError),
    #[error("Labelling error: {0}")]
    Label(#[from] ket_dag::label::LabelError),
    #[error("SQL error: {0}")]
    Sql(#[from] ket_sql::SqlError),
    #[error("Agent error: {0}")]
    Agent(#[from] ket_agent::AgentError),
    #[error("Score error: {0}")]
    Score(#[from] ket_score::ScoreError),
    #[error("CDOM error: {0}")]
    Cdom(#[from] ket_cdom::CdomError),
    #[error("Opt error: {0}")]
    Opt(#[from] ket_opt::OptError),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

/// JSON-RPC request.
#[derive(Debug, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

/// JSON-RPC response.
#[derive(Debug, Serialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
}

/// MCP tool descriptor.
#[derive(Debug, Serialize)]
pub struct ToolDescriptor {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

/// Get the list of tools this MCP server exposes.
/// The arguments as an object with no keys outside `allowed`.
fn strict_object<'a>(
    params: &'a Value,
    allowed: &[&str],
) -> Result<&'a serde_json::Map<String, Value>, McpError> {
    let params = params
        .as_object()
        .ok_or_else(|| McpError::InvalidParams("arguments must be an object".into()))?;
    if let Some(key) = params.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(McpError::InvalidParams(format!("unknown argument: {key}")));
    }
    Ok(params)
}

/// A required, nonempty array of well-formed CIDs.
fn cid_list(
    params: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Vec<ket_cas::Cid>, McpError> {
    let items = params
        .get(key)
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| {
            McpError::InvalidParams(format!("{key} must be a nonempty array of CIDs"))
        })?;
    items
        .iter()
        .map(|v| {
            let cid = v
                .as_str()
                .map(ket_cas::Cid::from)
                .filter(ket_cas::Cid::is_well_formed)
                .ok_or_else(|| {
                    McpError::InvalidParams(format!(
                        "{key}: every entry must be 64 lowercase hexadecimal characters, got {v}"
                    ))
                })?;
            Ok(cid)
        })
        .collect()
}

/// `support` and `ignore_attacks_by`, as a labelling policy.
fn label_policy(
    params: &serde_json::Map<String, Value>,
) -> Result<ket_dag::label::Policy, McpError> {
    use ket_dag::label::{Policy, SupportRule};
    let support = match params.get("support") {
        None => SupportRule::All,
        Some(v) => v
            .as_str()
            .and_then(SupportRule::parse)
            .ok_or_else(|| McpError::InvalidParams("support must be \"all\" or \"any\"".into()))?,
    };
    let ignore_attacks_by = match params.get("ignore_attacks_by") {
        None => Default::default(),
        Some(v) => v
            .as_array()
            .and_then(|a| {
                a.iter()
                    .map(|x| x.as_str().map(str::to_string))
                    .collect::<Option<_>>()
            })
            .ok_or_else(|| {
                McpError::InvalidParams("ignore_attacks_by must be an array of strings".into())
            })?,
    };
    Ok(Policy {
        support,
        ignore_attacks_by,
    })
}

pub fn tool_descriptors() -> Vec<ToolDescriptor> {
    vec![
        ToolDescriptor {
            name: "ket_put".into(),
            description: "Store content in the content-addressed store. Returns a CID (content identifier) — the BLAKE3 hash of the content. Identical content always produces the same CID, enabling automatic deduplication. Use this to store raw artifacts, then ket_dag_link to create a provenance node pointing to the content.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "content": { "type": "string", "description": "Content to store" }
                },
                "required": ["content"]
            }),
        },
        ToolDescriptor {
            name: "ket_get".into(),
            description: "Retrieve stored content by its CID. The bytes are re-hashed before they are returned: a successful result always carries `verified: true`, and a blob that no longer matches its CID is an error, never content. `encoding` is `utf8` for text, or `base64` when the blob is not valid UTF-8. Use after ket_dag_lineage or ket_dag_ls to inspect what a node's output_cid points to.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Content identifier (BLAKE3 hash)" }
                },
                "required": ["cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_verify".into(),
            description: "Verify that a CID's content hasn't been corrupted. Re-hashes the stored content and compares to the CID. Returns true if integrity holds.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Content identifier to verify" }
                },
                "required": ["cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_dag_link".into(),
            description: "Create a new DAG node with content and provenance. This is the primary way to record work — every node captures what was produced (content), what it derived from (parents), who produced it (agent), and what kind of artifact it is (kind). Always link parents to maintain provenance chains. Optional: declare epistemic confidence via `saturation` (0.0 = open query, 1.0 = settled claim) and time-decay via `activation`, `half_life_secs`, `activation_floor`.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "content": { "type": "string", "description": "Content for the new node" },
                    "kind": { "type": "string", "description": "Node kind: memory, code, reasoning, task, cdom, score, context" },
                    "parents": { "type": "array", "items": { "type": "string" }, "description": "Parent CIDs" },
                    "edge_kind": { "type": "string", "enum": ["grounds", "derives", "proposes", "confirms", "refutes", "supersedes"], "description": "Epistemic edge kind for parent links. grounds = irreducible input (axiom, measurement); derives = logically follows (default); proposes = suggested but not entailed (hypothesis); confirms / refutes = verification evidence for / against the parent; supersedes = this node replaces the parent as canonical, parent stays addressable" },
                    "agent": { "type": "string", "description": "Agent name" },
                    "schema_cid": { "type": "string", "description": "Schema CID that the output conforms to" },
                    "saturation": { "type": "number", "minimum": 0.0, "maximum": 1.0, "description": "Epistemic confidence on [0.0, 1.0]. 0.0 = open query (maximally uncertain, prioritised for exploration); 1.0 = settled claim (optimizer treats subtree as exhausted). Omit to leave unset. Values outside the unit interval are rejected." },
                    "activation": { "type": "number", "minimum": 0.0, "description": "Initial activation value for time-decay (default 1.0). Must be finite and >= 0. Requires half_life_secs." },
                    "half_life_secs": { "type": "number", "exclusiveMinimum": 0.0, "description": "Exponential decay half-life in seconds. Must be finite and > 0. Omit the param entirely for no decay. Read back with decay_status tool." },
                    "activation_floor": { "type": "number", "minimum": 0.0, "description": "Minimum activation after decay (default 0.0). Must be finite, >= 0, and <= activation." }
                },
                "required": ["content", "kind", "agent"]
            }),
        },
        ToolDescriptor {
            name: "ket_dag_lineage".into(),
            description: "Trace a node's ancestry by walking parent links up the DAG. Use this to understand how a piece of knowledge was derived — what reasoning, code, or memory it builds on. Each node carries `parents` and an index-aligned `parent_kinds` (grounds, derives, proposes, confirms, refutes, supersedes): read them — a node that only `proposes` its parent is a hypothesis, not a derivation, and `refutes` is evidence against. `saturation` (0.0 open question … 1.0 settled) is returned when the node declared it. Check `complete`: when false, `missing` lists ancestor CIDs that are not in this store (the chain is shorter than it should be) and `truncated` says a depth bound cut the walk. `non_node_parents` are parents that are raw content, not nodes.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Node CID to trace from" },
                    "max_depth": { "type": "integer", "minimum": 0, "description": "Optional bound on how many parent hops to follow. Omit for the full ancestry." }
                },
                "required": ["cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_invalidated".into(),
            description: "Treat a node as refuted and report downstream support loss. Returns ket.invalidated/v1 from authoritative CAS: invalidated, weakened, unknown, CID witness paths and completeness. Only grounds/derives count; supersedes halts expansion. Defaults to the explicit seed only; recorded refutations are opt-in. This is dependency analysis, not a claim that cited papers are false.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                    "with_recorded_refutations": { "type": "boolean", "default": false },
                    "max_nodes": { "type": "integer", "minimum": 0, "description": "Downstream discovery limit; seed is always included. Does not bound the initial CAS scan or support ancestry checks." },
                    "include_intact": { "type": "boolean", "default": false }
                },
                "required": ["cid"],
                "additionalProperties": false
            }),
        },
        ToolDescriptor {
            name: "ket_eval_record".into(),
            description: "Record an epistemic content evaluation receipt (ket.evaluation/v1) in CAS wrapped in a non-attacking score DAG node. Separating evaluations from refutes edges lets unprivileged model reviews stay visible without polluting grounded labelling. `verifier_class` is self-declared by the caller and is not authenticated.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "target": { "type": "string", "pattern": "^[0-9a-f]{64}$", "description": "Target DAG node CID being evaluated" },
                    "verifier_class": { "type": "string", "enum": ["mechanical", "human", "model"] },
                    "verifier": { "type": "string", "minLength": 1, "description": "Stable verifier identifier (e.g. cargo-test:ket-dag, judge:v1)" },
                    "verdict": { "type": "string", "enum": ["pass", "fail", "inconclusive"] },
                    "evidence": { "type": "array", "items": { "type": "string", "pattern": "^[0-9a-f]{64}$" }, "default": [] },
                    "context_cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                    "verifier_version_cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                    "calibration_cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                    "target_edge": {
                        "type": "object",
                        "properties": {
                            "parent_cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                            "kind": { "type": "string", "enum": ["grounds", "derives", "proposes", "confirms", "refutes", "supersedes"] }
                        },
                        "required": ["parent_cid", "kind"],
                        "additionalProperties": false
                    },
                    "summary": { "type": "string", "default": "" },
                    "agent": { "type": "string", "default": "mcp" }
                },
                "required": ["target", "verifier_class", "verifier", "verdict"],
                "additionalProperties": false
            }),
        },
        ToolDescriptor {
            name: "ket_dag_audit".into(),
            description: "Two-axis audit over authoritative CAS: structural standing (in/out/contested/unknown) x epistemic warrant (verified_mechanical/verified_human/model_only/failed/stale/unverified). Pass compare_policy for an offline policy-replay diff (ket.audit-diff/v1).".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cids": { "type": "array", "items": { "type": "string", "pattern": "^[0-9a-f]{64}$" }, "description": "Root node CIDs (omit when all=true)" },
                    "all": { "type": "boolean", "default": false, "description": "Audit every non-evaluation DAG node in the store" },
                    "policy": { "type": "string", "default": "mechanical", "description": "'mechanical', 'model-consensus', or a 64-hex CAS CID of a ket.warrant-policy/v1 blob" },
                    "compare_policy": { "type": "string", "description": "Optional second policy for offline policy-replay diff" },
                    "support": { "type": "string", "enum": ["all", "any"] },
                    "required_context_cid": { "type": "string", "pattern": "^[0-9a-f]{64}$" }
                },
                "additionalProperties": false
            }),
        },
        ToolDescriptor {
            name: "ket_label".into(),
            description: "Label every node in a view `in`, `out`, `contested` or `unknown` from typed edges alone, and report why (ket.labelling/v1). The view is the given nodes and all their ancestors, or the whole store with `all`. A node is `out` when a `refutes` link from a node in the view stands, or its support has fallen; `in` when its support stands and every refutation of it is itself `out` (a refuted refutation no longer counts). `contested` is a standoff; `unknown` traces to a support parent missing from this store. Only refutations inside the view count, so include the refuting nodes in `cids` (or use `all`). `support`: `all` (default) treats grounds/derives parents as linked premises; use `any` on citation graphs, where one standing parent is enough. `ignore_attacks_by` drops refutations written by those agents. The report records the policy and its CID. Dependency analysis, not a verdict on truth.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cids": { "type": "array", "items": { "type": "string", "pattern": "^[0-9a-f]{64}$" }, "minItems": 1, "description": "Root node CIDs; the view is these and all their ancestors" },
                    "all": { "type": "boolean", "default": false, "description": "Label every node in the store instead of `cids`" },
                    "support": { "type": "string", "enum": ["all", "any"], "default": "all" },
                    "ignore_attacks_by": { "type": "array", "items": { "type": "string" }, "description": "Agents whose refutations do not count" }
                },
                "additionalProperties": false
            }),
        },
        ToolDescriptor {
            name: "ket_consistent".into(),
            description: "Whether two views agree (ket.consistency/v1). Each view is its root nodes and all their ancestors; both are labelled alone and together, and every node whose label changes when they are combined is reported as a flip, with `because`: a CID path from that node to the node the other view brought in. `consistent: true` means neither view changes anything in the other. Takes the same `support` and `ignore_attacks_by` policy as ket_label.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "a": { "type": "array", "items": { "type": "string", "pattern": "^[0-9a-f]{64}$" }, "minItems": 1, "description": "Root CIDs of the first view" },
                    "b": { "type": "array", "items": { "type": "string", "pattern": "^[0-9a-f]{64}$" }, "minItems": 1, "description": "Root CIDs of the second view" },
                    "support": { "type": "string", "enum": ["all", "any"], "default": "all" },
                    "ignore_attacks_by": { "type": "array", "items": { "type": "string" }, "description": "Agents whose refutations do not count" }
                },
                "required": ["a", "b"],
                "additionalProperties": false
            }),
        },
        ToolDescriptor {
            name: "ket_check_drift".into(),
            description: "Compare a file's current BLAKE3 hash to a previously stored CID. Returns `drifted: true` if the file has changed since the CID was recorded, along with `expected_cid` and the file's `actual_cid`. Use this to detect when source material has changed and reasoning may be stale.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "File path to check" },
                    "expected_cid": { "type": "string", "description": "Expected CID" }
                },
                "required": ["path", "expected_cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_query_cdom".into(),
            description: "Search code symbols (functions, structs, classes) extracted via tree-sitter parsing. Requires a file path to scan. Returns symbol names, kinds, and line ranges.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Symbol name to search for" },
                    "path": { "type": "string", "description": "File path to scan" }
                },
                "required": ["query", "path"]
            }),
        },
        ToolDescriptor {
            name: "ket_store_reasoning".into(),
            description: "Persist a reasoning step as a DAG node with kind=reasoning. Shorthand for ket_dag_link with kind pre-set. Use this to record conclusions, plans, or analysis so future sessions can retrieve context via ket_get_reasoning. Optional: declare epistemic confidence via `saturation` and time-decay via `activation` + `half_life_secs`.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "content": { "type": "string", "description": "Reasoning content" },
                    "agent": { "type": "string", "description": "Agent name" },
                    "parents": { "type": "array", "items": { "type": "string" }, "description": "Parent CIDs" },
                    "edge_kind": { "type": "string", "enum": ["grounds", "derives", "proposes", "confirms", "refutes", "supersedes"], "description": "Epistemic edge kind for parent links. grounds = irreducible input (axiom, measurement); derives = logically follows (default); proposes = suggested but not entailed (hypothesis); confirms / refutes = verification evidence for / against the parent; supersedes = this node replaces the parent as canonical, parent stays addressable" },
                    "schema_cid": { "type": "string", "description": "Schema CID that the output conforms to" },
                    "saturation": { "type": "number", "minimum": 0.0, "maximum": 1.0, "description": "Epistemic confidence on [0.0, 1.0]. 0.0 = open question; 1.0 = settled conclusion. Omit to leave unset. Values outside the unit interval are rejected." },
                    "activation": { "type": "number", "minimum": 0.0, "description": "Initial activation value for time-decay (default 1.0). Must be finite and >= 0. Requires half_life_secs." },
                    "half_life_secs": { "type": "number", "exclusiveMinimum": 0.0, "description": "Exponential decay half-life in seconds. Must be finite and > 0. Omit the param entirely for no decay. Read back with decay_status tool." },
                    "activation_floor": { "type": "number", "minimum": 0.0, "description": "Minimum activation after decay (default 0.0). Must be finite, >= 0, and <= activation." }
                },
                "required": ["content", "agent"]
            }),
        },
        ToolDescriptor {
            name: "ket_create_subtask".into(),
            description: "Create a task record for delegating work to another agent. Requires Dolt for persistence. Tasks have lifecycle states (pending, assigned, completed) and can be nested via parent_task.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "title": { "type": "string", "description": "Task title" },
                    "created_by": { "type": "string", "description": "Creator agent" },
                    "parent_task": { "type": "string", "description": "Parent task ID" }
                },
                "required": ["title", "created_by"]
            }),
        },
        ToolDescriptor {
            name: "ket_get_reasoning".into(),
            description: "Retrieve a reasoning node's content by CID. Automatically unwraps the DAG node to return the reasoning text with its agent, timestamp, schema, `parents` and index-aligned `parent_kinds` (how this node relates to each parent: grounds, derives, proposes, confirms, refutes, supersedes), and `saturation` when declared (0.0 open question … 1.0 settled). Node and content are re-hashed before return (`verified: true`); a corrupted blob is an error. Use this to inject prior reasoning into prompts — and weigh it by its edge kinds and saturation.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Reasoning node CID" }
                },
                "required": ["cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_calibrate".into(),
            description: "Run weighted-quality-score optimization on a DAG subtree to allocate compute tiers (free/moderate/expensive) across nodes. Requires Dolt. Advanced — use after building a substantial DAG.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "root_cid": { "type": "string", "description": "Root CID of the subtree to calibrate" },
                    "max_cost": { "type": "number", "description": "Maximum total compute cost (default: 50)" },
                    "max_depth": { "type": "integer", "description": "Maximum depth to explore (default: 20)" },
                    "max_tier3": { "type": "integer", "description": "Maximum Tier 3 calls (default: 5)" }
                },
                "required": ["root_cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_score".into(),
            description: "Record a quality score for a node across four dimensions: correctness, efficiency, style, completeness. Values are 0.0-1.0. Scores accumulate per-agent and per-node, enabling routing decisions (which agent is best at what). Requires Dolt.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "node_cid": { "type": "string", "description": "Node CID to score" },
                    "agent": { "type": "string", "description": "Agent that produced the output" },
                    "scorer": { "type": "string", "description": "Who is scoring" },
                    "dimension": { "type": "string", "description": "Dimension: correctness, efficiency, style, completeness" },
                    "value": { "type": "number", "description": "Score 0.0-1.0" },
                    "evidence": { "type": "string", "description": "Evidence for the score" }
                },
                "required": ["node_cid", "agent", "scorer", "dimension", "value"]
            }),
        },
        ToolDescriptor {
            name: "ket_schema_stats".into(),
            description: "Check whether a schema is producing effective content deduplication. Returns total nodes tagged with the schema vs. unique output CIDs. If total >> unique, the schema is working — identical observations hash identically.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "schema_cid": { "type": "string", "description": "Schema CID to check stats for" }
                },
                "required": ["schema_cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_dag_ls".into(),
            description: "List DAG nodes to discover what's in the substrate. Use this to find nodes by kind (memory, code, reasoning, task) or to see recent activity. Returns summary metadata including each node's `parents`, index-aligned `parent_kinds`, and `saturation` when declared — use ket_get to retrieve full content.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "description": "Filter by node kind: memory, code, reasoning, task, cdom, score, context" },
                    "limit": { "type": "integer", "description": "Maximum number of results (default 50)" }
                }
            }),
        },
        ToolDescriptor {
            name: "ket_status".into(),
            description: "Check substrate health and get counts of stored objects. Use this at the start of a session to understand what's available, or after mutations to verify state.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {}
            }),
        },
        ToolDescriptor {
            name: "ket_search".into(),
            description: "Search stored content by text. Scans all CAS blobs for matching text. Use this when you need to find content but don't have its CID — for example, finding prior reasoning about a specific topic.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Text to search for (case-insensitive)" },
                    "limit": { "type": "integer", "description": "Maximum number of results (default 20)" }
                },
                "required": ["query"]
            }),
        },
        ToolDescriptor {
            name: "decay_status".into(),
            description: "Get the current decay-adjusted activation for a node. Reports the stored activation, decay configuration (half-life, floor), and the computed activation at the given elapsed time. Decay is applied on query — the stored value is never mutated.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Node CID to inspect" },
                    "elapsed_secs": { "type": "number", "description": "Seconds elapsed since the node was written (default 0)" }
                },
                "required": ["cid"]
            }),
        },
        ToolDescriptor {
            name: "ket_soft_link".into(),
            description: "Create a typed semantic edge between two DAG nodes. Use this to map ontological relationships between claims, theorems, observations, and models: 'supports', 'contradicts', 'formalizes', 'extends', 'cites', 'instantiates', 'refines', or any domain-specific label. Unlike DAG parent edges (which record derivation provenance), soft links record semantic relationships that cross the provenance graph and can be traversed by type. Requires Dolt.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "from_cid": { "type": "string", "description": "Source node CID" },
                    "to_cid": { "type": "string", "description": "Target node CID" },
                    "relation": { "type": "string", "description": "Relation type, e.g. supports, contradicts, formalizes, extends, cites, instantiates, refines" }
                },
                "required": ["from_cid", "to_cid", "relation"]
            }),
        },
        ToolDescriptor {
            name: "ket_soft_link_query".into(),
            description: "Query typed semantic edges for a DAG node. Returns all soft links involving the given CID. Use 'direction' to filter outgoing ('from'), incoming ('to'), or both (default). Use 'relation' to filter by edge type. Use this to traverse the ontology graph: find what a claim supports, what contradicts it, what formalizes a concept. Requires Dolt.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "cid": { "type": "string", "description": "Node CID to query edges for" },
                    "relation": { "type": "string", "description": "Optional: filter by relation type (e.g. contradicts)" },
                    "direction": { "type": "string", "description": "Optional: 'from' (outgoing), 'to' (incoming), or 'both' (default)" }
                },
                "required": ["cid"]
            }),
        },
    ]
}

/// Parse and validate the optional `saturation` param.
///
/// Saturation encodes epistemic confidence on [0.0, 1.0]. Values outside
/// the unit interval, or non-finite values, are rejected — they would
/// silently break the optimizer's claim/query semantics.
fn parse_saturation_param(params: &Value) -> Result<Option<f32>, McpError> {
    match params.get("saturation") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let n = v
                .as_f64()
                .ok_or_else(|| McpError::InvalidParams("saturation must be a number".into()))?;
            if !n.is_finite() || !(0.0..=1.0).contains(&n) {
                return Err(McpError::InvalidParams(
                    "saturation must be finite and in [0.0, 1.0]".into(),
                ));
            }
            Ok(Some(n as f32))
        }
    }
}

/// Parse and validate the optional decay params.
///
/// Returns `Some((activation, config))` if `half_life_secs` is present
/// (decay requested), otherwise `None`. `activation` and `activation_floor`
/// default to 1.0 and 0.0 respectively when omitted but `half_life_secs`
/// is set. All values must be finite and non-negative; `half_life_secs`
/// must additionally be strictly positive (omit the param for "no decay"
/// rather than passing 0 or infinity).
fn parse_decay_params(params: &Value) -> Result<Option<(f64, ket_dag::DecayConfig)>, McpError> {
    fn finite_f64(params: &Value, key: &str) -> Result<Option<f64>, McpError> {
        match params.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => {
                let n = v
                    .as_f64()
                    .ok_or_else(|| McpError::InvalidParams(format!("{} must be a number", key)))?;
                if !n.is_finite() {
                    return Err(McpError::InvalidParams(format!("{} must be finite", key)));
                }
                Ok(Some(n))
            }
        }
    }

    let half_life = match finite_f64(params, "half_life_secs")? {
        Some(hl) => hl,
        None => return Ok(None),
    };
    if half_life <= 0.0 {
        return Err(McpError::InvalidParams(
            "half_life_secs must be > 0 (omit the param for no decay)".into(),
        ));
    }

    let activation = finite_f64(params, "activation")?.unwrap_or(1.0);
    if activation < 0.0 {
        return Err(McpError::InvalidParams("activation must be >= 0".into()));
    }

    let floor = finite_f64(params, "activation_floor")?.unwrap_or(0.0);
    if floor < 0.0 {
        return Err(McpError::InvalidParams(
            "activation_floor must be >= 0".into(),
        ));
    }
    if floor > activation {
        return Err(McpError::InvalidParams(
            "activation_floor must be <= activation".into(),
        ));
    }

    Ok(Some((
        activation,
        ket_dag::DecayConfig {
            half_life_secs: half_life,
            activation_floor: floor,
        },
    )))
}

/// Parent CIDs for a new node. Nodes are immutable, so a malformed or
/// dangling parent would be sealed forever: each must be a well-formed CID
/// that exists in this store. Non-string entries are an error, not skipped.
fn parse_parents(params: &Value, cas: &ket_cas::Store) -> Result<Vec<ket_cas::Cid>, McpError> {
    let Some(arr) = params.get("parents") else {
        return Ok(Vec::new());
    };
    let arr = arr
        .as_array()
        .ok_or_else(|| McpError::InvalidParams("parents must be an array of CIDs".into()))?;
    arr.iter()
        .map(|v| {
            let raw = v
                .as_str()
                .ok_or_else(|| McpError::InvalidParams(format!("parent is not a string: {v}")))?;
            let cid = ket_cas::Cid::from(raw);
            if !cid.is_well_formed() {
                return Err(McpError::InvalidParams(format!(
                    "malformed parent CID {raw:?} (expected 64 lowercase hex chars)"
                )));
            }
            if !cas.exists(&cid) {
                return Err(McpError::InvalidParams(format!(
                    "parent not found in store: {raw}"
                )));
            }
            Ok(cid)
        })
        .collect()
}

/// `edge_kind` is strict: the schema's enum is advisory to clients, and a
/// misspelled resolution edge must not silently seal as `derives`.
fn parse_edge_kind(params: &Value) -> Result<ket_dag::EdgeKind, McpError> {
    let raw = params
        .get("edge_kind")
        .and_then(|v| v.as_str())
        .unwrap_or("derives");
    ket_dag::EdgeKind::parse(raw).ok_or_else(|| {
        let known: Vec<&str> = ket_dag::EdgeKind::ALL.iter().map(|k| k.as_str()).collect();
        McpError::InvalidParams(format!(
            "unknown edge_kind {raw:?} (one of: {})",
            known.join(", ")
        ))
    })
}

/// What a read tool returns about a node beyond its identity: everything the
/// write tools seal into it. A status recorded at write time and not returned
/// at read time does nothing for the reader, so every node-returning tool
/// goes through here.
///
/// `parents` stays a list of CIDs; `parent_kinds` is index-aligned with it
/// and always present (an untyped edge reads as `derives`, per the node's
/// canonicalisation rule). `saturation` and the decay fields appear only
/// when the node declares them.
fn node_read_fields(node: &ket_dag::DagNode) -> serde_json::Map<String, Value> {
    let mut obj = serde_json::Map::new();
    obj.insert("kind".into(), node.kind.to_string().into());
    obj.insert("agent".into(), node.agent.clone().into());
    obj.insert("timestamp".into(), node.timestamp.clone().into());
    obj.insert("output_cid".into(), node.output_cid.as_str().into());
    let (parents, kinds): (Vec<&str>, Vec<&str>) = node
        .parent_links()
        .map(|(cid, kind)| (cid.as_str(), kind.as_str()))
        .unzip();
    obj.insert("parents".into(), serde_json::json!(parents));
    obj.insert("parent_kinds".into(), serde_json::json!(kinds));
    if let Some(s) = &node.schema_cid {
        obj.insert("schema_cid".into(), s.as_str().into());
    }
    if let Some(sat) = node.saturation() {
        obj.insert("saturation".into(), serde_json::json!(sat));
    }
    if let Some(activation) = node.activation {
        obj.insert("activation".into(), serde_json::json!(activation));
    }
    if let Some(cfg) = &node.decay_config {
        obj.insert(
            "half_life_secs".into(),
            serde_json::json!(cfg.half_life_secs),
        );
        obj.insert(
            "activation_floor".into(),
            serde_json::json!(cfg.activation_floor),
        );
    }
    obj
}

/// Blob bytes as a JSON string plus the encoding used. UTF-8 content is
/// returned as-is; anything else is base64, never a lossy decode that would
/// hand the reader bytes that do not hash to the CID it asked for.
fn encode_content(data: Vec<u8>) -> (String, &'static str) {
    match String::from_utf8(data) {
        Ok(text) => (text, "utf8"),
        Err(e) => {
            use base64::Engine;
            (
                base64::engine::general_purpose::STANDARD.encode(e.as_bytes()),
                "base64",
            )
        }
    }
}

/// Record an event that has already happened. The write is sealed by now;
/// a log failure is reported on stderr, not returned as a failed call that
/// would make the client retry into a duplicate node.
fn log_event(cas: &ket_cas::Store, event: &str, detail: &str) {
    if let Err(e) = ket_cas::log::append(&ket_cas::log::log_path_for(cas), event, detail) {
        eprintln!("warning: {event} succeeded but the log append failed: {e}");
    }
}

/// Handle an MCP tool call.
pub fn handle_tool_call(
    tool_name: &str,
    params: &Value,
    cas: &ket_cas::Store,
    db: Option<&ket_sql::DoltDb>,
) -> Result<Value, McpError> {
    match tool_name {
        "ket_put" => {
            let content = params["content"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("content required".into()))?;
            let cid = cas.put(content.as_bytes())?;
            log_event(cas, "put", &format!("mcp -> {}", cid.as_str()));
            Ok(serde_json::json!({ "cid": cid.as_str() }))
        }
        "ket_get" => {
            let cid_str = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let cid = ket_cas::Cid::from(cid_str);
            // The reader cannot hash: hash the bytes actually returned, and
            // refuse rather than return content that is not what the CID names.
            let data = cas.get_verified(&cid)?;
            let (content, encoding) = encode_content(data);
            Ok(serde_json::json!({
                "content": content,
                "encoding": encoding,
                "verified": true,
            }))
        }
        "ket_verify" => {
            let cid_str = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let cid = ket_cas::Cid::from(cid_str);
            let valid = cas.verify(&cid)?;
            Ok(serde_json::json!({ "valid": valid }))
        }
        "ket_dag_link" => {
            let content = params["content"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("content required".into()))?;
            let kind_str = params["kind"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("kind required".into()))?;
            let agent = params["agent"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("agent required".into()))?;
            let parents = parse_parents(params, cas)?;
            let schema_cid_param = params.get("schema_cid").and_then(|v| v.as_str());
            let edge_kind = parse_edge_kind(params)?;

            let kind = parse_node_kind(kind_str)?;
            let saturation_param = parse_saturation_param(params)?;
            let decay_param = parse_decay_params(params)?;

            // Edge kind is part of the content-addressed node (the source of
            // truth); apply the requested kind to every parent link.
            let parent_links: Vec<(ket_cas::Cid, ket_dag::EdgeKind)> =
                parents.iter().cloned().map(|p| (p, edge_kind)).collect();
            let dag = ket_dag::Dag::new(cas);
            let content_cid = cas.put(content.as_bytes())?;
            let mut node =
                ket_dag::DagNode::new_typed(kind, parent_links, content_cid.clone(), agent);
            if let Some(s) = schema_cid_param {
                node = node.with_schema(ket_cas::Cid::from(s));
            }
            if let Some(sat) = saturation_param {
                node = node.with_saturation(sat);
            }
            if let Some((activation, config)) = decay_param {
                node = node.with_decay(activation, config);
            }
            let node_cid = dag.put_node(&node)?;
            // Same append-only log the CLI writes: an MCP write is an event
            // like any other, and a writer that skips the log leaves silent
            // history.
            log_event(cas, "dag:create", node_cid.as_str());

            // Sync to SQL if Dolt is available
            if let Some(db) = db {
                // Derive the projection edges from the node — Dolt mirrors the
                // node; the node is the source of truth.
                let parent_refs: Vec<(&str, i32, &str)> = node
                    .parent_links()
                    .enumerate()
                    .map(|(i, (cid, k))| (cid.as_str(), i as i32, k.as_str()))
                    .collect();
                let _ = db.sync_dag_node(
                    node_cid.as_str(),
                    kind_str,
                    agent,
                    &node.timestamp,
                    content_cid.as_str(),
                    "",
                    &parent_refs,
                    node.schema_cid.as_ref().map(|c| c.as_str()),
                );
            }

            Ok(serde_json::json!({
                "node_cid": node_cid.as_str(),
                "content_cid": content_cid.as_str()
            }))
        }
        "ket_dag_lineage" => {
            let cid_str = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let dag = ket_dag::Dag::new(cas);
            let max_depth = match params.get("max_depth") {
                None | Some(Value::Null) => None,
                Some(v) => Some(v.as_u64().and_then(|d| u32::try_from(d).ok()).ok_or_else(
                    || McpError::InvalidParams("max_depth must be a non-negative integer".into()),
                )?),
            };
            let start = ket_cas::Cid::from(cid_str);
            let report = dag.lineage_report(&start, max_depth)?;
            // A start CID that is raw content has no lineage; answering with
            // an empty, "complete" chain would read as a node without
            // ancestry rather than as the wrong kind of CID.
            if report.non_node.contains(&start) {
                return Err(McpError::InvalidParams(format!(
                    "{cid_str} is raw content, not a DAG node: it has no lineage (pass a node CID; use ket_get to read content)"
                )));
            }
            let nodes: Vec<Value> = report
                .entries
                .iter()
                .map(|e| {
                    let mut obj = node_read_fields(&e.node);
                    obj.insert("cid".into(), e.cid.as_str().into());
                    obj.insert("depth".into(), e.depth.into());
                    Value::Object(obj)
                })
                .collect();
            Ok(serde_json::json!({
                "lineage": nodes,
                "complete": report.is_complete(),
                "missing": report.missing,
                "non_node_parents": report.non_node,
                "truncated": report.truncated,
            }))
        }
        "ket_invalidated" => {
            use ket_dag::propagate::{invalidated, CasChildIndex, PropagateOptions, SeedScope};
            let params = params
                .as_object()
                .ok_or_else(|| McpError::InvalidParams("arguments must be an object".into()))?;
            for key in params.keys() {
                if !matches!(
                    key.as_str(),
                    "cid" | "with_recorded_refutations" | "max_nodes" | "include_intact"
                ) {
                    return Err(McpError::InvalidParams(format!("unknown argument: {key}")));
                }
            }
            let cid = params
                .get("cid")
                .and_then(Value::as_str)
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            if !ket_cas::Cid::from(cid).is_well_formed() {
                return Err(McpError::InvalidParams(
                    "cid must be 64 lowercase hexadecimal characters".into(),
                ));
            }
            let boolean = |key: &str| -> Result<bool, McpError> {
                match params.get(key) {
                    None => Ok(false),
                    Some(value) => value
                        .as_bool()
                        .ok_or_else(|| McpError::InvalidParams(format!("{key} must be boolean"))),
                }
            };
            let max_nodes = params
                .get("max_nodes")
                .map(|v| {
                    v.as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .ok_or_else(|| {
                            McpError::InvalidParams(
                                "max_nodes must be a nonnegative integer within usize range".into(),
                            )
                        })
                })
                .transpose()?;
            let options = PropagateOptions {
                scope: if boolean("with_recorded_refutations")? {
                    SeedScope::WithRecordedRefutations
                } else {
                    SeedScope::SeedOnly
                },
                max_nodes,
                include_intact: boolean("include_intact")?,
            };
            let dag = ket_dag::Dag::new(cas);
            let index = CasChildIndex::build(cas)?;
            Ok(serde_json::to_value(invalidated(
                &dag,
                &index,
                &ket_cas::Cid::from(cid),
                &options,
            )?)?)
        }
        "ket_eval_record" => {
            use ket_dag::eval::{
                record_evaluation, Evaluation, TargetEdge, Verdict, VerifierClass,
            };
            let obj = params
                .as_object()
                .ok_or_else(|| McpError::InvalidParams("arguments must be an object".into()))?;
            for key in obj.keys() {
                if !matches!(
                    key.as_str(),
                    "target"
                        | "verifier_class"
                        | "verifier"
                        | "verdict"
                        | "evidence"
                        | "context_cid"
                        | "verifier_version_cid"
                        | "calibration_cid"
                        | "target_edge"
                        | "summary"
                        | "agent"
                ) {
                    return Err(McpError::InvalidParams(format!("unknown argument: {key}")));
                }
            }
            let req_str = |key: &str| -> Result<&str, McpError> {
                obj.get(key)
                    .and_then(Value::as_str)
                    .ok_or_else(|| McpError::InvalidParams(format!("{key} required")))
            };
            let opt_str = |key: &str| -> Result<Option<String>, McpError> {
                match obj.get(key) {
                    None | Some(Value::Null) => Ok(None),
                    Some(v) => v
                        .as_str()
                        .map(|s| Some(s.to_string()))
                        .ok_or_else(|| McpError::InvalidParams(format!("{key} must be a string"))),
                }
            };
            let target = req_str("target")?;
            let target_cid = ket_cas::Cid::from(target);
            if !target_cid.is_well_formed() {
                return Err(McpError::InvalidParams(
                    "target must be 64 lowercase hexadecimal characters".into(),
                ));
            }
            let class_str = req_str("verifier_class")?;
            let verifier_class = VerifierClass::parse(class_str).ok_or_else(|| {
                McpError::InvalidParams(format!("unknown verifier_class: {class_str}"))
            })?;
            let verifier = req_str("verifier")?;
            let verdict_str = req_str("verdict")?;
            let verdict = Verdict::parse(verdict_str).ok_or_else(|| {
                McpError::InvalidParams(format!("unknown verdict: {verdict_str}"))
            })?;
            let evidence: Vec<String> = match obj.get("evidence") {
                None => Vec::new(),
                Some(Value::Array(arr)) => arr
                    .iter()
                    .map(|v| {
                        v.as_str().map(String::from).ok_or_else(|| {
                            McpError::InvalidParams("evidence items must be strings".into())
                        })
                    })
                    .collect::<Result<_, _>>()?,
                Some(_) => {
                    return Err(McpError::InvalidParams(
                        "evidence must be an array of CID strings".into(),
                    ))
                }
            };
            let target_edge =
                match obj.get("target_edge") {
                    None | Some(Value::Null) => None,
                    Some(v) => Some(serde_json::from_value::<TargetEdge>(v.clone()).map_err(
                        |e| McpError::InvalidParams(format!("invalid target_edge: {e}")),
                    )?),
                };
            let summary = opt_str("summary")?.unwrap_or_default();
            let agent = opt_str("agent")?.unwrap_or_else(|| "mcp".to_string());

            let dag = ket_dag::Dag::new(cas);
            let target_node = dag.get_node(&target_cid)?;
            let mut eval = Evaluation::new(
                target,
                target_node.output_cid.as_str(),
                verifier_class,
                verifier,
                verdict,
                evidence,
                summary,
            );
            eval.target_edge = target_edge;
            eval.context_cid = opt_str("context_cid")?;
            eval.verifier_version_cid = opt_str("verifier_version_cid")?;
            eval.calibration_cid = opt_str("calibration_cid")?;

            let recorded = record_evaluation(&dag, &eval, &agent)?;
            // An evaluation wrapper is a DAG node like any other: log the
            // write and mirror it to SQL, as `ket_dag_link` does.
            log_event(
                cas,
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
            if let Some(db) = db {
                let node_cid = ket_cas::Cid::from(recorded.node_cid.as_str());
                let node = dag.get_node(&node_cid)?;
                let parent_refs: Vec<(&str, i32, &str)> = node
                    .parent_links()
                    .enumerate()
                    .map(|(i, (cid, k))| (cid.as_str(), i as i32, k.as_str()))
                    .collect();
                let _ = db.sync_dag_node(
                    node_cid.as_str(),
                    &node.kind.to_string(),
                    &node.agent,
                    &node.timestamp,
                    node.output_cid.as_str(),
                    "",
                    &parent_refs,
                    node.schema_cid.as_ref().map(|c| c.as_str()),
                );
            }
            Ok(serde_json::to_value(recorded)?)
        }
        "ket_dag_audit" => {
            use ket_dag::eval::{audit, audit_store, diff_audits, WarrantPolicy};
            let obj = params
                .as_object()
                .ok_or_else(|| McpError::InvalidParams("arguments must be an object".into()))?;
            for key in obj.keys() {
                if !matches!(
                    key.as_str(),
                    "cids"
                        | "all"
                        | "policy"
                        | "compare_policy"
                        | "support"
                        | "required_context_cid"
                ) {
                    return Err(McpError::InvalidParams(format!("unknown argument: {key}")));
                }
            }
            let load_pol = |spec: &str| -> Result<WarrantPolicy, McpError> {
                match spec {
                    "mechanical" => Ok(WarrantPolicy::default_mechanical()),
                    "model-consensus" => Ok(WarrantPolicy::model_consensus()),
                    other => {
                        let cid = ket_cas::Cid::from(other);
                        if cid.is_well_formed() && cas.exists(&cid) {
                            let bytes = cas.get(&cid)?;
                            Ok(WarrantPolicy::from_bytes(&bytes)?)
                        } else {
                            Err(McpError::InvalidParams(format!(
                                "unknown policy {other:?}: expected 'mechanical', 'model-consensus', or a CAS CID"
                            )))
                        }
                    }
                }
            };
            let support_override =
                match obj.get("support") {
                    None | Some(Value::Null) => None,
                    Some(v) => {
                        let s = v.as_str().ok_or_else(|| {
                            McpError::InvalidParams("support must be a string".into())
                        })?;
                        Some(ket_dag::label::SupportRule::parse(s).ok_or_else(|| {
                            McpError::InvalidParams(format!("unknown support: {s}"))
                        })?)
                    }
                };
            let req_ctx_override = match obj.get("required_context_cid") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        McpError::InvalidParams("required_context_cid must be a string".into())
                    })?;
                    if !ket_cas::Cid::from(s).is_well_formed() {
                        return Err(McpError::InvalidParams(
                            "required_context_cid must be 64 lowercase hexadecimal characters"
                                .into(),
                        ));
                    }
                    Some(s.to_string())
                }
            };
            let apply_overrides = |pol: &mut WarrantPolicy| {
                if let Some(s) = support_override {
                    pol.label_policy.support = s;
                }
                if let Some(ctx) = &req_ctx_override {
                    pol.required_context_cid = Some(ctx.clone());
                }
            };

            let all = match obj.get("all") {
                None => false,
                Some(v) => v
                    .as_bool()
                    .ok_or_else(|| McpError::InvalidParams("all must be boolean".into()))?,
            };
            let cids: Vec<ket_cas::Cid> = match obj.get("cids") {
                None => Vec::new(),
                Some(Value::Array(arr)) => arr
                    .iter()
                    .map(|v| {
                        let s = v.as_str().ok_or_else(|| {
                            McpError::InvalidParams("cids items must be strings".into())
                        })?;
                        let c = ket_cas::Cid::from(s);
                        if !c.is_well_formed() {
                            return Err(McpError::InvalidParams(format!(
                                "invalid cid in cids: {s}"
                            )));
                        }
                        Ok(c)
                    })
                    .collect::<Result<_, _>>()?,
                Some(_) => {
                    return Err(McpError::InvalidParams("cids must be an array".into()));
                }
            };
            if all && !cids.is_empty() {
                return Err(McpError::InvalidParams(
                    "pass either cids or all=true, not both".into(),
                ));
            }
            if !all && cids.is_empty() {
                return Err(McpError::InvalidParams(
                    "provide non-empty cids or all=true".into(),
                ));
            }

            let policy_spec = match obj.get("policy") {
                None | Some(Value::Null) => "mechanical",
                Some(v) => v
                    .as_str()
                    .ok_or_else(|| McpError::InvalidParams("policy must be a string".into()))?,
            };
            let mut pol_a = load_pol(policy_spec)?;
            apply_overrides(&mut pol_a);

            let dag = ket_dag::Dag::new(cas);
            let rep_a = if all {
                audit_store(&dag, &pol_a)?
            } else {
                audit(&dag, &cids, &pol_a)?
            };

            if let Some(cmp_v) = obj.get("compare_policy").filter(|v| !v.is_null()) {
                let cmp_spec = cmp_v.as_str().ok_or_else(|| {
                    McpError::InvalidParams("compare_policy must be a string".into())
                })?;
                let mut pol_b = load_pol(cmp_spec)?;
                apply_overrides(&mut pol_b);
                let rep_b = if all {
                    audit_store(&dag, &pol_b)?
                } else {
                    audit(&dag, &cids, &pol_b)?
                };
                Ok(serde_json::to_value(diff_audits(&rep_a, &rep_b))?)
            } else {
                Ok(serde_json::to_value(rep_a)?)
            }
        }
        "ket_label" => {
            let params = strict_object(params, &["cids", "all", "support", "ignore_attacks_by"])?;
            let policy = label_policy(params)?;
            let all = match params.get("all") {
                None => false,
                Some(v) => v
                    .as_bool()
                    .ok_or_else(|| McpError::InvalidParams("all must be boolean".into()))?,
            };
            let dag = ket_dag::Dag::new(cas);
            let report = match (all, params.get("cids")) {
                (true, Some(_)) => {
                    return Err(McpError::InvalidParams("give cids or all, not both".into()))
                }
                (true, None) => ket_dag::label::label_store(&dag, &policy)?,
                (false, _) => ket_dag::label::label(&dag, &cid_list(params, "cids")?, &policy)?,
            };
            Ok(serde_json::to_value(report)?)
        }
        "ket_consistent" => {
            let params = strict_object(params, &["a", "b", "support", "ignore_attacks_by"])?;
            let policy = label_policy(params)?;
            let dag = ket_dag::Dag::new(cas);
            Ok(serde_json::to_value(ket_dag::label::consistency(
                &dag,
                &cid_list(params, "a")?,
                &cid_list(params, "b")?,
                &policy,
            )?)?)
        }
        "ket_check_drift" => {
            let path = params["path"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("path required".into()))?;
            let expected = params["expected_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("expected_cid required".into()))?;
            let actual = ket_cas::hash_file(std::path::Path::new(path))?;
            Ok(serde_json::json!({
                "drifted": actual.as_str() != expected,
                "expected_cid": expected,
                "actual_cid": actual.as_str(),
            }))
        }
        "ket_query_cdom" => {
            let query = params["query"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("query required".into()))?;
            let path = params["path"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("path required".into()))?;
            let symbols = ket_cdom::parse_file(std::path::Path::new(path))?;
            let matches = ket_cdom::query_symbols(&symbols, query);
            let results: Vec<Value> = matches
                .iter()
                .map(|s| {
                    serde_json::json!({
                        "name": s.name,
                        "kind": s.kind.to_string(),
                        "start_line": s.start_line,
                        "end_line": s.end_line,
                    })
                })
                .collect();
            Ok(serde_json::json!({ "symbols": results }))
        }
        "ket_store_reasoning" => {
            let content = params["content"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("content required".into()))?;
            let agent = params["agent"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("agent required".into()))?;
            let parents = parse_parents(params, cas)?;
            let schema_cid_param = params.get("schema_cid").and_then(|v| v.as_str());
            let edge_kind = parse_edge_kind(params)?;
            let saturation_param = parse_saturation_param(params)?;
            let decay_param = parse_decay_params(params)?;

            // Edge kind is part of the content-addressed node (the source of
            // truth); apply the requested kind to every parent link.
            let parent_links: Vec<(ket_cas::Cid, ket_dag::EdgeKind)> =
                parents.iter().cloned().map(|p| (p, edge_kind)).collect();
            let dag = ket_dag::Dag::new(cas);
            let content_cid = cas.put(content.as_bytes())?;
            let mut node = ket_dag::DagNode::new_typed(
                ket_dag::NodeKind::Reasoning,
                parent_links,
                content_cid.clone(),
                agent,
            );
            if let Some(s) = schema_cid_param {
                node = node.with_schema(ket_cas::Cid::from(s));
            }
            if let Some(sat) = saturation_param {
                node = node.with_saturation(sat);
            }
            if let Some((activation, config)) = decay_param {
                node = node.with_decay(activation, config);
            }
            let node_cid = dag.put_node(&node)?;
            // Same append-only log the CLI writes: an MCP write is an event
            // like any other, and a writer that skips the log leaves silent
            // history.
            log_event(cas, "dag:create", node_cid.as_str());

            // Sync to SQL if Dolt is available
            if let Some(db) = db {
                // Derive the projection edges from the node — Dolt mirrors the
                // node; the node is the source of truth.
                let parent_refs: Vec<(&str, i32, &str)> = node
                    .parent_links()
                    .enumerate()
                    .map(|(i, (cid, k))| (cid.as_str(), i as i32, k.as_str()))
                    .collect();
                let _ = db.sync_dag_node(
                    node_cid.as_str(),
                    "reasoning",
                    agent,
                    &node.timestamp,
                    content_cid.as_str(),
                    "",
                    &parent_refs,
                    node.schema_cid.as_ref().map(|c| c.as_str()),
                );
            }

            Ok(serde_json::json!({ "node_cid": node_cid.as_str() }))
        }
        "ket_create_subtask" => {
            let db = db.ok_or_else(|| {
                McpError::InvalidParams("ket_create_subtask requires Dolt (see ket README)".into())
            })?;
            let title = params["title"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("title required".into()))?;
            let created_by = params["created_by"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("created_by required".into()))?;
            let parent_task = params.get("parent_task").and_then(|v| v.as_str());

            let orch = ket_agent::Orchestrator::new(cas, db);
            let task_id = orch.create_task(title, created_by, parent_task, None)?;
            Ok(serde_json::json!({ "task_id": task_id }))
        }
        "ket_get_reasoning" => {
            let cid_str = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let cid = ket_cas::Cid::from(cid_str);
            // Both reads are verified: the node bytes and the content they
            // point to are hashed here, because the caller cannot.
            let data = cas.get_verified(&cid)?;
            // Try to parse as a DAG node, otherwise return raw content
            match ket_dag::DagNode::from_bytes(&data) {
                Ok(node) => {
                    let (content, encoding) = encode_content(cas.get_verified(&node.output_cid)?);
                    let mut obj = node_read_fields(&node);
                    obj.insert("content".into(), content.into());
                    obj.insert("encoding".into(), encoding.into());
                    obj.insert("verified".into(), true.into());
                    // Always a string: existing callers read "" as "no schema".
                    obj.entry("schema_cid").or_insert_with(|| "".into());
                    Ok(Value::Object(obj))
                }
                Err(_) => {
                    let (content, encoding) = encode_content(data);
                    Ok(serde_json::json!({
                        "content": content,
                        "encoding": encoding,
                        "verified": true,
                    }))
                }
            }
        }
        "ket_calibrate" => {
            let db = db.ok_or_else(|| {
                McpError::InvalidParams("ket_calibrate requires Dolt (see ket README)".into())
            })?;
            let root_cid = params["root_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("root_cid required".into()))?;
            let max_cost = params
                .get("max_cost")
                .and_then(|v| v.as_f64())
                .unwrap_or(50.0);
            let max_depth = params
                .get("max_depth")
                .and_then(|v| v.as_u64())
                .unwrap_or(20) as u32;
            let max_tier3 = params
                .get("max_tier3")
                .and_then(|v| v.as_u64())
                .unwrap_or(5) as u32;

            let dag = ket_dag::Dag::new(cas);
            let constraints = ket_opt::Constraints {
                max_cost,
                max_depth,
                max_tier3_calls: max_tier3,
            };
            let cid = ket_cas::Cid::from(root_cid);
            let (node_cid, result) = ket_opt::calibrate(cas, &dag, db, &cid, &constraints, "mcp")?;
            // A calibration is a DAG write; log it like every other MCP write.
            log_event(cas, "calibrate", node_cid.as_str());

            Ok(serde_json::json!({
                "node_cid": node_cid.as_str(),
                "result": result,
            }))
        }
        "ket_score" => {
            let db = db.ok_or_else(|| {
                McpError::InvalidParams("ket_score requires Dolt (see ket README)".into())
            })?;
            let node_cid = params["node_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("node_cid required".into()))?;
            let agent = params["agent"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("agent required".into()))?;
            let scorer = params["scorer"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("scorer required".into()))?;
            let dimension = params["dimension"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("dimension required".into()))?;
            let value = params["value"]
                .as_f64()
                .ok_or_else(|| McpError::InvalidParams("value required".into()))?;
            let evidence = params
                .get("evidence")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            let dim = ket_score::Dimension::parse(dimension)?;
            let score = ket_score::Score::new(
                ket_cas::Cid::from(node_cid),
                agent,
                scorer,
                dim,
                value,
                evidence,
            )?;

            let engine = ket_score::ScoringEngine::new(db);
            engine.record(&score)?;
            Ok(serde_json::json!({ "recorded": true }))
        }
        "ket_schema_stats" => {
            let schema_cid = params["schema_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("schema_cid required".into()))?;
            let dag = ket_dag::Dag::new(cas);
            let (total, unique) = dag.schema_stats(&ket_cas::Cid::from(schema_cid))?;
            let dedup_ratio = if unique > 0 {
                format!("{:.2}", total as f64 / unique as f64)
            } else {
                "N/A".to_string()
            };
            Ok(serde_json::json!({
                "total_nodes": total,
                "unique_outputs": unique,
                "dedup_ratio": dedup_ratio,
            }))
        }
        "ket_dag_ls" => {
            let kind_filter = params.get("kind").and_then(|v| v.as_str());
            let limit = params.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;

            let dag = ket_dag::Dag::new(cas);
            let cids = cas.list()?;
            let mut nodes = Vec::new();

            for cid in &cids {
                if nodes.len() >= limit {
                    break;
                }
                if let Ok(node) = dag.get_node(cid) {
                    if let Some(filter) = kind_filter {
                        if node.kind.to_string() != filter {
                            continue;
                        }
                    }
                    let mut obj = node_read_fields(&node);
                    obj.insert("cid".into(), cid.as_str().into());
                    nodes.push(Value::Object(obj));
                }
            }

            Ok(serde_json::json!({ "nodes": nodes }))
        }
        "ket_status" => {
            let cas_blobs = cas.list()?.len();

            // Count valid DAG nodes
            let dag = ket_dag::Dag::new(cas);
            let cids = cas.list()?;
            let dag_nodes = cids.iter().filter(|c| dag.get_node(c).is_ok()).count();

            let has_dolt = db.is_some();
            let dolt_stats = if let Some(db) = db {
                db.stats().ok().map(|s| serde_json::json!(s))
            } else {
                None
            };

            Ok(serde_json::json!({
                "cas_blobs": cas_blobs,
                "dag_nodes": dag_nodes,
                "has_dolt": has_dolt,
                "dolt_stats": dolt_stats,
            }))
        }
        "ket_search" => {
            let query = params["query"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("query required".into()))?;
            let limit = params.get("limit").and_then(|v| v.as_u64()).unwrap_or(20) as usize;

            let cids = cas.list()?;
            let query_lower = query.to_lowercase();
            let mut results = Vec::new();

            for cid in &cids {
                if results.len() >= limit {
                    break;
                }
                if let Ok(data) = cas.get(cid) {
                    if let Ok(text) = std::str::from_utf8(&data) {
                        if text.to_lowercase().contains(&query_lower) {
                            let snippet = if text.len() > 200 {
                                format!("{}...", &text[..200])
                            } else {
                                text.to_string()
                            };
                            results.push(serde_json::json!({
                                "cid": cid.as_str(),
                                "snippet": snippet,
                            }));
                        }
                    }
                }
            }

            Ok(serde_json::json!({ "results": results }))
        }
        "decay_status" => {
            let cid_str = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let elapsed_secs = params
                .get("elapsed_secs")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);

            let dag = ket_dag::Dag::new(cas);
            let node = dag.get_node(&ket_cas::Cid::from(cid_str))?;
            let stored_activation = node.activation.unwrap_or(1.0);
            let decayed = node.decayed_activation(elapsed_secs);

            Ok(serde_json::json!({
                "cid": cid_str,
                "stored_activation": stored_activation,
                "decay_adjusted_activation": decayed,
                "elapsed_secs": elapsed_secs,
                "half_life_secs": node.decay_config.as_ref().map(|c| c.half_life_secs),
                "activation_floor": node.decay_config.as_ref().map(|c| c.activation_floor),
                "has_decay": node.decay_config.is_some(),
            }))
        }
        "ket_soft_link" => {
            let db =
                db.ok_or_else(|| McpError::InvalidParams("ket_soft_link requires Dolt".into()))?;
            let from_cid = params["from_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("from_cid required".into()))?;
            let to_cid = params["to_cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("to_cid required".into()))?;
            let relation = params["relation"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("relation required".into()))?;
            db.insert_soft_link(from_cid, to_cid, relation)?;
            Ok(serde_json::json!({
                "created": true,
                "from_cid": from_cid,
                "to_cid": to_cid,
                "relation": relation,
            }))
        }
        "ket_soft_link_query" => {
            let db = db.ok_or_else(|| {
                McpError::InvalidParams("ket_soft_link_query requires Dolt".into())
            })?;
            let cid = params["cid"]
                .as_str()
                .ok_or_else(|| McpError::InvalidParams("cid required".into()))?;
            let direction = params
                .get("direction")
                .and_then(|v| v.as_str())
                .unwrap_or("both");
            let relation_filter = params.get("relation").and_then(|v| v.as_str());
            let csv = match direction {
                "from" => db.soft_links_from(cid)?,
                "to" => db.soft_links_to(cid)?,
                _ => db.soft_links_for(cid)?,
            };
            let links = parse_soft_links_csv(&csv, direction, relation_filter);
            Ok(serde_json::json!({ "links": links, "cid": cid, "direction": direction }))
        }
        _ => Err(McpError::UnknownTool(tool_name.to_string())),
    }
}

/// Handle a JSON-RPC request (MCP protocol).
pub fn handle_jsonrpc(
    request: &JsonRpcRequest,
    cas: &ket_cas::Store,
    db: Option<&ket_sql::DoltDb>,
) -> JsonRpcResponse {
    match request.method.as_str() {
        "initialize" => JsonRpcResponse {
            jsonrpc: "2.0".into(),
            id: request.id.clone(),
            result: Some(serde_json::json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "ket",
                    "version": env!("CARGO_PKG_VERSION")
                }
            })),
            error: None,
        },
        "tools/list" => {
            let tools = tool_descriptors();
            JsonRpcResponse {
                jsonrpc: "2.0".into(),
                id: request.id.clone(),
                result: Some(serde_json::json!({ "tools": tools })),
                error: None,
            }
        }
        "tools/call" => {
            let tool_name = request.params["name"].as_str().unwrap_or("");
            let arguments = request
                .params
                .get("arguments")
                .cloned()
                .unwrap_or(Value::Object(Default::default()));

            match handle_tool_call(tool_name, &arguments, cas, db) {
                Ok(result) => JsonRpcResponse {
                    jsonrpc: "2.0".into(),
                    id: request.id.clone(),
                    result: Some(serde_json::json!({
                        "content": [{ "type": "text", "text": result.to_string() }]
                    })),
                    error: None,
                },
                Err(e) => JsonRpcResponse {
                    jsonrpc: "2.0".into(),
                    id: request.id.clone(),
                    result: None,
                    error: Some(JsonRpcError {
                        code: -32603,
                        message: e.to_string(),
                    }),
                },
            }
        }
        "notifications/initialized" => JsonRpcResponse {
            jsonrpc: "2.0".into(),
            id: request.id.clone(),
            result: Some(Value::Null),
            error: None,
        },
        _ => JsonRpcResponse {
            jsonrpc: "2.0".into(),
            id: request.id.clone(),
            result: None,
            error: Some(JsonRpcError {
                code: -32601,
                message: format!("Method not found: {}", request.method),
            }),
        },
    }
}

/// Parse soft_links CSV rows into JSON objects.
///
/// Column layout by direction:
/// - "both": from_cid, to_cid, relation, created_at
/// - "from": to_cid, relation, created_at
/// - "to":   from_cid, relation, created_at
fn parse_soft_links_csv(
    csv: &str,
    direction: &str,
    relation_filter: Option<&str>,
) -> Vec<serde_json::Value> {
    let mut lines = csv.lines();
    let _header = lines.next();
    let mut links = Vec::new();
    for line in lines {
        let cols: Vec<&str> = line.splitn(4, ',').collect();
        let (from, to, rel, ts) = match direction {
            "from" if cols.len() >= 3 => ("", cols[0], cols[1], cols.get(2).copied().unwrap_or("")),
            "to" if cols.len() >= 3 => (cols[0], "", cols[1], cols.get(2).copied().unwrap_or("")),
            _ if cols.len() >= 4 => (cols[0], cols[1], cols[2], cols[3]),
            _ => continue,
        };
        if let Some(filter) = relation_filter {
            if rel.trim() != filter {
                continue;
            }
        }
        let mut obj = serde_json::json!({ "relation": rel.trim(), "created_at": ts.trim() });
        if !from.is_empty() {
            obj["from_cid"] = serde_json::json!(from.trim());
        }
        if !to.is_empty() {
            obj["to_cid"] = serde_json::json!(to.trim());
        }
        links.push(obj);
    }
    links
}

fn parse_node_kind(s: &str) -> Result<ket_dag::NodeKind, McpError> {
    match s {
        "memory" => Ok(ket_dag::NodeKind::Memory),
        "code" => Ok(ket_dag::NodeKind::Code),
        "reasoning" => Ok(ket_dag::NodeKind::Reasoning),
        "task" => Ok(ket_dag::NodeKind::Task),
        "cdom" => Ok(ket_dag::NodeKind::Cdom),
        "score" => Ok(ket_dag::NodeKind::Score),
        "context" => Ok(ket_dag::NodeKind::Context),
        _ => Err(McpError::InvalidParams(format!("Unknown node kind: {s}"))),
    }
}

/// Run the MCP server loop on stdio (synchronous, line-delimited JSON-RPC).
pub fn run_stdio_server(
    cas: &ket_cas::Store,
    db: Option<&ket_sql::DoltDb>,
) -> Result<(), McpError> {
    use std::io::{BufRead, BufReader, Write};

    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    let reader = BufReader::new(stdin.lock());

    for line in reader.lines() {
        let line = line?;
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        let response = match serde_json::from_str::<JsonRpcRequest>(&line) {
            Ok(request) => handle_jsonrpc(&request, cas, db),
            Err(e) => JsonRpcResponse {
                jsonrpc: "2.0".into(),
                id: None,
                result: None,
                error: Some(JsonRpcError {
                    code: -32700,
                    message: format!("Parse error: {e}"),
                }),
            },
        };

        let response_json = serde_json::to_string(&response)?;
        writeln!(stdout, "{response_json}").map_err(McpError::Io)?;
        stdout.flush().map_err(McpError::Io)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn scratch_cas(tag: &str) -> (ket_cas::Store, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("ket-mcp-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cas = ket_cas::Store::init(&dir.join(".ket").join("cas")).unwrap();
        (cas, dir)
    }

    fn call(cas: &ket_cas::Store, tool: &str, params: Value) -> Result<Value, McpError> {
        handle_tool_call(tool, &params, cas, None)
    }

    /// What the write tools seal must come back from the read tools: an
    /// agent that records "this only *proposes* its parent, at 0.3" has told
    /// the next reader nothing if lineage returns a bare parent list.
    #[test]
    fn edge_kind_and_saturation_round_trip_through_every_read_tool() {
        let (cas, dir) = scratch_cas("roundtrip");
        let root = call(
            &cas,
            "ket_dag_link",
            json!({ "content": "measurement", "kind": "memory", "agent": "a" }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();
        let child = call(
            &cas,
            "ket_store_reasoning",
            json!({
                "content": "maybe X", "agent": "b", "parents": [root],
                "edge_kind": "proposes", "saturation": 0.3,
            }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();

        let lineage = call(&cas, "ket_dag_lineage", json!({ "cid": child })).unwrap();
        assert_eq!(lineage["complete"], json!(true), "{lineage}");
        assert_eq!(lineage["missing"], json!([]));
        let nodes = lineage["lineage"].as_array().unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0]["cid"], json!(child));
        assert_eq!(nodes[0]["parents"], json!([root]));
        assert_eq!(nodes[0]["parent_kinds"], json!(["proposes"]));
        assert!((nodes[0]["saturation"].as_f64().unwrap() - 0.3).abs() < 1e-6);
        assert_eq!(nodes[0]["depth"], json!(0));
        // The untyped root: no parents, no declared saturation.
        assert_eq!(nodes[1]["parent_kinds"], json!([]));
        assert!(nodes[1].get("saturation").is_none());
        assert_eq!(nodes[1]["depth"], json!(1));

        let got = call(&cas, "ket_get_reasoning", json!({ "cid": child })).unwrap();
        assert_eq!(got["content"], json!("maybe X"));
        assert_eq!(got["parents"], json!([root]));
        assert_eq!(got["parent_kinds"], json!(["proposes"]));
        assert!((got["saturation"].as_f64().unwrap() - 0.3).abs() < 1e-6);
        assert_eq!(got["verified"], json!(true));
        assert_eq!(got["schema_cid"], json!(""));

        let ls = call(&cas, "ket_dag_ls", json!({ "kind": "reasoning" })).unwrap();
        let listed = &ls["nodes"].as_array().unwrap()[0];
        assert_eq!(listed["cid"], json!(child));
        assert_eq!(listed["parent_kinds"], json!(["proposes"]));
        assert!((listed["saturation"].as_f64().unwrap() - 0.3).abs() < 1e-6);

        // An untyped edge reads back as the default kind, not as nothing.
        let plain = call(
            &cas,
            "ket_store_reasoning",
            json!({ "content": "so Y", "agent": "b", "parents": [root] }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();
        let got = call(&cas, "ket_get_reasoning", json!({ "cid": plain })).unwrap();
        assert_eq!(got["parent_kinds"], json!(["derives"]));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The model cannot hash. Bytes that no longer match their CID must be
    /// refused at the read, not left to a separate verify call.
    #[test]
    fn corrupted_blobs_are_refused_on_read() {
        let (cas, dir) = scratch_cas("corrupt");
        let link = call(
            &cas,
            "ket_store_reasoning",
            json!({ "content": "the conclusion", "agent": "a" }),
        )
        .unwrap();
        let node_cid = link["node_cid"].as_str().unwrap().to_string();
        let node = ket_dag::Dag::new(&cas)
            .get_node(&ket_cas::Cid::from(node_cid.as_str()))
            .unwrap();
        let content_cid = node.output_cid.as_str().to_string();

        let ok = call(&cas, "ket_get", json!({ "cid": content_cid })).unwrap();
        assert_eq!(ok["content"], json!("the conclusion"));
        assert_eq!(ok["verified"], json!(true));
        assert_eq!(ok["encoding"], json!("utf8"));

        std::fs::write(cas.root().join(&content_cid), b"the opposite conclusion").unwrap();

        let err = call(&cas, "ket_get", json!({ "cid": content_cid })).unwrap_err();
        assert!(err.to_string().contains("Integrity"), "{err}");
        // The node itself is intact, but the content it points to is not:
        // unwrapping it must refuse too.
        let err = call(&cas, "ket_get_reasoning", json!({ "cid": node_cid })).unwrap_err();
        assert!(err.to_string().contains("Integrity"), "{err}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A deleted ancestor used to produce a shorter chain that looked whole.
    #[test]
    fn lineage_lists_missing_ancestors_instead_of_omitting_them() {
        let (cas, dir) = scratch_cas("missing");
        let mk = |content: &str, parents: Value| {
            call(
                &cas,
                "ket_dag_link",
                json!({ "content": content, "kind": "memory", "agent": "a", "parents": parents }),
            )
            .unwrap()["node_cid"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let grandparent = mk("g", json!([]));
        let parent = mk("p", json!([grandparent]));
        // A raw content blob as a second parent is a legitimate leaf.
        let raw = call(&cas, "ket_put", json!({ "content": "raw source" })).unwrap()["cid"]
            .as_str()
            .unwrap()
            .to_string();
        let child = mk("c", json!([parent, raw]));

        std::fs::remove_file(cas.root().join(&parent)).unwrap();

        let lineage = call(&cas, "ket_dag_lineage", json!({ "cid": child })).unwrap();
        assert_eq!(lineage["complete"], json!(false), "{lineage}");
        assert_eq!(lineage["missing"], json!([parent]));
        assert_eq!(lineage["non_node_parents"], json!([raw]));
        // Only the child is reachable; the grandparent is behind the gap.
        assert_eq!(lineage["lineage"].as_array().unwrap().len(), 1);

        // A start CID that is itself absent is reported, not an empty success.
        let gone = call(&cas, "ket_dag_lineage", json!({ "cid": parent })).unwrap();
        assert_eq!(gone["lineage"], json!([]));
        assert_eq!(gone["missing"], json!([parent]));
        assert_eq!(gone["complete"], json!(false));

        // A start CID that is raw content is the wrong kind of CID, not a
        // node with an empty, complete ancestry.
        let err = call(&cas, "ket_dag_lineage", json!({ "cid": raw })).unwrap_err();
        assert!(err.to_string().contains("not a DAG node"), "{err}");

        // A depth bound that hides a node is not a complete answer either.
        let tip = mk("tip", json!([grandparent]));
        let bounded = call(
            &cas,
            "ket_dag_lineage",
            json!({ "cid": tip, "max_depth": 0 }),
        )
        .unwrap();
        assert_eq!(bounded["truncated"], json!(true));
        assert_eq!(bounded["complete"], json!(false));
        // Bounded at the child, the parents just past the bound are still
        // accounted for: one absent, one raw content, nothing hidden.
        let bounded = call(
            &cas,
            "ket_dag_lineage",
            json!({ "cid": child, "max_depth": 0 }),
        )
        .unwrap();
        assert_eq!(bounded["truncated"], json!(false));
        assert_eq!(bounded["missing"], json!([parent]));
        assert_eq!(bounded["non_node_parents"], json!([raw]));
        assert_eq!(bounded["complete"], json!(false));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_returns_binary_as_base64_and_drift_reports_both_cids() {
        let (cas, dir) = scratch_cas("binary");
        let bytes = [0xffu8, 0xfe, 0x00, 0x80];
        let cid = cas.put(&bytes).unwrap();
        let got = call(&cas, "ket_get", json!({ "cid": cid.as_str() })).unwrap();
        assert_eq!(got["encoding"], json!("base64"));
        assert_eq!(got["content"], json!("//4AgA=="));

        let file = dir.join("tracked.txt");
        std::fs::write(&file, "v1").unwrap();
        let v1 = ket_cas::hash_bytes(b"v1");
        let same = call(
            &cas,
            "ket_check_drift",
            json!({ "path": file.to_str().unwrap(), "expected_cid": v1.as_str() }),
        )
        .unwrap();
        assert_eq!(same["drifted"], json!(false));
        std::fs::write(&file, "v2").unwrap();
        let moved = call(
            &cas,
            "ket_check_drift",
            json!({ "path": file.to_str().unwrap(), "expected_cid": v1.as_str() }),
        )
        .unwrap();
        assert_eq!(moved["drifted"], json!(true));
        assert_eq!(moved["expected_cid"], json!(v1.as_str()));
        assert_eq!(
            moved["actual_cid"],
            json!(ket_cas::hash_bytes(b"v2").as_str())
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// MCP writes are events: they must land in the same `.ket/log` the CLI
    /// appends to, or an agent's memory has history the log doesn't show.
    #[test]
    fn mcp_writes_append_to_the_shared_mutation_log() {
        let dir = std::env::temp_dir().join(format!("ket-mcp-log-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ket_home = dir.join(".ket");
        let cas = ket_cas::Store::init(&ket_home.join("cas")).unwrap();

        let put = handle_tool_call("ket_put", &json!({ "content": "hello" }), &cas, None).unwrap();
        let cid = put["cid"].as_str().unwrap().to_string();
        let link = handle_tool_call(
            "ket_dag_link",
            &json!({ "content": "a memory", "kind": "memory", "agent": "claude" }),
            &cas,
            None,
        )
        .unwrap();
        let node_cid = link["node_cid"].as_str().unwrap().to_string();

        let log = std::fs::read_to_string(ket_home.join("log")).unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "one line per write: {log:?}");
        assert!(lines[0].contains(&format!("| put | mcp -> {cid}")), "{log}");
        assert!(
            lines[1].contains(&format!("| dag:create | {node_cid}")),
            "{log}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A resolution edge with a typo must be an error, never a silent
    /// `derives`; a parent that is malformed or absent must never be sealed.
    #[test]
    fn dag_link_rejects_unknown_edge_kind_and_bad_parents() {
        let dir = std::env::temp_dir().join(format!("ket-mcp-strict-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cas = ket_cas::Store::init(&dir.join(".ket").join("cas")).unwrap();
        let base = handle_tool_call(
            "ket_dag_link",
            &json!({ "content": "claim", "kind": "memory", "agent": "a" }),
            &cas,
            None,
        )
        .unwrap();
        let base_cid = base["node_cid"].as_str().unwrap().to_string();

        let typo = handle_tool_call(
            "ket_dag_link",
            &json!({ "content": "fix", "kind": "memory", "agent": "a",
                     "parents": [base_cid], "edge_kind": "supercedes" }),
            &cas,
            None,
        );
        assert!(
            matches!(typo, Err(McpError::InvalidParams(ref m)) if m.contains("supercedes")),
            "{typo:?}"
        );

        for bad in ["a€€€€", "", "deadbeef", &"0".repeat(64)] {
            let r = handle_tool_call(
                "ket_dag_link",
                &json!({ "content": "x", "kind": "memory", "agent": "a", "parents": [bad] }),
                &cas,
                None,
            );
            assert!(
                matches!(r, Err(McpError::InvalidParams(_))),
                "{bad:?}: {r:?}"
            );
        }
        let r = handle_tool_call(
            "ket_dag_link",
            &json!({ "content": "x", "kind": "memory", "agent": "a", "parents": [42] }),
            &cas,
            None,
        );
        assert!(
            matches!(r, Err(McpError::InvalidParams(_))),
            "non-string parent: {r:?}"
        );

        // Only the one good node exists: nothing bad was sealed.
        assert_eq!(cas.list().unwrap().len(), 2, "content blob + node blob");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn saturation_absent_is_none() {
        assert!(parse_saturation_param(&json!({})).unwrap().is_none());
        assert!(parse_saturation_param(&json!({ "saturation": null }))
            .unwrap()
            .is_none());
    }

    #[test]
    fn saturation_in_range_accepted() {
        assert_eq!(
            parse_saturation_param(&json!({ "saturation": 0.0 })).unwrap(),
            Some(0.0)
        );
        assert_eq!(
            parse_saturation_param(&json!({ "saturation": 1.0 })).unwrap(),
            Some(1.0)
        );
        assert_eq!(
            parse_saturation_param(&json!({ "saturation": 0.5 })).unwrap(),
            Some(0.5)
        );
    }

    #[test]
    fn saturation_out_of_range_rejected() {
        assert!(parse_saturation_param(&json!({ "saturation": -0.1 })).is_err());
        assert!(parse_saturation_param(&json!({ "saturation": 1.1 })).is_err());
        assert!(parse_saturation_param(&json!({ "saturation": 2.0 })).is_err());
    }

    #[test]
    fn saturation_non_numeric_rejected() {
        assert!(parse_saturation_param(&json!({ "saturation": "0.5" })).is_err());
        assert!(parse_saturation_param(&json!({ "saturation": true })).is_err());
    }

    #[test]
    fn decay_absent_is_none() {
        assert!(parse_decay_params(&json!({})).unwrap().is_none());
        assert!(parse_decay_params(&json!({ "activation": 1.0 }))
            .unwrap()
            .is_none());
    }

    #[test]
    fn decay_with_half_life_uses_defaults() {
        let (activation, config) = parse_decay_params(&json!({ "half_life_secs": 60.0 }))
            .unwrap()
            .unwrap();
        assert_eq!(activation, 1.0);
        assert_eq!(config.half_life_secs, 60.0);
        assert_eq!(config.activation_floor, 0.0);
    }

    #[test]
    fn decay_full_params_accepted() {
        let (activation, config) = parse_decay_params(&json!({
            "activation": 2.5,
            "half_life_secs": 120.0,
            "activation_floor": 0.1,
        }))
        .unwrap()
        .unwrap();
        assert_eq!(activation, 2.5);
        assert_eq!(config.half_life_secs, 120.0);
        assert_eq!(config.activation_floor, 0.1);
    }

    #[test]
    fn decay_non_positive_half_life_rejected() {
        assert!(parse_decay_params(&json!({ "half_life_secs": 0.0 })).is_err());
        assert!(parse_decay_params(&json!({ "half_life_secs": -1.0 })).is_err());
    }

    #[test]
    fn decay_non_numeric_rejected() {
        assert!(parse_decay_params(&json!({ "half_life_secs": "60" })).is_err());
        assert!(parse_decay_params(&json!({ "half_life_secs": true })).is_err());
        assert!(parse_decay_params(&json!({
            "half_life_secs": 60.0,
            "activation": "1.0",
        }))
        .is_err());
    }

    #[test]
    fn decay_negative_activation_rejected() {
        assert!(parse_decay_params(&json!({
            "half_life_secs": 60.0,
            "activation": -0.5,
        }))
        .is_err());
    }

    #[test]
    fn decay_floor_above_activation_rejected() {
        assert!(parse_decay_params(&json!({
            "half_life_secs": 60.0,
            "activation": 0.5,
            "activation_floor": 0.6,
        }))
        .is_err());
    }

    #[test]
    fn eval_record_and_dag_audit_roundtrip_and_policy_replay_diff() {
        let (cas, dir) = scratch_cas("eval_audit");
        let a = call(
            &cas,
            "ket_store_reasoning",
            json!({ "content": "premise A", "agent": "claude" }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();
        let b = call(
            &cas,
            "ket_store_reasoning",
            json!({
                "content": "conclusion B",
                "agent": "codex",
                "parents": [a],
                "edge_kind": "grounds",
            }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();

        // Uncalibrated model failure stays visible without flipping standing under mechanical policy.
        let rec = call(
            &cas,
            "ket_eval_record",
            json!({
                "target": a,
                "verifier_class": "model",
                "verifier": "judge:v1",
                "verdict": "fail",
                "summary": "looks risky",
            }),
        )
        .unwrap();
        assert!(rec["node_cid"].as_str().unwrap().len() == 64);

        let audit_mech = call(
            &cas,
            "ket_dag_audit",
            json!({ "cids": [b], "policy": "mechanical" }),
        )
        .unwrap();
        assert_eq!(audit_mech["schema"], json!("ket.audit/v1"));
        assert_eq!(audit_mech["counts"]["standing_model_only"], json!(1));
        assert_eq!(audit_mech["counts"]["invalidated"], json!(0));

        // Offline policy-replay diff: mechanical vs model-consensus flips both A and B.
        let diff = call(
            &cas,
            "ket_dag_audit",
            json!({
                "cids": [b],
                "policy": "mechanical",
                "compare_policy": "model-consensus",
            }),
        )
        .unwrap();
        assert_eq!(diff["schema"], json!("ket.audit-diff/v1"));
        assert_eq!(diff["changed_count"], json!(2));

        // Mechanical fail promotes and cascades out to B.
        call(
            &cas,
            "ket_eval_record",
            json!({
                "target": a,
                "verifier_class": "mechanical",
                "verifier": "cargo-test",
                "verdict": "fail",
                "summary": "unit test failed",
            }),
        )
        .unwrap();
        let audit_after = call(&cas, "ket_dag_audit", json!({ "all": true })).unwrap();
        assert_eq!(audit_after["counts"]["invalidated"], json!(2));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A tool call that writes adds exactly one log line, whatever text the
    /// client puts in its free-text arguments. `ket_eval_record` logs the
    /// caller's `agent`; a newline there used to start a second line that
    /// read as a separate, well-formed entry.
    #[test]
    fn caller_text_cannot_forge_a_log_entry() {
        let (cas, dir) = scratch_cas("log_forgery");
        let log = ket_cas::log::log_path_for(&cas);
        let lines = || {
            std::fs::read_to_string(&log)
                .unwrap_or_default()
                .lines()
                .count()
        };
        let target = call(
            &cas,
            "ket_dag_link",
            json!({ "content": "claim", "kind": "reasoning", "agent": "a" }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();

        for brk in ["\n", "\r\n", "\r", "\u{85}", "\u{2028}"] {
            let evil = format!("x{brk}1999-01-01T00:00:00Z | dag:create | forged-entry");
            let writes = [
                (
                    "ket_eval_record",
                    json!({
                        "target": target, "verifier_class": "model", "verdict": "pass",
                        "verifier": evil, "summary": evil, "agent": evil,
                    }),
                ),
                (
                    "ket_dag_link",
                    json!({ "content": evil, "kind": "reasoning", "agent": evil }),
                ),
                (
                    "ket_store_reasoning",
                    json!({ "content": evil, "agent": evil }),
                ),
                ("ket_put", json!({ "content": evil })),
            ];
            for (tool, params) in writes {
                let before = lines();
                call(&cas, tool, params).unwrap();
                assert_eq!(lines(), before + 1, "{tool} with {brk:?}");
            }
        }

        let text = std::fs::read_to_string(&log).unwrap();
        assert!(text.lines().all(|l| !l.starts_with("1999-")), "{text}");
        let entries = ket_cas::log::read(&log, usize::MAX).unwrap();
        assert!(entries.iter().all(|e| !e.detail.contains("forged-entry")
            || (e.event == "eval:record" && e.detail.starts_with("node="))));
        assert!(text.contains("agent=x\\n1999-01-01T00:00:00Z | dag:create | forged-entry"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eval_record_rejects_unknown_params_and_invalid_class() {
        let (cas, dir) = scratch_cas("eval_reject");
        let a = call(
            &cas,
            "ket_store_reasoning",
            json!({ "content": "claim", "agent": "claude" }),
        )
        .unwrap()["node_cid"]
            .as_str()
            .unwrap()
            .to_string();

        assert!(call(
            &cas,
            "ket_eval_record",
            json!({
                "target": a,
                "verifier_class": "oracle_magic",
                "verifier": "v",
                "verdict": "pass",
            }),
        )
        .is_err());
        assert!(call(
            &cas,
            "ket_eval_record",
            json!({
                "target": a,
                "verifier_class": "mechanical",
                "verifier": "v",
                "verdict": "pass",
                "bogus": true,
            }),
        )
        .is_err());
        assert!(call(&cas, "ket_dag_audit", json!({})).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
