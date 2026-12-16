//! Integration tests for the ket CLI.
//!
//! These test the real binary end-to-end: init, CAS, DAG, MCP JSON-RPC,
//! repair, drift detection, CDOM scanning.

use std::path::{Path, PathBuf};
use std::process::Command;

fn ket_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_ket"))
}

fn fresh_ket(name: &str) -> (PathBuf, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let ket_dir = dir.path().join(".ket");
    let output = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "init"])
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "init failed for {name}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    (ket_dir, dir)
}

fn ket(ket_dir: &Path, args: &[&str]) -> (bool, String, String) {
    let mut full_args = vec!["--home", ket_dir.to_str().unwrap()];
    full_args.extend_from_slice(args);
    let output = Command::new(ket_bin()).args(&full_args).output().unwrap();
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn ket_json(ket_dir: &Path, args: &[&str]) -> serde_json::Value {
    let mut full_args = vec!["--home", ket_dir.to_str().unwrap(), "--json"];
    full_args.extend_from_slice(args);
    let output = Command::new(ket_bin()).args(&full_args).output().unwrap();
    assert!(
        output.status.success(),
        "ket {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_str(&String::from_utf8_lossy(&output.stdout)).unwrap_or_else(|e| {
        panic!(
            "JSON parse failed for {:?}: {e}\nstdout: {}",
            args,
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

// --- CAS tests ---

#[test]
fn cas_put_get_roundtrip() {
    let (ket_dir, dir) = fresh_ket("cas-roundtrip");
    let test_file = dir.path().join("test.txt");
    std::fs::write(&test_file, b"hello world").unwrap();

    let result = ket_json(&ket_dir, &["put", test_file.to_str().unwrap()]);
    let cid = result["cid"].as_str().unwrap();
    assert_eq!(cid.len(), 64);

    let get_result = ket_json(&ket_dir, &["get", cid]);
    assert_eq!(get_result["content"].as_str().unwrap(), "hello world");
}

#[test]
fn cas_verify() {
    let (ket_dir, dir) = fresh_ket("cas-verify");
    let test_file = dir.path().join("test.txt");
    std::fs::write(&test_file, b"verify me").unwrap();

    let result = ket_json(&ket_dir, &["put", test_file.to_str().unwrap()]);
    let cid = result["cid"].as_str().unwrap();

    let verify = ket_json(&ket_dir, &["verify", cid]);
    assert!(verify["valid"].as_bool().unwrap());
}

#[test]
fn cas_dedup() {
    let (ket_dir, dir) = fresh_ket("cas-dedup");
    let f1 = dir.path().join("a.txt");
    let f2 = dir.path().join("b.txt");
    std::fs::write(&f1, b"same content").unwrap();
    std::fs::write(&f2, b"same content").unwrap();

    let r1 = ket_json(&ket_dir, &["put", f1.to_str().unwrap()]);
    let r2 = ket_json(&ket_dir, &["put", f2.to_str().unwrap()]);
    assert_eq!(r1["cid"], r2["cid"]);
}

// --- DAG tests ---

#[test]
fn dag_create_and_lineage() {
    let (ket_dir, _dir) = fresh_ket("dag-lineage");

    let root = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "root content",
            "--kind",
            "memory",
            "--agent",
            "human",
        ],
    );
    let root_cid = root["node_cid"].as_str().unwrap().to_string();

    let child = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "child content",
            "--kind",
            "memory",
            "--agent",
            "claude",
            "--parent",
            &root_cid,
        ],
    );
    let child_cid = child["node_cid"].as_str().unwrap().to_string();

    // Lineage should have 2 nodes
    let lineage = ket_json(&ket_dir, &["dag", "lineage", &child_cid]);
    let lineage_arr = lineage.as_array().unwrap();
    assert_eq!(lineage_arr.len(), 2);
}

/// `dag lineage --json` returns what the node records (edge kinds, depth)
/// and names an ancestor that is absent instead of returning a shorter chain.
#[test]
fn dag_lineage_reports_edge_kinds_and_missing_ancestors() {
    let (ket_dir, _dir) = fresh_ket("dag-lineage-missing");
    let mk = |content: &str, extra: &[&str]| {
        let mut args = vec![
            "dag",
            "create",
            content,
            "--kind",
            "reasoning",
            "--agent",
            "a",
        ];
        args.extend_from_slice(extra);
        ket_json(&ket_dir, &args)["node_cid"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let root = mk("root", &[]);
    let left = mk("left", &["--parent", &root, "--edge-kind", "proposes"]);
    let right = mk("right", &["--parent", &root]);
    let merge = mk("merged", &["--parent", &left, "--parent", &right]);

    let lineage = ket_json(&ket_dir, &["dag", "lineage", &merge]);
    let arr = lineage.as_array().unwrap();
    assert_eq!(arr.len(), 4);
    let by_cid = |c: &str| arr.iter().find(|n| n["cid"] == c).unwrap().clone();
    assert_eq!(
        by_cid(&left)["parent_kinds"],
        serde_json::json!(["proposes"])
    );
    assert_eq!(
        by_cid(&right)["parent_kinds"],
        serde_json::json!(["derives"])
    );
    // Siblings share a depth; the text view indents by it.
    assert_eq!(by_cid(&left)["depth"], 1);
    assert_eq!(by_cid(&right)["depth"], 1);
    assert_eq!(by_cid(&root)["depth"], 2);
    let (_, text, _) = ket(&ket_dir, &["dag", "lineage", &merge]);
    let indents: Vec<usize> = text
        .lines()
        .map(|l| l.len() - l.trim_start().len())
        .collect();
    assert_eq!(indents, vec![0, 2, 2, 4], "{text}");

    // Lose an ancestor: the chain says so.
    std::fs::remove_file(ket_dir.join("cas").join(&left)).unwrap();
    let lineage = ket_json(&ket_dir, &["dag", "lineage", &merge]);
    let arr = lineage.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr[0]["missing_parents"], serde_json::json!([left]));
    let (ok, text, _) = ket(&ket_dir, &["dag", "lineage", &merge]);
    assert!(ok);
    assert!(
        text.contains("MISSING") && text.contains("INCOMPLETE"),
        "{text}"
    );

    // A start CID that is not in the store is an error, not "none found".
    let (ok, _, err) = ket(&ket_dir, &["dag", "lineage", &left]);
    assert!(!ok);
    assert!(err.contains("not in the store"), "{err}");
}

#[test]
fn dag_drift_detection() {
    let (ket_dir, dir) = fresh_ket("dag-drift");
    let test_file = dir.path().join("tracked.txt");
    std::fs::write(&test_file, b"original").unwrap();

    let result = ket_json(&ket_dir, &["put", test_file.to_str().unwrap()]);
    let cid = result["cid"].as_str().unwrap();

    // No drift
    let drift = ket_json(
        &ket_dir,
        &["dag", "drift", test_file.to_str().unwrap(), cid],
    );
    assert!(!drift["drifted"].as_bool().unwrap());

    // Modify file
    std::fs::write(&test_file, b"modified").unwrap();
    let drift = ket_json(
        &ket_dir,
        &["dag", "drift", test_file.to_str().unwrap(), cid],
    );
    assert!(drift["drifted"].as_bool().unwrap());
}

#[test]
fn drift_exit_code_follows_drift_check_contract() {
    // `ket drift` is the shell gate agents run before reasoning on tracked
    // context (`ket drift && agent ...`), so its exit status must carry the
    // verdict: 0 clean, 1 drifted or missing. Tracking needs Dolt.
    if !has_dolt() {
        return;
    }
    let (ket_dir, dir) = fresh_ket("drift-exit-code");
    let test_file = dir.path().join("tracked.txt");
    std::fs::write(&test_file, b"original").unwrap();
    let path = test_file.to_str().unwrap();

    let (ok, _, err) = ket(&ket_dir, &["track", "add", path, "--agent", "test"]);
    assert!(ok, "track add failed: {err}");

    let (ok, out, _) = ket(&ket_dir, &["drift"]);
    assert!(ok, "clean tracked file must exit 0: {out}");

    std::fs::write(&test_file, b"modified").unwrap();
    let (ok, out, _) = ket(&ket_dir, &["drift"]);
    assert!(!ok, "drifted tracked file must exit non-zero: {out}");
    assert!(out.contains("DRIFTED"), "report names the drift: {out}");

    std::fs::remove_file(&test_file).unwrap();
    let (ok, out, _) = ket(&ket_dir, &["drift"]);
    assert!(!ok, "missing tracked file must exit non-zero: {out}");
    assert!(
        out.contains("MISSING"),
        "report names the missing file: {out}"
    );
}

/// A typed edge created from the CLI must be sealed in the node, not just
/// written to the projection. Before this test, `--edge-kind grounds` went
/// to `dag_edges` only, so verify-projection diverged on the very next call
/// — the bottom-left cell of DESIGN.md's partition.
#[test]
fn typed_edge_is_sealed_in_node_and_projection_agrees() {
    let (ket_dir, _dir) = fresh_ket("typed-edge-sealed");
    let a = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "measurement",
            "--kind",
            "memory",
            "--agent",
            "human",
        ],
    );
    let a = a["node_cid"].as_str().unwrap();
    let b = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "hypothesis",
            "--kind",
            "reasoning",
            "--agent",
            "claude",
            "--parent",
            a,
            "--edge-kind",
            "proposes",
        ],
    );
    let b = b["node_cid"].as_str().unwrap();

    // Sealed in CAS: the node itself carries the kind.
    let node = ket_json(&ket_dir, &["dag", "show", b]);
    assert_eq!(
        node["parent_kinds"][0], "proposes",
        "node bytes carry the edge kind"
    );

    // Rendered from the node: every format names the kind.
    let (ok, mermaid, _) = ket(&ket_dir, &["graph", "--format", "mermaid"]);
    assert!(ok);
    assert!(
        mermaid.contains("-.->|proposes|"),
        "mermaid styles proposes: {mermaid}"
    );
    assert!(
        mermaid.contains("<br/>reasoning · claude<br/>hypothesis"),
        "label has kind, agent, preview: {mermaid}"
    );
    let (ok, dot, _) = ket(&ket_dir, &["dot"]);
    assert!(ok, "'ket dot' alias still works");
    assert!(
        dot.contains("[label=\"proposes\", style=dashed]"),
        "dot styles proposes: {dot}"
    );
    // Look nodes up by content, not position: the graph orders by timestamp
    // and a clock step between two process launches must not fail this.
    let graph = ket_json(&ket_dir, &["graph", "--format", "json"]);
    assert_eq!(graph["edges"].as_array().unwrap().len(), 1);
    assert_eq!(graph["edges"][0]["kind"], "proposes");
    assert_eq!(graph["edges"][0]["child"], b);
    assert_eq!(graph["edges"][0]["parent"], a);
    let labels: Vec<&str> = graph["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["label"].as_str().unwrap())
        .collect();
    assert!(labels.contains(&"measurement"), "{labels:?}");
    assert!(labels.contains(&"hypothesis"), "{labels:?}");

    if !has_dolt() {
        return;
    }
    // Projected from the node: the SQL row agrees, so verify is clean —
    // and stays clean after a rebuild (idempotent replay).
    let (ok, out, _) = ket(&ket_dir, &["verify-projection"]);
    assert!(
        ok,
        "verify-projection must be clean right after a typed create: {out}"
    );
    ket_json(&ket_dir, &["rebuild-projection"]);
    let (ok, out, _) = ket(&ket_dir, &["verify-projection"]);
    assert!(ok, "still clean after rebuild: {out}");
}

/// A verdict node confirms a claim and is grounded by evidence in one write:
/// `--parent <cid>:<kind>` gives each parent its own kind, and the projection
/// agrees. Resolution edges are ordinary typed parents (DESIGN.md, L2 decided).
#[test]
fn per_parent_edge_kinds_seal_and_project() {
    let (ket_dir, _dir) = fresh_ket("per-parent-kinds");
    let mk = |content: &str, kind: &str| -> String {
        ket_json(&ket_dir, &["dag", "create", content, "--kind", kind])["node_cid"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let claim = mk("claim: no path traversal", "reasoning");
    let evidence = mk("$ grep -rn '\\.\\.' src/ -> 0 hits", "memory");
    let verdict = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "CONFIRMED",
            "--kind",
            "reasoning",
            "--agent",
            "verify",
            "--parent",
            &format!("{claim}:confirms"),
            "--parent",
            &format!("{evidence}:grounds"),
        ],
    );
    let verdict = verdict["node_cid"].as_str().unwrap();
    let node = ket_json(&ket_dir, &["dag", "show", verdict]);
    assert_eq!(
        node["parent_kinds"],
        serde_json::json!(["confirms", "grounds"])
    );

    let corrected = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "claim: no path traversal in put(); get() unchecked",
            "--parent",
            &format!("{claim}:supersedes"),
        ],
    );
    let corrected = corrected["node_cid"].as_str().unwrap();

    let (ok, mermaid, _) = ket(&ket_dir, &["graph", "--format", "mermaid"]);
    assert!(ok);
    assert!(mermaid.contains("-->|confirms|"), "{mermaid}");
    assert!(mermaid.contains("==>|grounds|"), "{mermaid}");
    assert!(mermaid.contains("--o|supersedes|"), "{mermaid}");

    let (ok, _, err) = ket(
        &ket_dir,
        &["dag", "create", "x", "--parent", &format!("{claim}:bogus")],
    );
    assert!(!ok, "unknown kind is rejected, not defaulted");
    assert!(err.contains("Unknown edge kind"), "{err}");

    if !has_dolt() {
        return;
    }
    let (ok, out, _) = ket(&ket_dir, &["verify-projection"]);
    assert!(ok, "mixed-kind parents must project cleanly: {out}");
    let rows = ket(&ket_dir, &["sql", &format!(
        "select edge_kind from dag_edges where child_cid in ('{verdict}','{corrected}') order by edge_kind"
    )]).1;
    assert!(
        rows.contains("confirms") && rows.contains("grounds") && rows.contains("supersedes"),
        "{rows}"
    );
}

/// Merge nodes go through the same sealed path, with the same flag.
#[test]
fn merge_typed_edges_projection_agrees() {
    let (ket_dir, _dir) = fresh_ket("merge-typed");
    let mk = |content: &str| -> String {
        ket_json(&ket_dir, &["dag", "create", content, "--kind", "memory"])["node_cid"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let (a, b) = (mk("A"), mk("B"));
    let m = ket_json(
        &ket_dir,
        &[
            "merge",
            "synthesis",
            "--parents",
            &a,
            &b,
            "--edge-kind",
            "grounds",
        ],
    );
    let m = m["node_cid"].as_str().unwrap();
    let node = ket_json(&ket_dir, &["dag", "show", m]);
    assert_eq!(
        node["parent_kinds"],
        serde_json::json!(["grounds", "grounds"])
    );

    if !has_dolt() {
        return;
    }
    let (ok, out, _) = ket(&ket_dir, &["verify-projection"]);
    assert!(ok, "merge with typed edges must project cleanly: {out}");
}

// --- MCP JSON-RPC tests ---

#[test]
fn mcp_initialize() {
    let (ket_dir, _dir) = fresh_ket("mcp-init");

    let request = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#;
    let output = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "mcp"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            if let Some(ref mut stdin) = child.stdin {
                writeln!(stdin, "{request}").ok();
            }
            drop(child.stdin.take());
            child.wait_with_output()
        });

    if let Ok(output) = output {
        let stdout = String::from_utf8_lossy(&output.stdout);
        if let Some(line) = stdout.lines().next() {
            let response: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(response["result"]["serverInfo"]["name"], "ket");
            assert_eq!(response["result"]["protocolVersion"], "2024-11-05");
        }
    }
}

#[test]
fn mcp_tools_list() {
    let (ket_dir, _dir) = fresh_ket("mcp-tools");

    let request = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#;
    let output = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "mcp"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            if let Some(ref mut stdin) = child.stdin {
                writeln!(stdin, "{request}").ok();
            }
            drop(child.stdin.take());
            child.wait_with_output()
        });

    if let Ok(output) = output {
        let stdout = String::from_utf8_lossy(&output.stdout);
        if let Some(line) = stdout.lines().next() {
            let response: serde_json::Value = serde_json::from_str(line).unwrap();
            let tools = response["result"]["tools"].as_array().unwrap();
            assert_eq!(tools.len(), 24);

            let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
            assert!(names.contains(&"ket_put"));
            assert!(names.contains(&"ket_get"));
            assert!(names.contains(&"ket_dag_link"));
            assert!(names.contains(&"ket_label"));
            assert!(names.contains(&"ket_consistent"));
            assert!(names.contains(&"ket_check_drift"));
            assert!(names.contains(&"ket_score"));
            assert!(names.contains(&"ket_eval_record"));
            assert!(names.contains(&"ket_dag_audit"));
        }
    }
}

#[test]
fn mcp_put_get_roundtrip() {
    let (ket_dir, _dir) = fresh_ket("mcp-put-get");

    // Put
    let put_req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ket_put","arguments":{"content":"mcp test content"}}}"#;
    // Get will use the CID from put response

    let output = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "mcp"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            if let Some(ref mut stdin) = child.stdin {
                writeln!(stdin, "{put_req}").ok();
            }
            drop(child.stdin.take());
            child.wait_with_output()
        });

    if let Ok(output) = output {
        let stdout = String::from_utf8_lossy(&output.stdout);
        if let Some(line) = stdout.lines().next() {
            let response: serde_json::Value = serde_json::from_str(line).unwrap();
            // MCP returns content as text
            let content_text = response["result"]["content"][0]["text"].as_str().unwrap();
            let inner: serde_json::Value = serde_json::from_str(content_text).unwrap();
            assert!(inner["cid"].as_str().unwrap().len() == 64);
        }
    }
}

// --- Repair test ---

#[test]
fn repair_idempotent() {
    let (ket_dir, _dir) = fresh_ket("repair-idempotent");

    // Create some nodes
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "node 1", "--kind", "memory", "--agent", "human",
        ],
    );
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "node 2", "--kind", "code", "--agent", "claude",
        ],
    );

    if !has_dolt() {
        return;
    }

    // The dual-write already synced both nodes, so the projection is clean and
    // repair reconciles nothing — twice. (repair now reconciles the whole DAG
    // projection against CAS, so its report is a divergence count, not a
    // per-node synced/skipped tally.)
    let r1 = ket_json(&ket_dir, &["repair"]);
    assert_eq!(
        r1["reconciled"].as_u64().unwrap(),
        0,
        "clean store needs no repair"
    );
    assert!(r1["nodes_written"].as_u64().unwrap() >= 2);

    let r2 = ket_json(&ket_dir, &["repair"]);
    assert_eq!(
        r2["reconciled"].as_u64().unwrap(),
        0,
        "repair is idempotent"
    );
}

// --- Migrate test ---

#[test]
fn migrate_restores_dropped_schema() {
    let (ket_dir, _dir) = fresh_ket("migrate");
    if !has_dolt() {
        return;
    }

    // Simulate a pre-schema-drift database: drop the calibrations table and
    // the dag_nodes.schema_cid column. Matches the real-world failure mode
    // from old .ket stores created before these were added.
    ket(&ket_dir, &["sql", "DROP TABLE calibrations"]);
    ket(
        &ket_dir,
        &["sql", "ALTER TABLE dag_nodes DROP COLUMN schema_cid"],
    );

    // Status should now fail (reproduces the sandbox/.ket symptom).
    let (ok, _, _) = ket(&ket_dir, &["status"]);
    assert!(!ok, "status should fail on a drifted schema");

    // Dry-run should report both drift cases without touching the DB.
    let plan = ket_json(&ket_dir, &["migrate", "--dry-run"]);
    assert_eq!(plan["dry_run"], true);
    assert_eq!(plan["applied"], false);
    let steps = plan["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 2, "expected 2 drift steps, got: {steps:?}");
    let kinds: Vec<&str> = steps.iter().map(|s| s["kind"].as_str().unwrap()).collect();
    assert!(kinds.contains(&"create_table"));
    assert!(kinds.contains(&"add_column"));

    // Status should still fail (dry-run must not mutate).
    let (still_broken, _, _) = ket(&ket_dir, &["status"]);
    assert!(!still_broken);

    // Apply.
    let applied = ket_json(&ket_dir, &["migrate"]);
    assert_eq!(applied["applied"], true);
    assert_eq!(applied["steps"].as_array().unwrap().len(), 2);

    // Status should now succeed.
    let (ok2, _, _) = ket(&ket_dir, &["status"]);
    assert!(ok2, "status should succeed after migrate");

    // Re-running migrate is a no-op.
    let noop = ket_json(&ket_dir, &["migrate"]);
    assert_eq!(noop["applied"], false);
    assert_eq!(noop["steps"].as_array().unwrap().len(), 0);
}

// --- CDOM test ---

#[test]
fn cdom_parse_and_query() {
    let (ket_dir, dir) = fresh_ket("cdom");
    let py_file = dir.path().join("example.py");
    std::fs::write(
        &py_file,
        r#"
class UserProfile:
    def __init__(self, name):
        self.name = name

    def greet(self):
        return f"Hello, {self.name}"

def process_data(items):
    return [x * 2 for x in items]
"#,
    )
    .unwrap();

    let result = ket_json(&ket_dir, &["scan", py_file.to_str().unwrap()]);
    assert!(result["symbols"].as_u64().unwrap() >= 3);

    // Query specific symbol
    let (ok, stdout, _) = ket(
        &ket_dir,
        &["cdom", "UserProfile", py_file.to_str().unwrap()],
    );
    assert!(ok);
    assert!(stdout.contains("UserProfile"));
    assert!(stdout.contains("class"));
}

// --- Log test ---

#[test]
fn log_records_operations() {
    let (ket_dir, dir) = fresh_ket("log");
    let f = dir.path().join("f.txt");
    std::fs::write(&f, b"data").unwrap();

    ket(&ket_dir, &["put", f.to_str().unwrap()]);
    ket(
        &ket_dir,
        &[
            "dag", "create", "test", "--kind", "code", "--agent", "human",
        ],
    );

    let result = ket_json(&ket_dir, &["log", "-n", "10"]);
    let entries = result.as_array().unwrap();
    assert!(entries.len() >= 3); // init + put + dag:create
}

// --- GC tests ---

#[test]
fn gc_identifies_orphans() {
    let (ket_dir, dir) = fresh_ket("gc");

    // Put raw content (not a DAG node) — this becomes an orphan
    let f = dir.path().join("orphan.txt");
    std::fs::write(&f, b"orphan content").unwrap();
    ket(&ket_dir, &["put", f.to_str().unwrap()]);

    // Create a DAG node (references a content blob)
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "kept", "--kind", "code", "--agent", "human",
        ],
    );

    // GC dry run should find the orphan
    let result = ket_json(&ket_dir, &["gc"]);
    assert!(result["unreferenced"].as_u64().unwrap() >= 1);
    assert!(!result["deleted"].as_bool().unwrap());

    // GC with --delete
    let result = ket_json(&ket_dir, &["gc", "--delete"]);
    assert!(result["deleted"].as_bool().unwrap());

    // Second GC should find nothing
    let result = ket_json(&ket_dir, &["gc"]);
    assert_eq!(result["unreferenced"].as_u64().unwrap(), 0);
}

// --- Export/Import tests ---

#[test]
fn export_import_roundtrip() {
    let (ket_dir_a, dir_a) = fresh_ket("export-a");
    let (ket_dir_b, _dir_b) = fresh_ket("export-b");

    // Create a chain in store A
    let root = ket_json(
        &ket_dir_a,
        &[
            "dag", "create", "root", "--kind", "memory", "--agent", "human",
        ],
    );
    let root_cid = root["node_cid"].as_str().unwrap().to_string();

    let child = ket_json(
        &ket_dir_a,
        &[
            "dag",
            "create",
            "child",
            "--kind",
            "reasoning",
            "--agent",
            "claude",
            "--parent",
            &root_cid,
        ],
    );
    let child_cid = child["node_cid"].as_str().unwrap().to_string();

    // Export from A
    let bundle_path = dir_a.path().join("bundle.json");
    let (ok, _, _) = ket(
        &ket_dir_a,
        &["export", &child_cid, "-o", bundle_path.to_str().unwrap()],
    );
    assert!(ok);

    // Import into B
    let result = ket_json(&ket_dir_b, &["import", bundle_path.to_str().unwrap()]);
    assert!(result["imported_blobs"].as_u64().unwrap() >= 2); // at least node + content

    // Verify the node exists in B
    let lineage = ket_json(&ket_dir_b, &["dag", "lineage", &child_cid]);
    assert_eq!(lineage.as_array().unwrap().len(), 2);
}

// --- Merge tests ---

#[test]
fn merge_creates_multi_parent_node() {
    let (ket_dir, _dir) = fresh_ket("merge");

    // Create two independent branches
    let a = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "branch A",
            "--kind",
            "reasoning",
            "--agent",
            "claude",
        ],
    );
    let a_cid = a["node_cid"].as_str().unwrap().to_string();

    let b = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "branch B",
            "--kind",
            "reasoning",
            "--agent",
            "codex",
        ],
    );
    let b_cid = b["node_cid"].as_str().unwrap().to_string();

    // Merge them
    let merged = ket_json(
        &ket_dir,
        &[
            "merge",
            "synthesis of A and B",
            "--parents",
            &a_cid,
            &b_cid,
            "--agent",
            "human",
        ],
    );
    let merge_cid = merged["node_cid"].as_str().unwrap().to_string();
    assert_eq!(merged["parents"].as_array().unwrap().len(), 2);

    // Lineage should include all 3 nodes
    let lineage = ket_json(&ket_dir, &["dag", "lineage", &merge_cid]);
    assert_eq!(lineage.as_array().unwrap().len(), 3);
}

// --- CAS stats tests ---

#[test]
fn cas_stats_shows_breakdown() {
    let (ket_dir, dir) = fresh_ket("cas-stats");

    // Put some content
    let f = dir.path().join("f.txt");
    std::fs::write(&f, b"stats test").unwrap();
    ket(&ket_dir, &["put", f.to_str().unwrap()]);
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "node", "--kind", "code", "--agent", "human",
        ],
    );

    let result = ket_json(&ket_dir, &["cas-stats"]);
    assert!(result["total_blobs"].as_u64().unwrap() >= 3); // orphan + dag node + content
    assert!(result["dag_nodes"].as_u64().unwrap() >= 1);
    assert!(result["content_blobs"].as_u64().unwrap() >= 1);
}

// --- DOT output test ---

#[test]
fn dot_outputs_graphviz() {
    let (ket_dir, _dir) = fresh_ket("dot");

    let root = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "root node",
            "--kind",
            "memory",
            "--agent",
            "human",
        ],
    );
    let root_cid = root["node_cid"].as_str().unwrap().to_string();
    ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "child node",
            "--kind",
            "code",
            "--agent",
            "claude",
            "--parent",
            &root_cid,
        ],
    );

    let (ok, stdout, _) = ket(&ket_dir, &["dot"]);
    assert!(ok);
    assert!(stdout.contains("digraph ket"));
    assert!(stdout.contains("rankdir=BT"));
    assert!(stdout.contains("->"));
}

// --- Search test ---

#[test]
fn search_finds_content() {
    let (ket_dir, dir) = fresh_ket("search");

    let f = dir.path().join("searchable.txt");
    std::fs::write(&f, b"the quick brown fox jumps over the lazy dog").unwrap();
    ket(&ket_dir, &["put", f.to_str().unwrap()]);

    let result = ket_json(&ket_dir, &["search", "quick brown"]);
    let results = result.as_array().unwrap();
    assert!(!results.is_empty());
    assert!(results[0]["matches"][0]["text"]
        .as_str()
        .unwrap()
        .contains("quick brown"));
}

// --- Snapshot test ---

#[test]
fn snapshot_create_and_verify() {
    let (ket_dir, _dir) = fresh_ket("snapshot");

    ket_json(
        &ket_dir,
        &[
            "dag", "create", "node A", "--kind", "memory", "--agent", "human",
        ],
    );
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "node B", "--kind", "code", "--agent", "claude",
        ],
    );

    // Create snapshot
    let result = ket_json(&ket_dir, &["snapshot", "create", "v1"]);
    assert!(result["dag_nodes"].as_u64().unwrap() >= 2);

    // List snapshots
    let result = ket_json(&ket_dir, &["snapshot", "ls"]);
    let snaps = result.as_array().unwrap();
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0]["name"], "v1");

    // Verify snapshot
    let result = ket_json(&ket_dir, &["snapshot", "verify", "v1"]);
    assert!(result["ok"].as_bool().unwrap());
}

// --- Verify + rebuild projection (L3 audit contract) ---

/// The projection self-audit gate: after `repair`, the substrate and the
/// projection must agree. Fails loudly on non-clean exit codes so a regression
/// in the L3 mirror (verify_projection) or in node-sourced edges surfaces in CI
/// rather than at runtime.
#[test]
fn verify_projection_after_repair_is_clean() {
    let (ket_dir, _dir) = fresh_ket("verify-projection-clean");

    // Seed the substrate with a small mixed-kind DAG. `repair` gives us a
    // populated projection to audit against; without it, verify would be a
    // trivial "empty vs empty" tautology.
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "root A", "--kind", "memory", "--agent", "human",
        ],
    );
    ket_json(
        &ket_dir,
        &[
            "dag", "create", "root B", "--kind", "memory", "--agent", "human",
        ],
    );

    if !has_dolt() {
        return;
    }

    ket_json(&ket_dir, &["repair"]);

    let (ok, stdout, stderr) = ket(&ket_dir, &["--json", "verify-projection"]);
    assert!(
        ok,
        "verify-projection exit code must be 0 after repair; stdout={stdout} stderr={stderr}"
    );

    let json: serde_json::Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("verify-projection JSON parse: {e}; stdout={stdout}"));
    assert_eq!(json["clean"], serde_json::Value::Bool(true));
    assert_eq!(json["missing"], serde_json::json!(0));
    assert_eq!(json["extra"], serde_json::json!(0));
    assert_eq!(json["mismatched"], serde_json::json!(0));
}

/// The heal contract: after `rebuild-projection`, verify must clear.
/// Also asserts idempotence — a second rebuild wipes and rewrites the same
/// edges, so the projection is bit-identical.
#[test]
fn rebuild_projection_heals_and_is_idempotent() {
    let (ket_dir, _dir) = fresh_ket("rebuild-projection-heals");

    ket_json(
        &ket_dir,
        &[
            "dag", "create", "root", "--kind", "memory", "--agent", "human",
        ],
    );

    if !has_dolt() {
        return;
    }

    ket_json(&ket_dir, &["repair"]);

    let r1 = ket_json(&ket_dir, &["rebuild-projection"]);
    let written1 = r1["edges_written"].as_u64().unwrap();

    // Verify must clear.
    let (ok, _, _) = ket(&ket_dir, &["verify-projection"]);
    assert!(ok, "verify-projection non-clean after rebuild");

    // Idempotent — the second rebuild purges what the first wrote and re-writes
    // the same set. purged and written both equal the same count.
    let r2 = ket_json(&ket_dir, &["rebuild-projection"]);
    assert_eq!(r2["edges_written"].as_u64().unwrap(), written1);
    assert_eq!(r2["edges_purged"].as_u64().unwrap(), written1);
}

/// Assert the projection agrees with the substrate, with no `repair` first:
/// the writers under test must have kept it in step themselves.
fn assert_projection_clean(ket_dir: &Path, after: &str) {
    let (ok, stdout, stderr) = ket(ket_dir, &["--json", "verify-projection"]);
    assert!(
        ok,
        "verify-projection must exit 0 after {after}; stdout={stdout} stderr={stderr}"
    );
    let report: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(report["clean"], serde_json::json!(true), "after {after}");
    for key in [
        "missing",
        "extra",
        "mismatched",
        "missing_nodes",
        "extra_nodes",
        "mismatched_nodes",
    ] {
        assert_eq!(report[key], serde_json::json!(0), "{key} after {after}");
    }
}

/// `ket eval record` writes a DAG node (the evaluation wrapper), so it must
/// project it like every other DAG writer. Without that, one recorded
/// evaluation turns a clean projection divergent (`missing node ... score`).
#[test]
fn eval_record_keeps_projection_clean() {
    let (ket_dir, _dir) = fresh_ket("eval-record-projection");
    let target = create_node(
        &ket_dir,
        "claim under evaluation",
        &["--kind", "reasoning", "--agent", "claude"],
    );
    // Evidence that is itself a DAG node becomes a `grounds` parent of the
    // wrapper, so the edge projection is exercised as well as the node row.
    let evidence = create_node(
        &ket_dir,
        "test run log",
        &["--kind", "memory", "--agent", "ci"],
    );

    if !has_dolt() {
        return;
    }
    assert_projection_clean(&ket_dir, "dag create");

    let recorded = ket_json(
        &ket_dir,
        &[
            "eval",
            "record",
            "--target",
            &target,
            "--class",
            "mechanical",
            "--verifier",
            "cargo-test",
            "--verdict",
            "pass",
            "--evidence",
            &evidence,
            "--agent",
            "ci",
        ],
    );
    let wrapper = recorded["node_cid"].as_str().unwrap();
    assert_projection_clean(&ket_dir, "eval record");

    // The wrapper's row and its evidence edge are really there.
    let rows = ket_json(
        &ket_dir,
        &[
            "sql",
            &format!("SELECT kind, agent FROM dag_nodes WHERE cid = '{wrapper}'"),
        ],
    );
    let rows = rows.to_string();
    assert!(rows.contains("score") && rows.contains("ci"), "{rows}");
    let edges = ket_json(
        &ket_dir,
        &[
            "sql",
            &format!("SELECT parent_cid, edge_kind FROM dag_edges WHERE child_cid = '{wrapper}'"),
        ],
    )
    .to_string();
    assert!(
        edges.contains(&evidence) && edges.contains("grounds"),
        "{edges}"
    );

    // A second receipt for the same target, without evidence.
    ket_json(
        &ket_dir,
        &[
            "eval",
            "record",
            "--target",
            &target,
            "--class",
            "model",
            "--verifier",
            "judge",
            "--verdict",
            "fail",
        ],
    );
    assert_projection_clean(&ket_dir, "a second eval record");
}

/// The same contract through the MCP tool `ket_eval_record`.
#[test]
fn mcp_eval_record_keeps_projection_clean() {
    let (ket_dir, _dir) = fresh_ket("mcp-eval-record-projection");
    let target = create_node(
        &ket_dir,
        "claim under evaluation",
        &["--kind", "reasoning", "--agent", "claude"],
    );
    let evidence = create_node(
        &ket_dir,
        "test run log",
        &["--kind", "memory", "--agent", "ci"],
    );

    if !has_dolt() {
        return;
    }
    assert_projection_clean(&ket_dir, "dag create");

    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "ket_eval_record",
            "arguments": {
                "target": target,
                "verifier_class": "mechanical",
                "verifier": "cargo-test",
                "verdict": "fail",
                "evidence": [evidence],
            },
        },
    });
    let mut child = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "mcp"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        writeln!(child.stdin.take().unwrap(), "{request}").unwrap();
    }
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let response: serde_json::Value =
        serde_json::from_str(stdout.lines().next().expect("an MCP response line")).unwrap();
    assert!(response["error"].is_null(), "{response}");
    let text = response["result"]["content"][0]["text"].as_str().unwrap();
    let recorded: serde_json::Value = serde_json::from_str(text)
        .unwrap_or_else(|e| panic!("ket_eval_record did not return a receipt: {e}; {text}"));
    assert_eq!(recorded["node_cid"].as_str().unwrap().len(), 64);

    assert_projection_clean(&ket_dir, "ket_eval_record");

    // The write is in the append-only log, like the CLI's.
    let (_, log, _) = ket(&ket_dir, &["log"]);
    assert!(log.contains("eval:record"), "{log}");
}

/// One command, one log line: text the user supplies (an agent name, a file
/// name, a snapshot name) cannot start a second line that reads as a
/// separate entry. Needs no Dolt.
#[test]
fn user_text_cannot_forge_a_log_entry() {
    let (ket_dir, dir) = fresh_ket("log-forgery");
    let target = create_node(
        &ket_dir,
        "claim",
        &["--kind", "reasoning", "--agent", "claude"],
    );
    let log_path = ket_dir.join("log");
    let lines = || std::fs::read_to_string(&log_path).unwrap().lines().count();
    let evil = "x\n1999-01-01T00:00:00Z | dag:create | forged-entry";

    let before = lines();
    ket_json(
        &ket_dir,
        &[
            "eval",
            "record",
            "--target",
            &target,
            "--class",
            "model",
            "--verifier",
            "judge",
            "--verdict",
            "pass",
            "--agent",
            evil,
        ],
    );
    assert_eq!(lines(), before + 1, "eval record --agent");

    // A file whose name holds a newline: `put` logs the path.
    let odd_file = dir.path().join(evil.replace('/', "_"));
    std::fs::write(&odd_file, "content").unwrap();
    let before = lines();
    ket_json(&ket_dir, &["put", odd_file.to_str().unwrap()]);
    assert_eq!(lines(), before + 1, "put <path>");

    let before = lines();
    let (ok, _, stderr) = ket(&ket_dir, &["snapshot", "create", evil]);
    assert!(ok, "snapshot create: {stderr}");
    assert_eq!(lines(), before + 1, "snapshot create <name>");

    let text = std::fs::read_to_string(&log_path).unwrap();
    assert!(text.lines().all(|l| !l.starts_with("1999-")), "{text}");
    let (_, shown, _) = ket(&ket_dir, &["--json", "log", "-n", "100"]);
    let shown: serde_json::Value = serde_json::from_str(&shown).unwrap();
    for entry in shown.as_array().unwrap() {
        assert_ne!(entry["detail"], "forged-entry", "{entry}");
    }
    assert!(text.contains("agent=x\\n1999-01-01T00:00:00Z | dag:create | forged-entry"));
}

// --- helpers ---

fn has_dolt() -> bool {
    Command::new("dolt").arg("version").output().is_ok()
}

// --- Review fixes: parents are validated before sealing; renderers escape ---

fn create_node(ket_dir: &Path, content: &str, extra: &[&str]) -> String {
    let mut args = vec!["dag", "create", content];
    args.extend_from_slice(extra);
    ket_json(ket_dir, &args)["node_cid"]
        .as_str()
        .unwrap()
        .to_string()
}

/// `verify-projection --json` parsed from stdout regardless of exit code:
/// the command exits 1 on divergence (by contract), so `ket_json` — which
/// asserts success — can't be used when we expect a dirty projection.
fn verify_projection(ket_dir: &Path) -> serde_json::Value {
    let (_ok, out, err) = ket(ket_dir, &["--json", "verify-projection"]);
    serde_json::from_str(&out)
        .unwrap_or_else(|e| panic!("verify-projection json: {e}\nstdout={out}\nstderr={err}"))
}

#[test]
fn malformed_or_dangling_parents_are_rejected_before_sealing() {
    let (ket_dir, _tmp) = fresh_ket("bad-parents");
    let missing = "0".repeat(64);
    for (parent, why) in [
        ("a€€€€", "non-ascii"),
        ("", "empty"),
        (":grounds", "empty with kind"),
        ("deadbeef", "short"),
        (missing.as_str(), "well-formed but absent"),
    ] {
        let (ok, _, err) = ket(&ket_dir, &["dag", "create", "x", "--parent", parent]);
        assert!(!ok, "{why} parent {parent:?} must be rejected");
        assert!(
            err.contains("Malformed parent") || err.contains("Parent not found"),
            "{why}: {err}"
        );
    }
    // Nothing was sealed, so the whole-store graph still renders.
    let (ok, out, _) = ket(&ket_dir, &["graph", "--format", "mermaid"]);
    assert!(ok, "graph renders on a store with only good nodes");
    assert!(out.starts_with("graph BT"));
    // merge gets the same checks.
    let a = create_node(&ket_dir, "a", &[]);
    let (ok, _, err) = ket(&ket_dir, &["merge", "m", "--parents", &a, "deadbeef"]);
    assert!(!ok && err.contains("Malformed parent"), "{err}");
}

#[test]
fn merge_accepts_per_parent_edge_kinds() {
    let (ket_dir, _tmp) = fresh_ket("merge-typed");
    let a = create_node(&ket_dir, "measurement", &[]);
    let b = create_node(&ket_dir, "prior claim", &[]);
    let spec = format!("{a}:grounds");
    let m = ket_json(
        &ket_dir,
        &[
            "merge",
            "synthesis",
            "--parents",
            &spec,
            &b,
            "--edge-kind",
            "supersedes",
        ],
    )["node_cid"]
        .as_str()
        .unwrap()
        .to_string();
    let node = ket_json(&ket_dir, &["dag", "show", &m]);
    let parents: Vec<&str> = node["parents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    assert_eq!(
        parents,
        vec![a.as_str(), b.as_str()],
        "the :kind suffix is not part of the CID"
    );
    assert_eq!(node["parent_kinds"][0], "grounds");
    assert_eq!(node["parent_kinds"][1], "supersedes");
}

#[test]
fn content_can_come_from_a_file_or_stdin_or_start_with_a_dash() {
    let (ket_dir, tmp) = fresh_ket("content-file");
    let big = "x".repeat(300 * 1024); // past argv's single-argument limit
    let path = tmp.path().join("big.txt");
    std::fs::write(&path, &big).unwrap();
    let v = ket_json(
        &ket_dir,
        &["dag", "create", "--content-file", path.to_str().unwrap()],
    );
    let (_, got, _) = ket(&ket_dir, &["get", v["content_cid"].as_str().unwrap()]);
    assert_eq!(got.len(), big.len());

    // `--` lets content that looks like a flag through (a markdown bullet).
    let v = ket_json(&ket_dir, &["dag", "create", "--", "- ran ls .github"]);
    let (_, got, _) = ket(&ket_dir, &["get", v["content_cid"].as_str().unwrap()]);
    assert_eq!(got, "- ran ls .github");

    // stdin
    use std::io::Write;
    let mut child = Command::new(ket_bin())
        .args([
            "--home",
            ket_dir.to_str().unwrap(),
            "--json",
            "dag",
            "create",
            "--content-file",
            "-",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"from stdin")
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let (_, got, _) = ket(&ket_dir, &["get", v["content_cid"].as_str().unwrap()]);
    assert_eq!(got, "from stdin");

    // Both at once is a usage error, neither is too.
    let (ok, _, _) = ket(&ket_dir, &["dag", "create", "a", "--content-file", "-"]);
    assert!(!ok);
    let (ok, _, _) = ket(&ket_dir, &["dag", "create"]);
    assert!(!ok);
}

#[test]
fn graph_renderers_escape_agent_names_and_labels() {
    let (ket_dir, _tmp) = fresh_ket("graph-escape");
    create_node(
        &ket_dir,
        "{\"title\":\"first\\nsecond \\\"quoted\\\" <b>#1</b> | [x]\"}",
        &["--agent", "ag\"ent]|", "--kind", "context"],
    );
    let (ok, dot, _) = ket(&ket_dir, &["graph", "--format", "dot"]);
    assert!(ok);
    let node_line = dot.lines().find(|l| l.contains("[label=")).unwrap();
    assert!(
        node_line.contains("ag\\\"ent]|"),
        "quote in agent is escaped: {node_line}"
    );
    assert!(
        node_line.contains("first second"),
        "newline in a JSON title collapses to one line: {node_line}"
    );
    assert!(node_line.contains("\\\"quoted\\\""), "{node_line}");

    let (ok, mmd, _) = ket(&ket_dir, &["graph", "--format", "mermaid"]);
    assert!(ok);
    let node_line = mmd.lines().find(|l| l.contains("[\"")).unwrap();
    for raw in ["<b>", "</b>", "]|", "ag\"ent"] {
        assert!(
            !node_line.contains(raw),
            "{raw:?} must not appear raw: {node_line}"
        );
    }
    for esc in ["#quot;", "#lt;b#gt;", "#35;1", "#124;", "#91;x#93;"] {
        assert!(node_line.contains(esc), "{esc} expected: {node_line}");
    }
    // The opening quote is the only unescaped one on the line: `id["` ... `"]`.
    assert_eq!(node_line.matches('"').count(), 2, "{node_line}");
}

#[test]
#[cfg(unix)]
fn drift_exit_2_when_a_tracked_file_cannot_be_read() {
    use std::os::unix::fs::PermissionsExt;
    if !has_dolt() {
        return;
    }
    extern "C" {
        fn geteuid() -> u32;
    }
    if unsafe { geteuid() } == 0 {
        return; // root reads anything; the case cannot be produced
    }
    let (ket_dir, tmp) = fresh_ket("drift-unreadable");
    let f = tmp.path().join("secret.rs");
    std::fs::write(&f, "fn main() {}").unwrap();
    let (ok, _, err) = ket(
        &ket_dir,
        &["track", "add", f.to_str().unwrap(), "--agent", "t"],
    );
    assert!(ok, "{err}");
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o000)).unwrap();
    let status = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "drift"])
        .output()
        .unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        status.status.code(),
        Some(2),
        "present-but-unreadable is 'cannot check', not 'missing'"
    );
}

// --- Audit round 2: concurrency, recoverability, gc, import typed edges ---

#[test]
fn concurrent_creates_keep_the_projection_complete() {
    // "No locks, no conflicts": many processes writing one store at once must
    // all land, in CAS and in the Dolt projection, with verify-projection
    // clean and no repair. Before the Dolt lock, 16 writers left 3 of 17 node
    // rows and verify-projection dirty.
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("concurrent-proj");
    let root = create_node(&ket_dir, "root", &["--kind", "context", "--agent", "t"]);

    let n = 16;
    let mut kids = Vec::new();
    for i in 0..n {
        let ket_dir = ket_dir.clone();
        let root = root.clone();
        kids.push(std::thread::spawn(move || {
            Command::new(ket_bin())
                .args([
                    "--home",
                    ket_dir.to_str().unwrap(),
                    "dag",
                    "create",
                    &format!("child-{i}"),
                    "--kind",
                    "memory",
                    "--agent",
                    &format!("w{i}"),
                    "--parent",
                    &root,
                ])
                .output()
                .unwrap()
        }));
    }
    for k in kids {
        assert!(k.join().unwrap().status.success());
    }

    // Every node in CAS is in the projection, and verify is clean with no repair.
    let nodes = ket_json(&ket_dir, &["dag", "ls"]).as_array().unwrap().len();
    assert_eq!(nodes, n + 1, "root + {n} children all present in CAS");
    let v = verify_projection(&ket_dir);
    assert_eq!(v["clean"], true, "projection clean without repair: {v}");
}

#[test]
fn verify_projection_detects_a_lost_node_row() {
    // A parentless node lost from the projection has no edges, so an
    // edge-only audit missed it entirely. The node audit must catch it.
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("lost-node");
    let root = create_node(&ket_dir, "root", &["--kind", "context", "--agent", "t"]);
    let (ok, _, _) = ket(
        &ket_dir,
        &["sql", &format!("DELETE FROM dag_nodes WHERE cid='{root}'")],
    );
    assert!(ok);
    let v = verify_projection(&ket_dir);
    assert_eq!(v["clean"], false, "a lost node row is a divergence");
    assert_eq!(v["missing_nodes"], 1);
}

#[test]
fn rebuild_projection_recreates_a_deleted_db_with_typed_edges() {
    // "Either can reconstruct the other" (CAS -> projection): after the whole
    // Dolt db is deleted, rebuild-projection recreates it from the CAS, with
    // node rows and typed edges intact, and verify is clean.
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("rebuild-deleted");
    let a = create_node(
        &ket_dir,
        "measurement",
        &["--kind", "context", "--agent", "t"],
    );
    let b = create_node(
        &ket_dir,
        "claim",
        &[
            "--kind",
            "reasoning",
            "--agent",
            "c",
            "--parent",
            &format!("{a}:grounds"),
        ],
    );

    std::fs::remove_dir_all(ket_dir.join("ket.db")).unwrap();
    let (ok, out, err) = ket(&ket_dir, &["rebuild-projection"]);
    assert!(ok, "rebuild recreates a missing db: {out}{err}");

    let v = verify_projection(&ket_dir);
    assert_eq!(v["clean"], true, "clean after rebuild from CAS alone: {v}");
    // The grounds edge survived the round-trip (not downgraded to derives).
    let edge_kind = ket_json(&ket_dir, &["dag", "show", &b])["parent_kinds"][0].clone();
    assert_eq!(edge_kind, "grounds");
    let _ = a;
}

#[test]
fn repair_fixes_an_altered_row_not_just_a_missing_one() {
    // repair must reconcile, not only insert: a hand-edited column is fixed.
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("repair-altered");
    let c = create_node(&ket_dir, "x", &["--kind", "memory", "--agent", "honest"]);
    let (ok, _, _) = ket(
        &ket_dir,
        &[
            "sql",
            &format!("UPDATE dag_nodes SET agent='evil' WHERE cid='{c}'"),
        ],
    );
    assert!(ok);
    let (ok, _, err) = ket(&ket_dir, &["repair"]);
    assert!(ok, "{err}");
    let after = ket(
        &ket_dir,
        &[
            "sql",
            &format!("SELECT agent FROM dag_nodes WHERE cid='{c}'"),
        ],
    )
    .1;
    assert!(
        after.contains("honest") && !after.contains("evil"),
        "altered row reconciled: {after}"
    );
    assert_eq!(verify_projection(&ket_dir)["clean"], true);
}

#[test]
fn gc_delete_keeps_a_referenced_schema_blob() {
    let (ket_dir, _tmp) = fresh_ket("gc-schema-cli");
    let schema = {
        // put a schema blob via stdin
        let out = Command::new(ket_bin())
            .args(["--home", ket_dir.to_str().unwrap(), "--json", "put", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut c| {
                use std::io::Write;
                c.stdin
                    .take()
                    .unwrap()
                    .write_all(br#"{"type":"finding"}"#)?;
                c.wait_with_output()
            })
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        v["cid"].as_str().unwrap().to_string()
    };
    create_node(
        &ket_dir,
        "a claim",
        &["--kind", "reasoning", "--agent", "a", "--schema", &schema],
    );
    let (ok, _, _) = ket(&ket_dir, &["gc", "--delete"]);
    assert!(ok);
    let (vok, _, _) = ket(&ket_dir, &["verify", &schema]);
    assert!(vok, "the schema a live node points to must survive gc");
}

#[test]
fn import_preserves_typed_edges() {
    // A bundle round-trips its edge kinds through export/import (stdin form),
    // and the destination projection is clean.
    if !has_dolt() {
        return;
    }
    let (src, _s) = fresh_ket("import-src");
    let a = create_node(&src, "measurement", &["--kind", "context", "--agent", "t"]);
    let b = create_node(
        &src,
        "claim",
        &[
            "--kind",
            "reasoning",
            "--agent",
            "c",
            "--parent",
            &format!("{a}:grounds"),
        ],
    );
    let bundle = ket(&src, &["export", &b]).1;

    let (dst, _d) = fresh_ket("import-dst");
    let bundle_path = _d.path().join("bundle.json");
    std::fs::write(&bundle_path, &bundle).unwrap();
    let (ok, _, err) = ket(&dst, &["import", bundle_path.to_str().unwrap()]);
    assert!(ok, "{err}");
    assert_eq!(
        ket_json(&dst, &["dag", "show", &b])["parent_kinds"][0],
        "grounds"
    );
    assert_eq!(
        verify_projection(&dst)["clean"],
        true,
        "imported projection is clean"
    );
}

// --- Audit round 2: agent orchestration + status hygiene ---

#[test]
fn run_and_assign_refuse_an_unknown_task() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("run-unknown-task");
    // A fake agent on PATH is not needed: the task check happens first.
    let (ok, _out, err) = ket(&ket_dir, &["run", "no-such-task", "--agent", "claude"]);
    assert!(!ok, "run of a nonexistent task must fail, not mint a node");
    assert!(
        err.to_lowercase().contains("task"),
        "error names the task: {err}"
    );
    // And no stray node was created.
    assert_eq!(
        ket_json(&ket_dir, &["dag", "ls"]).as_array().unwrap().len(),
        0
    );

    let (ok, _, err) = ket(&ket_dir, &["agent", "register", "claude"]);
    assert!(ok, "{err}");
    let (ok, _, _) = ket(&ket_dir, &["task", "assign", "no-such-task", "claude"]);
    assert!(!ok, "assigning a nonexistent task must fail");
}

#[test]
fn run_honors_the_registered_agent_command_and_records_the_result() {
    // `ket run` used to hard-code claude/codex and ignore the registered
    // command; and it never set the task's result_cid. Register an agent whose
    // command is a trivial shell that echoes JSON, run a real task, and check
    // the result node exists and is linked from the task row.
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-honors-config");
    // A stand-in agent: prints a fixed line, ignores its args.
    let agent_sh = tmp.path().join("echo-agent.sh");
    std::fs::write(&agent_sh, "#!/usr/bin/env bash\necho '{\"ok\":true}'\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&agent_sh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let cmd = format!("bash {}", agent_sh.to_str().unwrap());
    let (ok, _, err) = ket(
        &ket_dir,
        &["agent", "register", "claude", "--command", &cmd],
    );
    assert!(ok, "register with --command: {err}");

    let tid = ket_json(&ket_dir, &["task", "create", "do a thing", "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "claude"]);
    let (ok, out, err) = ket(&ket_dir, &["--json", "run", &tid, "--agent", "claude"]);
    assert!(ok, "run via the registered command: {out}{err}");
    let result_cid = serde_json::from_str::<serde_json::Value>(&out).unwrap()["result_cid"]
        .as_str()
        .unwrap()
        .to_string();
    // The result content is what our agent printed (resolve the node's output).
    let output_cid = ket_json(&ket_dir, &["dag", "show", &result_cid])["output_cid"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(ket(&ket_dir, &["get", &output_cid])
        .1
        .contains("\"ok\":true"));
    // The task row now links to the result.
    let row = ket(
        &ket_dir,
        &[
            "sql",
            &format!("SELECT result_cid FROM tasks WHERE id='{tid}'"),
        ],
    )
    .1;
    assert!(row.contains(&result_cid), "task.result_cid set: {row}");
}

#[test]
fn status_json_has_no_ansi_escapes() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("status-ansi");
    let (ok, out, _) = ket(&ket_dir, &["--json", "status"]);
    assert!(ok);
    assert!(
        !out.contains('\u{1b}'),
        "no raw ANSI escape in --json status: {out:?}"
    );
    // It must still be valid JSON with a dolt_head field.
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(v.get("dolt_head").is_some());
}

// --- Audit round 3: agent validation, result lineage, Dolt history ---

#[test]
fn assign_and_run_refuse_an_unregistered_agent() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("unknown-agent");
    let tid = ket_json(&ket_dir, &["task", "create", "t", "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    // A misspelled/unregistered agent must be refused, not silently accepted.
    let (ok, _, err) = ket(&ket_dir, &["task", "assign", &tid, "cla;ude-typo"]);
    assert!(!ok, "assign to an unregistered agent must fail: {err}");
    let (ok, _, err) = ket(&ket_dir, &["run", &tid, "--agent", "nope-agent"]);
    assert!(!ok, "run with an unregistered agent must fail: {err}");
    // Presets are always known.
    let (ok, _, _) = ket(&ket_dir, &["task", "assign", &tid, "claude"]);
    assert!(ok, "a preset agent name is accepted");
}

#[test]
fn a_run_result_has_lineage_to_its_task_context() {
    // When a task carries a context node, the result node parents to it, so
    // `dag lineage` on the result reaches the context (result nodes were
    // previously always parentless).
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-lineage");
    // A context node to reason over.
    let ctx = create_node(
        &ket_dir,
        "the source material",
        &["--kind", "context", "--agent", "human"],
    );

    let agent_sh = tmp.path().join("agent.sh");
    std::fs::write(&agent_sh, "#!/usr/bin/env bash\necho '{\"done\":1}'\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&agent_sh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    ket(
        &ket_dir,
        &[
            "agent",
            "register",
            "worker",
            "--command",
            &format!("bash {}", agent_sh.to_str().unwrap()),
        ],
    );
    // Create the task against the context node.
    let tid = ket_json(
        &ket_dir,
        &[
            "task",
            "create",
            "reason over it",
            "--by",
            "human",
            "--context",
            &ctx,
        ],
    )["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "worker"]);
    let result = ket_json(&ket_dir, &["run", &tid, "--agent", "worker"])["result_cid"]
        .as_str()
        .unwrap()
        .to_string();

    let lineage = ket_json(&ket_dir, &["dag", "lineage", &result]);
    let cids: Vec<String> = lineage
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["cid"].as_str().unwrap().to_string())
        .collect();
    assert!(
        cids.contains(&ctx),
        "result must have lineage to the task context: {cids:?}"
    );
    assert_eq!(
        verify_projection(&ket_dir)["clean"],
        true,
        "projection clean with the result's parent edge"
    );
}

#[test]
fn dolt_history_advances_on_repair() {
    // `ket history` used to be frozen at the two init commits because nothing
    // committed. A repair now checkpoints the projection, so history grows.
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("history-advances");
    create_node(&ket_dir, "n", &["--kind", "memory", "--agent", "a"]);
    let before = ket(&ket_dir, &["history"]).1.lines().count();
    let (ok, _, err) = ket(&ket_dir, &["repair"]);
    assert!(ok, "{err}");
    let after = ket(&ket_dir, &["history"]).1.lines().count();
    assert!(
        after > before,
        "history advanced after repair: {before} -> {after}"
    );
}

// --- #20 / #21: run routes through the stored assignee with the task's
// content, and every launch failure leaves a failed task with its reason ---

/// A stand-in agent: a shell script that records its argv to `capture`
/// (`<name>.argv`) and its stdin to `<name>.stdin`, and prints a JSON line.
/// Returns the registered command.
fn capture_agent(tmp: &Path, name: &str) -> (String, PathBuf) {
    let script = tmp.join(format!("{name}.sh"));
    let capture = tmp.join(format!("{name}.argv"));
    std::fs::write(
        &script,
        format!(
            "#!/usr/bin/env bash\nprintf '%s\\n---\\n' \"$@\" > '{}'\ncat > '{}'\necho '{{\"ok\":true}}'\n",
            capture.display(),
            capture.with_extension("stdin").display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    (format!("bash {}", script.display()), capture)
}

/// Everything a `capture_agent` was handed: its argv, then its stdin.
fn seen_by(capture: &Path) -> String {
    let argv = std::fs::read_to_string(capture).unwrap();
    let stdin = std::fs::read_to_string(capture.with_extension("stdin")).unwrap_or_default();
    format!("{argv}{stdin}")
}

fn task_row(ket_dir: &Path, tid: &str) -> String {
    ket(
        ket_dir,
        &[
            "sql",
            &format!("SELECT status, meta FROM tasks WHERE id='{tid}'"),
        ],
    )
    .1
}

#[test]
fn run_uses_the_stored_assignee_and_passes_the_task_content() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-assignee");
    let (cmd, capture) = capture_agent(tmp.path(), "review-agent");
    let (ok, _, err) = ket(
        &ket_dir,
        &["agent", "register", "review-agent", "--command", &cmd],
    );
    assert!(ok, "register: {err}");
    // the context the task is created against must reach the agent
    let ctx_cid = {
        let mut child = std::process::Command::new(ket_bin())
            .args(["--home", ket_dir.to_str().unwrap(), "put", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"CTX-BLOB the file under review")
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    let tid = ket_json(
        &ket_dir,
        &[
            "task",
            "create",
            "review the parser, carefully",
            "--by",
            "human",
            "--context",
            &ctx_cid,
        ],
    )["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (ok, _, err) = ket(&ket_dir, &["task", "assign", &tid, "review-agent"]);
    assert!(ok, "assign: {err}");

    // no --agent: the stored assignee runs it
    let (ok, out, err) = ket(&ket_dir, &["--json", "run", &tid]);
    assert!(ok, "run without --agent: {out}{err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["agent"], "review-agent");
    assert_eq!(v["agent_source"], "assigned");
    let seen = seen_by(&capture);
    assert!(
        seen.contains("review the parser, carefully"),
        "title in the invocation: {seen}"
    );
    assert!(
        seen.contains("CTX-BLOB the file under review"),
        "context in the invocation: {seen}"
    );
    assert!(seen.contains(&tid), "task id in the invocation: {seen}");
    assert!(task_row(&ket_dir, &tid).contains("done"));
}

#[test]
fn run_with_explicit_agent_is_recorded_as_an_override() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-override");
    let (cmd_a, _) = capture_agent(tmp.path(), "assignee");
    let (cmd_b, capture_b) = capture_agent(tmp.path(), "override");
    ket(
        &ket_dir,
        &["agent", "register", "assignee", "--command", &cmd_a],
    );
    ket(
        &ket_dir,
        &["agent", "register", "override", "--command", &cmd_b],
    );
    let tid = ket_json(&ket_dir, &["task", "create", "t", "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "assignee"]);
    let (ok, out, err) = ket(&ket_dir, &["--json", "run", &tid, "--agent", "override"]);
    assert!(ok, "{out}{err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["agent"], "override");
    assert_eq!(v["agent_source"], "override");
    assert!(
        capture_b.exists(),
        "the override agent, not the assignee, was invoked"
    );
    // the sealed result names the agent that actually ran
    let node = ket_json(
        &ket_dir,
        &["dag", "show", v["result_cid"].as_str().unwrap()],
    );
    assert_eq!(node["agent"], "override");
}

#[test]
fn run_refuses_an_unassigned_task_without_an_agent() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("run-unassigned");
    let tid = ket_json(&ket_dir, &["task", "create", "t", "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(err.contains("not assigned"), "{err}");
    assert!(
        task_row(&ket_dir, &tid).contains("pending"),
        "nothing ran, nothing changed"
    );
}

#[test]
fn run_marks_the_task_failed_when_the_agent_cannot_launch() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-launch-failure");
    // missing executable
    ket(
        &ket_dir,
        &[
            "agent",
            "register",
            "review-missing",
            "--command",
            "/definitely-not-installed-review-agent",
        ],
    );
    let tid = ket_json(
        &ket_dir,
        &["task", "create", "review spawn failure", "--by", "review"],
    )["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "review-missing"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid, "--agent", "review-missing"]);
    assert!(!ok);
    assert!(err.contains("definitely-not-installed"), "{err}");
    let row = task_row(&ket_dir, &tid);
    assert!(row.contains("failed"), "status must leave running: {row}");
    assert!(
        row.contains("launch") && row.contains("definitely-not-installed"),
        "reason kept on the row: {row}"
    );
    let meta = task_meta(&ket_dir, &tid);
    assert_eq!(meta["failed"]["phase"], "launch", "{meta}");

    // permission denied: a real file that is not executable
    let noexec = tmp.path().join("noexec-agent");
    std::fs::write(&noexec, "#!/usr/bin/env bash\necho hi\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&noexec, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    ket(
        &ket_dir,
        &[
            "agent",
            "register",
            "review-noexec",
            "--command",
            noexec.to_str().unwrap(),
        ],
    );
    let tid2 = ket_json(
        &ket_dir,
        &[
            "task",
            "create",
            "review permission failure",
            "--by",
            "review",
        ],
    )["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid2, "review-noexec"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid2]);
    assert!(!ok, "{err}");
    let row = task_row(&ket_dir, &tid2);
    assert!(row.contains("failed") && row.contains("launch"), "{row}");
    assert_eq!(task_meta(&ket_dir, &tid2)["failed"]["phase"], "launch");

    // the successful path is intact. (Nonzero exits and storage failures have
    // their own tests: a_nonzero_exit_keeps_a_reason_with_quotes_and_backslashes_as_json,
    // a_result_that_cannot_be_stored_fails_the_task_in_the_store_phase.)
    let (cmd, _) = capture_agent(tmp.path(), "fine");
    ket(&ket_dir, &["agent", "register", "fine", "--command", &cmd]);
    let tid3 = ket_json(&ket_dir, &["task", "create", "works", "--by", "review"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid3, "fine"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid3]);
    assert!(ok, "{err}");
    assert!(task_row(&ket_dir, &tid3).contains("done"));
}

#[test]
fn run_passes_a_multi_line_title_whole() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-multiline-title");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    // dolt quotes a multi-line value across CSV lines; reading the first
    // line only would hand the agent `"first line` and drop the rest
    let title = "first line, with a comma\nsecond line with \"quotes\"";
    let tid = ket_json(&ket_dir, &["task", "create", title, "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    let seen = std::fs::read_to_string(&capture).unwrap();
    assert!(
        seen.contains(title),
        "whole title in the invocation: {seen}"
    );
}

#[test]
fn a_successful_retry_drops_the_earlier_failure_reason() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-retry");
    ket(
        &ket_dir,
        &[
            "agent",
            "register",
            "missing",
            "--command",
            "/definitely-not-installed-review-agent",
        ],
    );
    let (cmd, _) = capture_agent(tmp.path(), "fine");
    ket(&ket_dir, &["agent", "register", "fine", "--command", &cmd]);
    let tid = ket_json(&ket_dir, &["task", "create", "retry me", "--by", "human"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ket(&ket_dir, &["task", "assign", &tid, "missing"]);
    let (ok, _, _) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(task_row(&ket_dir, &tid).contains("launch"));

    // reassigned and rerun: the row must not read `done` next to a failure
    ket(&ket_dir, &["task", "assign", &tid, "fine"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    let row = task_row(&ket_dir, &tid);
    assert!(
        row.contains("done") && !row.contains("failed"),
        "stale failure reason on a done task: {row}"
    );
}

// --- Review fixes on #20/#21: no exit leaves `running`, the failure reason
// round-trips as JSON, and context reaches the agent as content on stdin ---

/// A registered agent whose behaviour is the given bash body.
fn script_agent(tmp: &Path, name: &str, body: &str) -> String {
    let script = tmp.join(format!("{name}.sh"));
    std::fs::write(&script, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    format!("bash {}", script.display())
}

/// A single-column, single-row value from `ket sql`, decoded from dolt's CSV.
fn sql_value(ket_dir: &Path, sql: &str) -> String {
    let (ok, out, err) = ket(ket_dir, &["sql", sql]);
    assert!(ok, "{sql}: {err}");
    let row = out
        .split_once('\n')
        .map(|(_, r)| r.trim_end_matches(['\r', '\n']))
        .unwrap_or("");
    if row.len() >= 2 && row.starts_with('"') && row.ends_with('"') {
        row[1..row.len() - 1].replace("\"\"", "\"")
    } else {
        row.to_string()
    }
}

fn task_status(ket_dir: &Path, tid: &str) -> String {
    sql_value(
        ket_dir,
        &format!("SELECT status FROM tasks WHERE id='{tid}'"),
    )
}

/// `tasks.meta`, which must always be valid JSON when set.
fn task_meta(ket_dir: &Path, tid: &str) -> serde_json::Value {
    let raw = sql_value(ket_dir, &format!("SELECT meta FROM tasks WHERE id='{tid}'"));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("meta is not JSON ({e}): {raw:?}"))
}

fn new_task(ket_dir: &Path, title: &str, extra: &[&str]) -> String {
    let mut args = vec!["task", "create", title, "--by", "human"];
    args.extend_from_slice(extra);
    ket_json(ket_dir, &args)["id"].as_str().unwrap().to_string()
}

fn put_blob(ket_dir: &Path, bytes: &[u8]) -> String {
    use std::io::Write;
    let mut child = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "put", "-"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(bytes).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn an_agent_with_no_runnable_command_does_not_leave_the_task_running() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, _tmp) = fresh_ket("run-unresolvable");
    // copilot is a known preset name (assign accepts it) but has no built-in
    // invocation unless registered
    let tid = new_task(&ket_dir, "suggest something", &[]);
    let (ok, _, err) = ket(&ket_dir, &["task", "assign", &tid, "copilot"]);
    assert!(ok, "{err}");
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok, "nothing could run");
    assert!(err.contains("copilot"), "{err}");
    assert_eq!(task_status(&ket_dir, &tid), "assigned", "never started");

    // a registered command that is only whitespace has no program
    ket(
        &ket_dir,
        &["agent", "register", "blank", "--command", "   "],
    );
    let tid2 = new_task(&ket_dir, "blank agent", &[]);
    ket(&ket_dir, &["task", "assign", &tid2, "blank"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid2]);
    assert!(!ok);
    assert!(err.contains("blank"), "{err}");
    assert_eq!(task_status(&ket_dir, &tid2), "assigned", "never started");
}

#[test]
fn a_nonzero_exit_keeps_a_reason_with_quotes_and_backslashes_as_json() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-exit-reason");
    let stderr = r#"bad "thing" happened\path\n"#;
    let cmd = script_agent(
        tmp.path(),
        "grumpy",
        &format!("printf '%s' '{stderr}' >&2\nexit 3"),
    );
    ket(
        &ket_dir,
        &["agent", "register", "grumpy", "--command", &cmd],
    );
    let tid = new_task(&ket_dir, "fail loudly", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "grumpy"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(
        err.contains(stderr),
        "the agent's error reaches the user: {err}"
    );
    assert_eq!(task_status(&ket_dir, &tid), "failed");
    let meta = task_meta(&ket_dir, &tid);
    assert_eq!(meta["failed"]["phase"], "exit", "{meta}");
    let reason = meta["failed"]["reason"].as_str().unwrap();
    assert!(
        reason.contains("exit status: 3") && reason.ends_with(stderr),
        "exact reason kept: {reason:?}"
    );
}

#[test]
fn a_huge_stderr_is_bounded_on_the_row_and_the_agent_error_survives() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-huge-stderr");
    let cmd = script_agent(
        tmp.path(),
        "noisy",
        "{ printf 'HEAD-MARK'; head -c 300000 /dev/zero | tr '\\0' x; printf 'TAIL-MARK'; } >&2\nexit 1",
    );
    ket(&ket_dir, &["agent", "register", "noisy", "--command", &cmd]);
    let tid = new_task(&ket_dir, "fail at length", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "noisy"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(
        err.contains("exit status: 1") && err.contains("HEAD-MARK"),
        "the agent's failure, not a storage error, is reported: {}",
        &err[..err.len().min(500)]
    );
    assert_eq!(task_status(&ket_dir, &tid), "failed");
    let meta = task_meta(&ket_dir, &tid);
    assert_eq!(meta["failed"]["phase"], "exit");
    let reason = meta["failed"]["reason"].as_str().unwrap();
    assert!(reason.len() < 16 * 1024, "bounded: {} bytes", reason.len());
    assert!(
        reason.contains("HEAD-MARK") && reason.contains("TAIL-MARK"),
        "both ends of the output kept"
    );
}

#[test]
fn a_result_that_cannot_be_stored_fails_the_task_in_the_store_phase() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-store-failure");
    // the agent exits 0, but takes the projection table away first, so
    // sealing its result into SQL fails after it finished
    let db = ket_dir.join("ket.db");
    let cmd = script_agent(
        tmp.path(),
        "saboteur",
        &format!(
            "cd '{}' && dolt sql -q 'RENAME TABLE dag_nodes TO dag_nodes_gone' >/dev/null\necho '{{\"ok\":1}}'",
            db.display()
        ),
    );
    ket(
        &ket_dir,
        &["agent", "register", "saboteur", "--command", &cmd],
    );
    let tid = new_task(&ket_dir, "finish, then fail to store", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "saboteur"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok, "{err}");
    assert_eq!(task_status(&ket_dir, &tid), "failed");
    let meta = task_meta(&ket_dir, &tid);
    assert_eq!(meta["failed"]["phase"], "store", "{meta}");
    assert!(
        meta["failed"]["reason"]
            .as_str()
            .unwrap()
            .contains("exited 0"),
        "{meta}"
    );
}

#[test]
fn a_context_node_reaches_the_agent_as_its_content() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-context-node");
    let ctx = create_node(&ket_dir, "the source material", &["--kind", "context"]);
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let tid = new_task(&ket_dir, "read it", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    let seen = seen_by(&capture);
    assert!(seen.contains("the source material"), "content: {seen}");
    assert!(
        !seen.contains("output_cid"),
        "not the node's JSON wrapper: {seen}"
    );
}

#[test]
fn context_is_delivered_on_stdin_whatever_its_size_or_shape() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-context-stdin");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );

    // larger than one argv element may be (128 KiB on Linux)
    let big = "y".repeat(200 * 1024);
    let ctx = put_blob(&ket_dir, big.as_bytes());
    let tid = new_task(&ket_dir, "read a lot", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{}", &err[..err.len().min(500)]);
    assert_eq!(
        std::fs::read_to_string(capture.with_extension("stdin")).unwrap(),
        big
    );
    assert_eq!(task_status(&ket_dir, &tid), "done");

    // a context that looks like a flag never becomes an argument
    let ctx = put_blob(&ket_dir, b"--model=evil\nthen the real material");
    let tid = new_task(&ket_dir, "read a flag", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    let argv = std::fs::read_to_string(&capture).unwrap();
    assert!(
        !argv.contains("--model=evil"),
        "context leaked into argv: {argv}"
    );
    assert!(
        argv.starts_with(&format!("Task {tid}: read a flag")),
        "the prompt is the only argument: {argv}"
    );
    assert!(std::fs::read_to_string(capture.with_extension("stdin"))
        .unwrap()
        .starts_with("--model=evil"));
}

// --- Second review round: the stdin feed tolerates an agent that ignores
// its context, and cannot deadlock against one that talks first ---

/// `ket run <tid>` with a deadline: a run that has not finished in `secs` is
/// killed and reported as a timeout, so a deadlock fails the test instead
/// of hanging it. ket's own output goes to files, never a pipe nobody reads.
fn ket_run_within(ket_dir: &Path, tid: &str, secs: u64) -> Result<(bool, String), String> {
    let out_dir = tempfile::tempdir().unwrap();
    let stdout = out_dir.path().join("stdout");
    let stderr = out_dir.path().join("stderr");
    let mut child = Command::new(ket_bin())
        .args(["--home", ket_dir.to_str().unwrap(), "run", tid])
        .stdin(std::process::Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let mut text = std::fs::read_to_string(&stdout).unwrap_or_default();
            let err = std::fs::read(&stderr).unwrap_or_default();
            text.push_str(&String::from_utf8_lossy(&err[..err.len().min(2000)]));
            return Ok((status.success(), text));
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("`ket run {tid}` did not finish within {secs}s"));
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[test]
fn an_agent_that_exits_without_reading_its_context_still_completes() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-unread-context");
    // exits at once: ket's write of a context far larger than a pipe buffer
    // meets a closed pipe (EPIPE), which is the agent's choice, not a failure
    let cmd = script_agent(tmp.path(), "ignorer", "echo '{\"ok\":true}'\nexit 0");
    ket(
        &ket_dir,
        &["agent", "register", "ignorer", "--command", &cmd],
    );
    let ctx = put_blob(&ket_dir, &vec![b'c'; 4 * 1024 * 1024]);
    let tid = new_task(&ket_dir, "ignore the context", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "ignorer"]);
    let (ok, out) = ket_run_within(&ket_dir, &tid, 60).unwrap();
    assert!(ok, "{out}");
    assert_eq!(
        task_status(&ket_dir, &tid),
        "done",
        "{}",
        task_row(&ket_dir, &tid)
    );
}

#[test]
fn an_agent_that_writes_megabytes_before_reading_stdin_does_not_deadlock() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-chatty-agent");
    // ~5 MB to each of stdout and stderr before touching stdin: if ket fed
    // stdin before collecting output, both sides would block on a full pipe
    let cmd = script_agent(
        tmp.path(),
        "chatty",
        "head -c 5000000 /dev/zero | tr '\\0' o\nhead -c 5000000 /dev/zero | tr '\\0' e >&2\ncat > /dev/null\nexit 0",
    );
    ket(
        &ket_dir,
        &["agent", "register", "chatty", "--command", &cmd],
    );
    let ctx = put_blob(&ket_dir, &vec![b'c'; 4 * 1024 * 1024]);
    let tid = new_task(&ket_dir, "talk first", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "chatty"]);
    let (ok, out) = ket_run_within(&ket_dir, &tid, 60).unwrap();
    assert!(ok, "{out}");
    assert_eq!(task_status(&ket_dir, &tid), "done");
}

#[test]
fn a_binary_context_reaches_the_agent_byte_for_byte() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-binary-context");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    // not UTF-8: a lossy decode would turn ff, fe and 80 into U+FFFD
    let bytes: &[u8] = b"\xff\xfe\x00\x01binary\x80";
    let ctx = put_blob(&ket_dir, bytes);
    let tid = new_task(&ket_dir, "read bytes", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    assert_eq!(
        std::fs::read(capture.with_extension("stdin")).unwrap(),
        bytes,
        "the context must arrive unmodified"
    );
    assert_eq!(task_status(&ket_dir, &tid), "done");
}

/// A run whose context cannot be read must fail the task, say so in its
/// meta (phase `context`, naming the CID), and say on stderr that it was
/// the task's context, not some other content, that was missing.
fn assert_context_failure(ket_dir: &Path, tid: &str, cid: &str, err: &str) {
    assert!(err.contains("context") && err.contains(cid), "{err}");
    assert_eq!(
        task_status(ket_dir, tid),
        "failed",
        "{}",
        task_row(ket_dir, tid)
    );
    let meta = task_meta(ket_dir, tid);
    assert_eq!(meta["failed"]["phase"], "context", "{meta}");
    let reason = meta["failed"]["reason"].as_str().unwrap();
    assert!(reason.contains(cid), "{meta}");
}

#[test]
fn a_dangling_context_cid_fails_the_task_with_a_reason() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-dangling-context");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let missing = "0".repeat(64);
    let tid = new_task(&ket_dir, "read nothing", &["--context", &missing]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok, "{out}");
    assert_context_failure(&ket_dir, &tid, &missing, &err);
    assert!(
        !capture.exists(),
        "the agent must not run without its context"
    );
}

#[test]
fn a_context_node_whose_content_is_gone_fails_the_task_with_a_reason() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-dangling-node-content");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let created = ket_json(
        &ket_dir,
        &[
            "dag",
            "create",
            "material that will vanish",
            "--kind",
            "context",
        ],
    );
    let node = created["node_cid"].as_str().unwrap().to_string();
    let content = created["content_cid"].as_str().unwrap().to_string();
    std::fs::remove_file(ket_dir.join("cas").join(&content)).unwrap();
    let tid = new_task(&ket_dir, "read a node", &["--context", &node]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok, "{out}");
    assert_context_failure(&ket_dir, &tid, &node, &err);
    // the reason also names the content that is missing
    let meta = task_meta(&ket_dir, &tid);
    assert!(
        meta["failed"]["reason"]
            .as_str()
            .unwrap()
            .contains(&content),
        "{meta}"
    );
    assert!(
        !capture.exists(),
        "the agent must not run without its context"
    );
}

#[test]
fn a_refused_run_leaves_an_assigned_task_with_a_dangling_context_assigned() {
    if !has_dolt() {
        return;
    }
    // An unknown agent is refused before anything runs; the task's context
    // is not even looked at, so a dangling context must not fail the task.
    let (ket_dir, tmp) = fresh_ket("run-refused-dangling-context");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let missing = "0".repeat(64);
    let tid = new_task(&ket_dir, "read nothing", &["--context", &missing]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid, "--agent", "rdd"]);
    assert!(!ok, "{out}");
    assert_eq!(
        task_status(&ket_dir, &tid),
        "assigned",
        "{}",
        task_row(&ket_dir, &tid)
    );
    assert!(err.contains("agent rdd"), "{err}");
    assert!(!capture.exists(), "nothing must run");
}

#[test]
fn a_refused_run_leaves_a_done_task_done_even_if_its_context_is_gone() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-refused-done-task");
    let (cmd, _capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let ctx = put_blob(&ket_dir, b"material that will vanish");
    let tid = new_task(&ket_dir, "read once", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    assert_eq!(task_status(&ket_dir, &tid), "done");
    let result = sql_value(
        &ket_dir,
        &format!("SELECT result_cid FROM tasks WHERE id='{tid}'"),
    );
    assert!(!result.is_empty());

    std::fs::remove_file(ket_dir.join("cas").join(&ctx)).unwrap();
    let (ok, out, err) = ket(&ket_dir, &["run", &tid, "--agent", "nosuch"]);
    assert!(!ok, "{out}");
    assert_eq!(
        task_status(&ket_dir, &tid),
        "done",
        "{}",
        task_row(&ket_dir, &tid)
    );
    assert!(err.contains("agent nosuch"), "{err}");
    assert_eq!(
        sql_value(
            &ket_dir,
            &format!("SELECT result_cid FROM tasks WHERE id='{tid}'"),
        ),
        result,
        "the finished result must survive a refused re-run"
    );
}

// --- #23: every run ends in a recorded state; runs do not race or hang ---

/// Start `ket run <tid> [extra]` without waiting for it. Output goes to
/// files, never a pipe nobody reads.
fn spawn_run(
    ket_dir: &Path,
    tid: &str,
    extra: &[&str],
) -> (std::process::Child, tempfile::TempDir) {
    let out_dir = tempfile::tempdir().unwrap();
    let mut args = vec!["--home", ket_dir.to_str().unwrap(), "run", tid];
    args.extend_from_slice(extra);
    let child = Command::new(ket_bin())
        .args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(std::fs::File::create(out_dir.path().join("stdout")).unwrap())
        .stderr(std::fs::File::create(out_dir.path().join("stderr")).unwrap())
        .spawn()
        .unwrap();
    (child, out_dir)
}

/// Wait for a spawned process, killing it (and failing) after `secs`.
fn wait_within(child: &mut std::process::Child, secs: u64, what: &str) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{what} did not finish within {secs}s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn wait_for_status(ket_dir: &Path, tid: &str, want: &str, secs: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while task_status(ket_dir, tid) != want {
        assert!(
            std::time::Instant::now() < deadline,
            "task never became {want}: {}",
            task_row(ket_dir, tid)
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

fn pid_alive(pid: &str) -> bool {
    Command::new("kill")
        .args(["-0", pid])
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn result_cid(ket_dir: &Path, tid: &str) -> String {
    sql_value(
        ket_dir,
        &format!("SELECT result_cid FROM tasks WHERE id='{tid}'"),
    )
}

/// An agent that records its pid and then sleeps far longer than any test.
fn sleeper_agent(ket_dir: &Path, tmp: &Path, name: &str) -> PathBuf {
    let pidfile = tmp.join(format!("{name}.pid"));
    let cmd = script_agent(
        tmp,
        name,
        &format!("echo $$ > '{}'\nexec sleep 300", pidfile.display()),
    );
    let (ok, _, err) = ket(ket_dir, &["agent", "register", name, "--command", &cmd]);
    assert!(ok, "{err}");
    pidfile
}

#[cfg(unix)]
#[test]
fn an_interrupted_run_kills_the_agent_and_records_why() {
    if !has_dolt() {
        return;
    }
    for signal in ["INT", "TERM"] {
        let (ket_dir, tmp) = fresh_ket("run-interrupted");
        let pidfile = sleeper_agent(&ket_dir, tmp.path(), "sleeper");
        let tid = new_task(&ket_dir, "sleep", &[]);
        ket(&ket_dir, &["task", "assign", &tid, "sleeper"]);

        let (mut run, _out) = spawn_run(&ket_dir, &tid, &[]);
        wait_for_status(&ket_dir, &tid, "running", 30);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !pidfile.exists() {
            assert!(std::time::Instant::now() < deadline, "agent never started");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        // Only ket gets the signal (as with `timeout -s INT ket run ...`):
        // the agent dies because ket kills it, not because it shared the signal.
        let sent = Command::new("kill")
            .args([&format!("-{signal}"), &run.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
        let status = wait_within(&mut run, 30, "interrupted ket run");
        assert!(!status.success(), "an interrupted run is not a success");

        assert_eq!(
            task_status(&ket_dir, &tid),
            "failed",
            "SIG{signal}: {}",
            task_row(&ket_dir, &tid)
        );
        let meta = task_meta(&ket_dir, &tid);
        assert_eq!(meta["failed"]["phase"], "interrupted", "{meta}");
        assert!(
            meta["failed"]["reason"]
                .as_str()
                .unwrap()
                .contains(&format!("SIG{signal}")),
            "{meta}"
        );
        let pid = std::fs::read_to_string(&pidfile).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while pid_alive(pid.trim()) {
            assert!(
                std::time::Instant::now() < deadline,
                "the agent outlived the interrupted run"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

#[test]
fn a_run_past_its_timeout_is_killed_and_recorded() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-timeout");
    // A wrapper, as most real agent commands are: the script stays alive as
    // the direct child and the work happens in a process under it. Killing
    // only the direct child would leave that one running.
    let pidfile = tmp.path().join("worker.pid");
    let cmd = script_agent(
        tmp.path(),
        "sleeper",
        &format!("sleep 300 &\necho $! > '{}'\nwait", pidfile.display()),
    );
    ket(
        &ket_dir,
        &["agent", "register", "sleeper", "--command", &cmd],
    );
    let tid = new_task(&ket_dir, "sleep", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "sleeper"]);

    let (mut run, _out) = spawn_run(&ket_dir, &tid, &["--timeout", "1.5"]);
    let status = wait_within(&mut run, 30, "ket run --timeout");
    assert!(!status.success());
    assert_eq!(
        task_status(&ket_dir, &tid),
        "failed",
        "{}",
        task_row(&ket_dir, &tid)
    );
    assert_eq!(task_meta(&ket_dir, &tid)["failed"]["phase"], "timeout");
    let pid = std::fs::read_to_string(&pidfile).unwrap();
    assert!(
        !pid_alive(pid.trim()),
        "a process under the agent outlived its timeout"
    );

    // a timeout too large to be a deadline is no limit, not a panic
    let (quick, _capture) = capture_agent(tmp.path(), "quick");
    ket(
        &ket_dir,
        &["agent", "register", "quick", "--command", &quick],
    );
    let tid3 = new_task(&ket_dir, "huge timeout", &[]);
    ket(&ket_dir, &["task", "assign", &tid3, "quick"]);
    let (ok, out, err) = ket(&ket_dir, &["run", &tid3, "--timeout", "1e19"]);
    assert!(ok, "{out}{err}");
    assert_eq!(task_status(&ket_dir, &tid3), "done");

    // not a number of seconds: refused before anything runs
    let tid2 = new_task(&ket_dir, "bad timeout", &[]);
    ket(&ket_dir, &["task", "assign", &tid2, "sleeper"]);
    let (ok, _, err) = ket(&ket_dir, &["run", &tid2, "--timeout", "0"]);
    assert!(!ok);
    assert!(err.contains("--timeout"), "{err}");
    assert_eq!(task_status(&ket_dir, &tid2), "assigned");
}

/// The agent exits, but a process it left behind still holds its stdin
/// (never reading it) and its stdout. `ket run` used to wait on that stdin
/// write for as long as the leftover lived.
#[test]
fn a_leftover_background_process_does_not_hang_the_run() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-leftover");
    let cmd = script_agent(
        tmp.path(),
        "leaver",
        "( sleep 60 ) &\necho 'the agent answer'\nexit 0",
    );
    ket(
        &ket_dir,
        &["agent", "register", "leaver", "--command", &cmd],
    );
    // far more than a pipe buffer, so the write cannot complete unread
    let ctx = put_blob(&ket_dir, &vec![b'c'; 4 * 1024 * 1024]);
    let tid = new_task(&ket_dir, "leave something behind", &["--context", &ctx]);
    ket(&ket_dir, &["task", "assign", &tid, "leaver"]);

    let (ok, out) = ket_run_within(&ket_dir, &tid, 30).unwrap();
    assert!(ok, "{out}");
    assert_eq!(
        task_status(&ket_dir, &tid),
        "done",
        "{}",
        task_row(&ket_dir, &tid)
    );
    let result = result_cid(&ket_dir, &tid);
    let (_, shown, _) = ket(&ket_dir, &["get", &result]);
    let node: serde_json::Value = serde_json::from_str(&shown).unwrap();
    let (_, answer, _) = ket(&ket_dir, &["get", node["output_cid"].as_str().unwrap()]);
    assert!(answer.contains("the agent answer"), "{answer}");
}

#[test]
fn running_and_done_tasks_are_not_run_again_without_force() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-guard");
    // succeeds while `ok` exists, fails once it is removed
    let marker = tmp.path().join("ok");
    std::fs::write(&marker, "").unwrap();
    let runs = tmp.path().join("runs");
    let cmd = script_agent(
        tmp.path(),
        "flaky",
        &format!(
            "echo run >> '{}'\n[ -e '{}' ] || {{ echo 'second attempt broke' >&2; exit 3; }}\necho '{{\"ok\":true}}'",
            runs.display(),
            marker.display()
        ),
    );
    ket(&ket_dir, &["agent", "register", "flaky", "--command", &cmd]);
    let tid = new_task(&ket_dir, "once", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "flaky"]);
    let count = || {
        std::fs::read_to_string(&runs)
            .unwrap_or_default()
            .lines()
            .count()
    };

    let (ok, out, err) = ket(&ket_dir, &["run", &tid]);
    assert!(ok, "{out}{err}");
    let first = result_cid(&ket_dir, &tid);
    assert!(!first.is_empty());

    // done: refused, untouched
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(err.contains("is done") && err.contains("--force"), "{err}");
    assert_eq!(count(), 1, "a refused run must not start the agent");
    assert_eq!(task_status(&ket_dir, &tid), "done");
    assert_eq!(result_cid(&ket_dir, &tid), first);

    // forced, and this attempt fails: it must not end `failed` next to the
    // earlier attempt's result
    std::fs::remove_file(&marker).unwrap();
    let (ok, _, err) = ket(&ket_dir, &["run", &tid, "--force"]);
    assert!(!ok);
    assert!(err.contains("second attempt broke"), "{err}");
    assert_eq!(count(), 2);
    assert_eq!(task_status(&ket_dir, &tid), "failed");
    assert_eq!(
        result_cid(&ket_dir, &tid),
        "",
        "a failed rerun must not keep the previous attempt's result: {}",
        task_row(&ket_dir, &tid)
    );

    // running (a run that died without recording an outcome): refused,
    // then reclaimed with --force
    std::fs::write(&marker, "").unwrap();
    let (ok, _, err) = ket(
        &ket_dir,
        &[
            "sql",
            &format!("UPDATE tasks SET status='running' WHERE id='{tid}'"),
        ],
    );
    assert!(ok, "{err}");
    let (ok, _, err) = ket(&ket_dir, &["run", &tid]);
    assert!(!ok);
    assert!(err.contains("is running"), "{err}");
    assert_eq!(count(), 2);
    assert_eq!(task_status(&ket_dir, &tid), "running");
    let (ok, out, err) = ket(&ket_dir, &["run", &tid, "--force"]);
    assert!(ok, "{out}{err}");
    assert_eq!(task_status(&ket_dir, &tid), "done");
    assert_eq!(count(), 3);
}

#[test]
fn concurrent_runs_of_one_task_start_the_agent_once() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-race");
    let runs = tmp.path().join("runs");
    let cmd = script_agent(
        tmp.path(),
        "slow",
        &format!(
            "echo run >> '{}'\nsleep 2\necho '{{\"ok\":true}}'",
            runs.display()
        ),
    );
    ket(&ket_dir, &["agent", "register", "slow", "--command", &cmd]);
    let tid = new_task(&ket_dir, "contended", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "slow"]);

    let mut children: Vec<_> = (0..4).map(|_| spawn_run(&ket_dir, &tid, &[])).collect();
    let succeeded = children
        .iter_mut()
        .map(|(child, _)| wait_within(child, 60, "concurrent ket run"))
        .filter(|s| s.success())
        .count();
    assert_eq!(succeeded, 1, "exactly one run may hold the task");
    assert_eq!(
        std::fs::read_to_string(&runs).unwrap().lines().count(),
        1,
        "the agent must have been started once"
    );
    assert_eq!(task_status(&ket_dir, &tid), "done");
    assert!(!result_cid(&ket_dir, &tid).is_empty());
}

/// The built-in claude and codex invocations, exercised end to end with a
/// stand-in on PATH: the argv each preset is given and the context on stdin.
#[test]
fn preset_agents_get_their_argv_and_the_context_on_stdin() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-presets");
    let bin = tmp.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    for name in ["claude", "codex"] {
        let exe = bin.join(name);
        std::fs::write(
            &exe,
            format!(
                "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > '{0}/{name}.argv'\ncat > '{0}/{name}.stdin'\necho '{{\"ok\":true}}'\n",
                tmp.path().display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let ctx = put_blob(&ket_dir, b"--looks-like-a-flag\nthe material");
    for (name, leading) in [
        ("claude", vec!["-p", "--output-format", "json"]),
        ("codex", vec!["exec"]),
    ] {
        let tid = new_task(&ket_dir, &format!("ask {name}"), &["--context", &ctx]);
        let (ok, _, err) = ket(&ket_dir, &["task", "assign", &tid, name]);
        assert!(ok, "{err}");
        let out = Command::new(ket_bin())
            .args(["--home", ket_dir.to_str().unwrap(), "--json", "run", &tid])
            .env("PATH", &path)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let ran: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(ran["agent"], name);
        assert_eq!(ran["agent_source"], "assigned");

        let argv = std::fs::read_to_string(tmp.path().join(format!("{name}.argv"))).unwrap();
        let args: Vec<&str> = argv.lines().collect();
        assert_eq!(&args[..leading.len()], &leading[..], "{argv}");
        // then exactly one more argument: the prompt (task line, blank,
        // instructions), never the context
        assert_eq!(
            args[leading.len()],
            format!("Task {tid}: ask {name}"),
            "{argv}"
        );
        assert!(!argv.contains("the material"), "{argv}");
        let stdin = std::fs::read_to_string(tmp.path().join(format!("{name}.stdin"))).unwrap();
        assert_eq!(stdin, "--looks-like-a-flag\nthe material");
        assert_eq!(task_status(&ket_dir, &tid), "done");
    }
}

#[test]
fn run_names_what_is_missing_and_how_the_agent_was_chosen() {
    if !has_dolt() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-nits");
    // an id that names no task is "not found", with or without --agent
    let (ok, _, err) = ket(&ket_dir, &["run", "no-such-task"]);
    assert!(!ok);
    assert!(err.contains("not found"), "{err}");
    assert!(!err.contains("not assigned"), "{err}");

    // an agent name with a quote in it survives registration, assignment
    // and the status updates of a run
    let (cmd, _capture) = capture_agent(tmp.path(), "obrien");
    let (ok, _, err) = ket(
        &ket_dir,
        &["agent", "register", "o'brien", "--command", &cmd],
    );
    assert!(ok, "{err}");
    let tid = new_task(&ket_dir, "it's quoted", &[]);
    let (ok, _, err) = ket(&ket_dir, &["task", "assign", &tid, "o'brien"]);
    assert!(ok, "{err}");
    // naming the assignee explicitly is not an override
    let ran = ket_json(&ket_dir, &["run", &tid, "--agent", "o'brien"]);
    assert_eq!(ran["agent"], "o'brien");
    assert_eq!(ran["agent_source"], "assigned");
    assert_eq!(task_status(&ket_dir, &tid), "done");
}

/// Ctrl-C while `ket run` is still waiting for the store (another ket
/// process holds the Dolt lock) must not go on to claim the task, start the
/// agent and kill it: the task is left exactly as it was.
#[cfg(unix)]
#[test]
fn an_interrupt_while_waiting_for_the_store_leaves_the_task_alone() {
    if !has_dolt() || Command::new("flock").arg("--version").output().is_err() {
        return;
    }
    let (ket_dir, tmp) = fresh_ket("run-interrupt-waiting");
    let (cmd, capture) = capture_agent(tmp.path(), "reader");
    ket(
        &ket_dir,
        &["agent", "register", "reader", "--command", &cmd],
    );
    let tid = new_task(&ket_dir, "wait for the lock", &[]);
    ket(&ket_dir, &["task", "assign", &tid, "reader"]);

    // Hold the store lock the way another ket process would.
    let lock = ket_dir.join("ket.db").join(".ket-dolt.lock");
    assert!(lock.exists(), "lock file moved: {}", lock.display());
    let mut holder = Command::new("flock")
        .args([lock.to_str().unwrap(), "sleep", "4"])
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));

    let (mut run, _out) = spawn_run(&ket_dir, &tid, &[]);
    std::thread::sleep(std::time::Duration::from_millis(1000));
    assert!(run.try_wait().unwrap().is_none(), "run should be waiting");
    let sent = Command::new("kill")
        .args(["-INT", &run.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let status = wait_within(&mut run, 60, "interrupted ket run");
    holder.wait().unwrap();

    assert!(!status.success());
    assert_eq!(
        task_status(&ket_dir, &tid),
        "assigned",
        "{}",
        task_row(&ket_dir, &tid)
    );
    assert!(!capture.exists(), "the agent must not have been started");
}
