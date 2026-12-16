//! `ket dag label`, `ket dag consistent` and `ket dag audit` against a CAS fixture, without Dolt.
use ket_cas::{Cid, Store};
use ket_dag::{Dag, DagNode, EdgeKind, NodeKind};
use serde_json::{json as obj, Value};
use std::path::Path;
use std::process::{Command, Output};

fn node(cas: &Store, label: &str, parents: Vec<(Cid, EdgeKind)>) -> Cid {
    let content = cas.put(label.as_bytes()).unwrap();
    Dag::new(cas)
        .put_node(&DagNode::new_typed(
            NodeKind::Reasoning,
            parents,
            content,
            "test",
        ))
        .unwrap()
}

fn ket(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ket"))
        .arg("--home")
        .arg(home)
        .args(args)
        .output()
        .unwrap()
}

fn json(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn label_of<'a>(report: &'a Value, cid: &Cid) -> Option<&'a str> {
    report["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["cid"] == cid.as_str())
        .map(|n| n["label"].as_str().unwrap())
}

#[test]
fn label_reports_defeat_reinstatement_and_the_view_it_was_asked_about() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let claim = node(&cas, "claim", vec![]);
    let built_on = node(
        &cas,
        "built on it",
        vec![(claim.clone(), EdgeKind::Derives)],
    );
    let notice = node(&cas, "retraction", vec![(claim.clone(), EdgeKind::Refutes)]);

    // The view of the dependent alone does not hold the retraction.
    let alone = json(ket(&home, &["dag", "label", built_on.as_str()]));
    assert_eq!(alone["schema"], "ket.labelling/v1");
    assert_eq!(alone["scope"], "closure");
    assert_eq!(label_of(&alone, &claim), Some("in"));
    assert_eq!(label_of(&alone, &notice), None);

    // With the retraction in view, the claim and what rests on it are out.
    let both = json(ket(
        &home,
        &["dag", "label", built_on.as_str(), notice.as_str()],
    ));
    assert_eq!(label_of(&both, &claim), Some("out"));
    assert_eq!(label_of(&both, &built_on), Some("out"));
    assert_eq!(label_of(&both, &notice), Some("in"));
    assert_eq!(both["counts"]["out"], 2);
    assert_eq!(both["complete"], true);

    // Retract the retraction: the whole store has the claim back in.
    let withdrawn = node(
        &cas,
        "retraction withdrawn",
        vec![(notice.clone(), EdgeKind::Refutes)],
    );
    let all = json(ket(&home, &["dag", "label", "--all"]));
    assert_eq!(all["scope"], "store");
    assert_eq!(label_of(&all, &claim), Some("in"));
    assert_eq!(label_of(&all, &built_on), Some("in"));
    assert_eq!(label_of(&all, &notice), Some("out"));
    assert_eq!(label_of(&all, &withdrawn), Some("in"));
}

#[test]
fn consistent_names_the_nodes_two_views_disagree_on() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let claim = node(&cas, "claim", vec![]);
    let built_on = node(
        &cas,
        "built on it",
        vec![(claim.clone(), EdgeKind::Derives)],
    );
    let also = node(
        &cas,
        "also built on it",
        vec![(claim.clone(), EdgeKind::Derives)],
    );
    let notice = node(&cas, "retraction", vec![(claim.clone(), EdgeKind::Refutes)]);

    let agree = json(ket(
        &home,
        &[
            "dag",
            "consistent",
            "--a",
            built_on.as_str(),
            "--b",
            also.as_str(),
        ],
    ));
    assert_eq!(agree["schema"], "ket.consistency/v1");
    assert_eq!(agree["consistent"], true);
    assert_eq!(agree["shared_nodes"], 1);
    assert_eq!(agree["flips"].as_array().unwrap().len(), 0);

    let disagree = json(ket(
        &home,
        &[
            "dag",
            "consistent",
            "--a",
            built_on.as_str(),
            "--a",
            also.as_str(),
            "--b",
            notice.as_str(),
        ],
    ));
    assert_eq!(disagree["consistent"], false);
    let flips = disagree["flips"].as_array().unwrap();
    assert_eq!(flips.len(), 3, "{flips:?}");
    for flip in flips {
        assert_eq!(flip["side"], "a");
        assert_eq!(flip["before"], "in");
        assert_eq!(flip["after"], "out");
        // Every witness ends at the retraction the first view did not hold.
        assert_eq!(
            flip["because"].as_array().unwrap().last().unwrap(),
            notice.as_str()
        );
    }
}

#[test]
fn bad_arguments_and_absent_roots_fail() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let cid = node(&cas, "a", vec![]);
    let absent = "0".repeat(64);
    for args in [
        vec!["dag", "label"],
        vec!["dag", "label", "not-a-cid"],
        vec!["dag", "label", absent.as_str()],
        vec!["dag", "label", "--all", cid.as_str()],
        vec!["dag", "consistent", "--a", cid.as_str()],
        vec![
            "dag",
            "consistent",
            "--a",
            cid.as_str(),
            "--b",
            absent.as_str(),
        ],
        vec!["dag", "consistent", "--a", "../x", "--b", cid.as_str()],
        vec!["dag", "label", cid.as_str(), "--support", "some"],
        vec!["dag", "label", cid.as_str(), "--ignore-attacks-by"],
    ] {
        let output = ket(&home, &args);
        assert!(!output.status.success(), "{args:?} should fail");
    }
}

#[test]
fn the_policy_flags_change_the_reading_and_the_report_records_them() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let cited = node(&cas, "cited", vec![]);
    let also_cited = node(&cas, "also cited", vec![]);
    let paper = node(
        &cas,
        "paper",
        vec![
            (cited.clone(), EdgeKind::Grounds),
            (also_cited, EdgeKind::Grounds),
        ],
    );
    let notice = node(&cas, "retraction", vec![(cited.clone(), EdgeKind::Refutes)]);
    let content = cas.put(b"build failed").unwrap();
    let auto = Dag::new(&cas)
        .put_node(&DagNode::new_typed(
            NodeKind::Score,
            vec![(paper.clone(), EdgeKind::Refutes)],
            content,
            "auto:compile",
        ))
        .unwrap();
    let roots = [paper.as_str(), notice.as_str(), auto.as_str()];

    let default = json(ket(&home, &[&["dag", "label"][..], &roots].concat()));
    assert_eq!(default["policy"]["support"], "all");
    assert_eq!(label_of(&default, &paper), Some("out"));

    // One retracted citation among two no longer takes the paper down, but
    // the auto-scorer's refutation still does.
    let any = json(ket(
        &home,
        &[&["dag", "label", "--support", "any"][..], &roots].concat(),
    ));
    assert_eq!(any["policy"]["support"], "any");
    assert_eq!(label_of(&any, &cited), Some("out"));
    assert_eq!(label_of(&any, &paper), Some("out"));

    let both = json(ket(
        &home,
        &[
            &[
                "dag",
                "label",
                "--support",
                "any",
                "--ignore-attacks-by",
                "auto:compile",
            ][..],
            &roots,
        ]
        .concat(),
    ));
    assert_eq!(label_of(&both, &paper), Some("in"));
    assert_eq!(both["policy"]["ignore_attacks_by"][0], "auto:compile");
    assert_ne!(both["policy"]["cid"], any["policy"]["cid"]);
    let paper_row = both["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["cid"] == paper.as_str())
        .unwrap();
    assert_eq!(paper_row["attackers_ignored"][0], auto.as_str());

    // The same policy flags apply to consistent.
    let c = json(ket(
        &home,
        &[
            "dag",
            "consistent",
            "--a",
            paper.as_str(),
            "--b",
            notice.as_str(),
            "--support",
            "any",
        ],
    ));
    assert_eq!(c["policy"]["support"], "any");
    assert_eq!(c["consistent"], false);
}

/// The CLI and the MCP tool give the same report for the same request.
#[test]
fn label_and_consistent_cli_mcp_parity() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let cited = node(&cas, "cited", vec![]);
    let other = node(&cas, "other", vec![]);
    let paper = node(
        &cas,
        "paper",
        vec![
            (cited.clone(), EdgeKind::Grounds),
            (other.clone(), EdgeKind::Grounds),
        ],
    );
    let notice = node(&cas, "retraction", vec![(cited.clone(), EdgeKind::Refutes)]);
    let mcp =
        |tool: &str, params: Value| ket_mcp::handle_tool_call(tool, &params, &cas, None).unwrap();

    let cases: Vec<(Vec<&str>, Value)> = vec![
        (
            vec!["dag", "label", paper.as_str(), notice.as_str()],
            obj!({"cids": [paper.as_str(), notice.as_str()]}),
        ),
        (
            vec![
                "dag",
                "label",
                paper.as_str(),
                notice.as_str(),
                "--support",
                "any",
                "--ignore-attacks-by",
                "nobody",
            ],
            obj!({"cids": [paper.as_str(), notice.as_str()], "support": "any", "ignore_attacks_by": ["nobody"]}),
        ),
        (vec!["dag", "label", "--all"], obj!({"all": true})),
    ];
    for (args, params) in cases {
        assert_eq!(
            json(ket(&home, &args)),
            mcp("ket_label", params),
            "{args:?}"
        );
    }
    let cli = json(ket(
        &home,
        &[
            "dag",
            "consistent",
            "--a",
            paper.as_str(),
            "--b",
            notice.as_str(),
            "--support",
            "any",
        ],
    ));
    let tool = mcp(
        "ket_consistent",
        obj!({"a": [paper.as_str()], "b": [notice.as_str()], "support": "any"}),
    );
    assert_eq!(cli, tool);
    assert_eq!(tool["consistent"], false);
    let under_any = mcp(
        "ket_label",
        obj!({"cids": [paper.as_str(), notice.as_str()], "support": "any"}),
    );
    assert_eq!(label_of(&under_any, &paper), Some("in"));
}

#[test]
fn label_tools_reject_bad_arguments() {
    let dir = tempfile::tempdir().unwrap();
    let cas = Store::init(&dir.path().join("cas")).unwrap();
    let cid = node(&cas, "a", vec![]);
    let c = cid.as_str();
    let invalid = [
        ("ket_label", obj!({})),
        ("ket_label", obj!([c])),
        ("ket_label", obj!({"cids": []})),
        ("ket_label", obj!({"cids": c})),
        ("ket_label", obj!({"cids": ["../x"]})),
        ("ket_label", obj!({"cids": [c], "all": true})),
        ("ket_label", obj!({"all": "true"})),
        ("ket_label", obj!({"cids": [c], "support": "some"})),
        ("ket_label", obj!({"cids": [c], "support": 1})),
        ("ket_label", obj!({"cids": [c], "ignore_attacks_by": "bot"})),
        ("ket_label", obj!({"cids": [c], "ignore_attacks_by": [1]})),
        ("ket_label", obj!({"cids": [c], "extra": true})),
        ("ket_consistent", obj!({"a": [c]})),
        ("ket_consistent", obj!({"a": [c], "b": []})),
        ("ket_consistent", obj!({"a": [c], "b": [c], "all": true})),
    ];
    for (tool, params) in invalid {
        assert!(
            matches!(
                ket_mcp::handle_tool_call(tool, &params, &cas, None),
                Err(ket_mcp::McpError::InvalidParams(_))
            ),
            "{tool} {params}"
        );
    }
    // A well-formed CID that is not in the store is an error, not a report.
    let absent = "0".repeat(64);
    for (tool, params) in [
        ("ket_label", obj!({"cids": [absent]})),
        ("ket_consistent", obj!({"a": [c], "b": [absent]})),
    ] {
        assert!(
            matches!(
                ket_mcp::handle_tool_call(tool, &params, &cas, None),
                Err(ket_mcp::McpError::Label(_))
            ),
            "{tool} {params}"
        );
    }
}

// --- `ket dag audit` (ket.audit/v1) against the same kind of fixture ---

fn node_by(cas: &Store, label: &str, agent: &str, parents: Vec<(Cid, EdgeKind)>) -> Cid {
    let content = cas.put(label.as_bytes()).unwrap();
    Dag::new(cas)
        .put_node(&DagNode::new_typed(
            NodeKind::Reasoning,
            parents,
            content,
            agent,
        ))
        .unwrap()
}

fn audit_node<'a>(report: &'a Value, cid: &Cid) -> &'a Value {
    report["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["cid"] == cid.as_str())
        .unwrap_or_else(|| panic!("{} not in the audit", cid.as_str()))
}

/// A receipt is bound to the node it names. A second wrapper node that reuses
/// the receipt and names another derivation of the same output in its `meta`
/// (reachable with a plain `ket put`) moves neither a pass nor a fail.
#[test]
fn audit_does_not_let_a_wrapper_repoint_a_receipt() {
    for verdict in ["pass", "fail"] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join(".ket");
        let cas = Store::init(&home.join("cas")).unwrap();
        let dag = Dag::new(&cas);
        let a1 = node_by(&cas, "same output", "claude", vec![]);
        let b1 = node_by(&cas, "same output", "codex", vec![]);
        assert_ne!(a1, b1);

        let recorded = json(ket(
            &home,
            &[
                "--json",
                "eval",
                "record",
                "--target",
                a1.as_str(),
                "--class",
                "mechanical",
                "--verifier",
                "cargo-test",
                "--verdict",
                verdict,
            ],
        ));
        let wrapper = Cid::from(recorded["node_cid"].as_str().unwrap());

        let mut forged = dag.get_node(&wrapper).unwrap();
        forged.agent = "mallory".into();
        for (key, value) in forged.meta.iter_mut() {
            if key == "target_node_cid" {
                *value = b1.as_str().to_string();
            }
        }
        let forged_path = dir.path().join("forged.json");
        std::fs::write(&forged_path, forged.to_bytes().unwrap()).unwrap();
        let put = json(ket(
            &home,
            &["--json", "put", forged_path.to_str().unwrap()],
        ));
        let forged_cid = put["cid"].as_str().unwrap();

        let cli = json(ket(&home, &["--json", "dag", "audit", "--all"]));
        let tool =
            ket_mcp::handle_tool_call("ket_dag_audit", &obj!({"all": true}), &cas, None).unwrap();
        assert_eq!(cli, tool, "{verdict}: CLI and MCP audits differ");

        let b = audit_node(&cli, &b1);
        assert_eq!(b["warrant"], "unverified", "{verdict}");
        assert_eq!(b["standing"], "in", "{verdict}");
        assert_eq!(b["promoted_failures"], obj!([]), "{verdict}");
        let flagged = b["evaluations"].as_array().unwrap();
        assert_eq!(flagged.len(), 1, "{verdict}");
        assert_eq!(flagged[0]["node_cid"], forged_cid);
        assert_eq!(flagged[0]["status"], "invalid");
        assert_eq!(flagged[0]["promoted"], false);

        let a = audit_node(&cli, &a1);
        let (warrant, standing) = match verdict {
            "pass" => ("verified_mechanical", "in"),
            _ => ("failed", "out"),
        };
        assert_eq!(a["warrant"], warrant);
        assert_eq!(a["standing"], standing);
        let fresh: Vec<&Value> = a["evaluations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["status"] == "fresh")
            .collect();
        assert_eq!(fresh.len(), 1);
        assert_eq!(fresh[0]["node_cid"], wrapper.as_str());

        // Asking about B1 alone gives the same answer.
        let closure = json(ket(&home, &["--json", "dag", "audit", b1.as_str()]));
        assert_eq!(audit_node(&closure, &b1)["warrant"], "unverified");
        assert_eq!(audit_node(&closure, &b1)["standing"], "in");
    }
}

/// With nothing promoted, the audit's `standing` is the labeller's label for
/// every node the audit lists, including nodes that rest on an evaluation
/// node and nodes refuted by one.
#[test]
fn audit_standing_agrees_with_label_when_evaluation_nodes_carry_edges() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join(".ket");
    let cas = Store::init(&home.join("cas")).unwrap();
    let dag = Dag::new(&cas);

    let target = node_by(&cas, "target", "claude", vec![]);
    let recorded = json(ket(
        &home,
        &[
            "--json",
            "eval",
            "record",
            "--target",
            target.as_str(),
            "--class",
            "model",
            "--verifier",
            "judge",
            "--verdict",
            "pass",
        ],
    ));
    let wrapper = Cid::from(recorded["node_cid"].as_str().unwrap());
    let derived = node_by(
        &cas,
        "built on the evaluation",
        "claude",
        vec![(wrapper.clone(), EdgeKind::Derives)],
    );

    // A node that calls itself an evaluation and carries a real `refutes` edge.
    let victim = node_by(&cas, "victim", "claude", vec![]);
    let mut crafted = DagNode::new_typed(
        NodeKind::Score,
        vec![(victim.clone(), EdgeKind::Refutes)],
        cas.put(b"not a receipt").unwrap(),
        "mallory",
    );
    crafted.meta = vec![("role".to_string(), "evaluation".to_string())];
    let crafted = dag.put_node(&crafted).unwrap();
    let cites = node_by(
        &cas,
        "cites the refuter",
        "claude",
        vec![(crafted.clone(), EdgeKind::Grounds)],
    );

    // The mechanical preset with promotion switched off.
    let mut policy = json(ket(&home, &["eval", "policy", "--preset", "mechanical"]));
    policy["promote_fail_to_attack"] = obj!([]);
    let policy_cid = cas.put(&serde_json::to_vec(&policy).unwrap()).unwrap();

    let views: Vec<(Vec<&str>, Value)> = vec![
        (vec!["--all"], obj!({"all": true})),
        (vec![derived.as_str()], obj!({"cids": [derived.as_str()]})),
        (
            vec![cites.as_str(), victim.as_str()],
            obj!({"cids": [cites.as_str(), victim.as_str()]}),
        ),
    ];
    for (view, params) in views {
        let mut label_args = vec!["dag", "label"];
        label_args.extend(&view);
        let labels = json(ket(&home, &label_args));

        let mut audit_args = vec!["--json", "dag", "audit", "--policy", policy_cid.as_str()];
        audit_args.extend(&view);
        let audit = json(ket(&home, &audit_args));

        let mut params = params;
        params["policy"] = obj!(policy_cid.as_str());
        let tool = ket_mcp::handle_tool_call("ket_dag_audit", &params, &cas, None).unwrap();
        assert_eq!(audit, tool, "{view:?}: CLI and MCP audits differ");

        assert_eq!(audit["policy"]["promote_fail_to_attack"], obj!([]));
        let listed = audit["nodes"].as_array().unwrap();
        assert!(!listed.is_empty());
        for n in listed {
            let cid = Cid::from(n["cid"].as_str().unwrap());
            assert_eq!(
                Some(n["standing"].as_str().unwrap()),
                label_of(&labels, &cid),
                "{view:?}: audit and label disagree on {}",
                cid.as_str()
            );
        }
        assert_eq!(audit["complete"], labels["complete"]);
        assert_eq!(audit["missing"], labels["missing"]);
    }

    let all = json(ket(
        &home,
        &[
            "--json",
            "dag",
            "audit",
            "--all",
            "--policy",
            policy_cid.as_str(),
        ],
    ));
    assert_eq!(audit_node(&all, &derived)["standing"], "in");
    assert_eq!(audit_node(&all, &victim)["standing"], "out");
    assert_eq!(audit_node(&all, &cites)["standing"], "in");
    // Evaluation nodes are labelled, not listed.
    assert_eq!(all["nodes"].as_array().unwrap().len(), 4);
}
