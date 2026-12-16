//! Epistemic content evaluation and read-time warrant policies.
//!
//! `label` computes **structural node agreement** (`in`, `out`, `contested`,
//! `unknown`) from support and attack edges. This module models the orthogonal
//! axis: **content evaluation** (`ket.evaluation/v1`), governed at read time by
//! a content-addressed [`WarrantPolicy`] (`ket.warrant-policy/v1`).
//!
//! Key invariants (see `docs/evaluation-contract.md`):
//! * Evaluation receipts are canonical CAS blobs wrapped in `kind=score` DAG
//!   nodes with `meta` containing `("role", "evaluation")`. They **never** emit
//!   structural `refutes` edges against their target, so storing noisy or
//!   unprivileged evaluations never pollutes `ket.labelling/v1`.
//! * Each receipt declares a [`VerifierClass`] (`mechanical`, `human`, `model`)
//!   making information/tooling privilege explicit. The class is self-declared
//!   by whoever records the receipt; nothing here authenticates it.
//! * A receipt is bound to the node named inside the receipt blob. The
//!   wrapper node's `meta` is an unauthenticated hint and cannot re-point it.
//! * Audit standing is computed over the same world the labeller uses,
//!   evaluation nodes included; with nothing promoted it equals
//!   `ket.labelling/v1` for every node the audit lists.
//! * A [`WarrantPolicy`] decides at read time which receipts are fresh, which
//!   classes confer warrant, and which fresh failures promote into virtual
//!   defeats in grounded labelling.
//! * Everything is computed from verified CAS bytes; no SQL index is consulted.

use std::collections::{BTreeMap, BTreeSet};

use ket_cas::Cid;
use serde::{Deserialize, Serialize};

use crate::label::{
    claim_label, ClaimLabel, Label, LabelCounts, LabelError, Labelling, Policy, PolicyRecord, World,
};
use crate::propagate::read_node;
use crate::{Dag, DagError, DagNode, EdgeKind, NodeKind};

pub const EVALUATION_SCHEMA: &str = "ket.evaluation/v1";
pub const WARRANT_POLICY_SCHEMA: &str = "ket.warrant-policy/v1";
pub const AUDIT_SCHEMA: &str = "ket.audit/v1";
pub const AUDIT_DIFF_SCHEMA: &str = "ket.audit-diff/v1";
pub const EVALUATION_ROLE: &str = "evaluation";

#[derive(Debug, thiserror::Error)]
pub enum EvalError {
    #[error("{0}")]
    Dag(#[from] DagError),
    #[error("{0}")]
    Label(#[from] LabelError),
    #[error("Invalid evaluation receipt: {0}")]
    InvalidEvaluation(String),
    #[error("Invalid warrant policy: {0}")]
    InvalidPolicy(String),
    #[error("Target node not found in CAS (or not a DAG node): {0}")]
    TargetNotFound(String),
    #[error("Target output CID mismatch: node has {actual}, evaluation claims {claimed}")]
    TargetOutputMismatch { claimed: String, actual: String },
    #[error("Referenced CAS blob not found: {0}")]
    MissingBlob(String),
}

/// Information/tooling privilege class of an evaluator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VerifierClass {
    /// Deterministic external oracle: compiler, tests, Lean, schema validator, replay.
    Mechanical,
    /// Attributed human audit or SME sign-off.
    Human,
    /// LLM judge, critique agent, or learned auto-scorer (non-privileged by default).
    Model,
}

impl VerifierClass {
    pub const ALL: [VerifierClass; 3] = [
        VerifierClass::Mechanical,
        VerifierClass::Human,
        VerifierClass::Model,
    ];

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.as_str() == s)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            VerifierClass::Mechanical => "mechanical",
            VerifierClass::Human => "human",
            VerifierClass::Model => "model",
        }
    }
}

impl std::fmt::Display for VerifierClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Outcome reported by an evaluator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Pass,
    Fail,
    Inconclusive,
}

impl Verdict {
    pub const ALL: [Verdict; 3] = [Verdict::Pass, Verdict::Fail, Verdict::Inconclusive];

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|v| v.as_str() == s)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Verdict::Pass => "pass",
            Verdict::Fail => "fail",
            Verdict::Inconclusive => "inconclusive",
        }
    }
}

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Optional target edge when an evaluation assesses whether a parent link
/// actually supports/entails the target node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetEdge {
    pub parent_cid: String,
    pub kind: EdgeKind,
}

/// Canonical `ket.evaluation/v1` receipt stored as a CAS blob.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evaluation {
    pub schema: String,
    pub schema_version: u32,
    pub target_node_cid: String,
    pub target_output_cid: String,
    pub target_edge: Option<TargetEdge>,
    pub verifier_class: VerifierClass,
    pub verifier_id: String,
    pub verifier_version_cid: Option<String>,
    pub context_cid: Option<String>,
    pub verdict: Verdict,
    pub evidence_cids: Vec<String>,
    pub calibration_cid: Option<String>,
    pub summary: String,
}

fn check_cid(label: &str, raw: &str) -> Result<(), EvalError> {
    if Cid::from(raw).is_well_formed() {
        Ok(())
    } else {
        Err(EvalError::InvalidEvaluation(format!(
            "{label} must be 64 lowercase hex characters: {raw}"
        )))
    }
}

impl Evaluation {
    /// Construct a new `ket.evaluation/v1` receipt with canonicalized `evidence_cids`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        target_node_cid: impl Into<String>,
        target_output_cid: impl Into<String>,
        verifier_class: VerifierClass,
        verifier_id: impl Into<String>,
        verdict: Verdict,
        evidence_cids: Vec<String>,
        summary: impl Into<String>,
    ) -> Self {
        let mut evidence = evidence_cids;
        evidence.sort();
        evidence.dedup();
        Evaluation {
            schema: EVALUATION_SCHEMA.to_string(),
            schema_version: 1,
            target_node_cid: target_node_cid.into(),
            target_output_cid: target_output_cid.into(),
            target_edge: None,
            verifier_class,
            verifier_id: verifier_id.into(),
            verifier_version_cid: None,
            context_cid: None,
            verdict,
            evidence_cids: evidence,
            calibration_cid: None,
            summary: summary.into(),
        }
    }

    /// Return a copy with `evidence_cids` sorted and deduplicated.
    pub fn canonicalized(&self) -> Self {
        let mut copy = self.clone();
        copy.evidence_cids.sort();
        copy.evidence_cids.dedup();
        copy
    }

    /// Validate schema constants, CID shapes, and required non-empty fields.
    pub fn validate(&self) -> Result<(), EvalError> {
        if self.schema != EVALUATION_SCHEMA {
            return Err(EvalError::InvalidEvaluation(format!(
                "expected schema {EVALUATION_SCHEMA}, got {}",
                self.schema
            )));
        }
        if self.schema_version != 1 {
            return Err(EvalError::InvalidEvaluation(format!(
                "expected schema_version 1, got {}",
                self.schema_version
            )));
        }
        check_cid("target_node_cid", &self.target_node_cid)?;
        check_cid("target_output_cid", &self.target_output_cid)?;
        if let Some(edge) = &self.target_edge {
            check_cid("target_edge.parent_cid", &edge.parent_cid)?;
        }
        if self.verifier_id.trim().is_empty() {
            return Err(EvalError::InvalidEvaluation(
                "verifier_id must not be empty".to_string(),
            ));
        }
        if let Some(cid) = &self.verifier_version_cid {
            check_cid("verifier_version_cid", cid)?;
        }
        if let Some(cid) = &self.context_cid {
            check_cid("context_cid", cid)?;
        }
        if let Some(cid) = &self.calibration_cid {
            check_cid("calibration_cid", cid)?;
        }
        for cid in &self.evidence_cids {
            check_cid("evidence_cids[]", cid)?;
        }
        Ok(())
    }

    /// Canonical compact JSON bytes (sorted/deduped evidence CIDs, fixed field order).
    pub fn to_bytes(&self) -> Result<Vec<u8>, EvalError> {
        self.validate()?;
        let canon = self.canonicalized();
        serde_json::to_vec(&canon)
            .map_err(|e| EvalError::InvalidEvaluation(format!("serialization failed: {e}")))
    }

    /// BLAKE3 CID of the canonical receipt bytes.
    pub fn cid(&self) -> Result<Cid, EvalError> {
        Ok(ket_cas::hash_bytes(&self.to_bytes()?))
    }

    /// Parse and validate a `ket.evaluation/v1` JSON blob.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, EvalError> {
        let eval: Evaluation = serde_json::from_slice(bytes)
            .map_err(|e| EvalError::InvalidEvaluation(format!("parse error: {e}")))?;
        eval.validate()?;
        Ok(eval)
    }
}

/// Return value from storing an evaluation receipt in CAS + DAG.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordedEvaluation {
    /// CID of the wrapper `DagNode` (`kind: score`, `role=evaluation`).
    pub node_cid: String,
    /// CID of the canonical `ket.evaluation/v1` JSON blob.
    pub eval_cid: String,
}

/// True when a DAG node is an evaluation wrapper (`meta` has `("role", "evaluation")`).
pub fn is_evaluation_node(node: &DagNode) -> bool {
    node.meta
        .iter()
        .any(|(k, v)| k == "role" && v == EVALUATION_ROLE)
}

/// Store a validated `ket.evaluation/v1` receipt in CAS and wrap it in a
/// non-attacking `DagNode` (`kind: score`, `role=evaluation`).
pub fn record_evaluation(
    dag: &Dag,
    eval: &Evaluation,
    agent: &str,
) -> Result<RecordedEvaluation, EvalError> {
    eval.validate()?;
    let canon = eval.canonicalized();

    // Verify target node exists and its output_cid matches.
    let target_cid = Cid::from(canon.target_node_cid.as_str());
    let target_node = read_node(dag, &target_cid)?
        .ok_or_else(|| EvalError::TargetNotFound(canon.target_node_cid.clone()))?;
    if target_node.output_cid.as_str() != canon.target_output_cid {
        return Err(EvalError::TargetOutputMismatch {
            claimed: canon.target_output_cid.clone(),
            actual: target_node.output_cid.as_str().to_string(),
        });
    }
    if let Some(edge) = &canon.target_edge {
        let has_edge = target_node
            .parent_links()
            .any(|(p, k)| p.as_str() == edge.parent_cid && k == edge.kind);
        if !has_edge {
            return Err(EvalError::InvalidEvaluation(format!(
                "target node {} has no ({}, {}) parent edge",
                canon.target_node_cid, edge.parent_cid, edge.kind
            )));
        }
    }

    // Verify all evidence blobs exist (and pass CAS integrity check), linking
    // DAG-node evidence as `grounds` parents.
    let mut parent_links: Vec<(Cid, EdgeKind)> = Vec::new();
    for ev in &canon.evidence_cids {
        let cid = Cid::from(ev.as_str());
        if !dag.cas.exists(&cid) {
            return Err(EvalError::MissingBlob(ev.clone()));
        }
        // Verify blob integrity on read; link as grounds parent if it is a DagNode.
        if read_node(dag, &cid)?.is_some() {
            parent_links.push((cid, EdgeKind::Grounds));
        }
    }

    // Verify calibration blob if referenced.
    if let Some(cal) = &canon.calibration_cid {
        let cid = Cid::from(cal.as_str());
        if !dag.cas.exists(&cid) {
            return Err(EvalError::MissingBlob(cal.clone()));
        }
        dag.cas.get(&cid).map_err(DagError::from)?;
    }

    let bytes = canon.to_bytes()?;
    let eval_cid = dag.cas.put(&bytes).map_err(DagError::from)?;

    let mut node = DagNode::new_typed(NodeKind::Score, parent_links, eval_cid.clone(), agent);
    node.meta = vec![
        ("role".to_string(), EVALUATION_ROLE.to_string()),
        ("target_node_cid".to_string(), canon.target_node_cid.clone()),
        ("verdict".to_string(), canon.verdict.as_str().to_string()),
        (
            "verifier_class".to_string(),
            canon.verifier_class.as_str().to_string(),
        ),
        ("verifier_id".to_string(), canon.verifier_id.clone()),
    ];
    let node_cid = dag.put_node(&node)?;

    Ok(RecordedEvaluation {
        node_cid: node_cid.as_str().to_string(),
        eval_cid: eval_cid.as_str().to_string(),
    })
}

/// Read-time policy governing freshness, warrant classes, and failure promotion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarrantPolicy {
    pub label_policy: Policy,
    pub required_context_cid: Option<String>,
    pub trusted_warrant_classes: BTreeSet<VerifierClass>,
    pub promote_fail_to_attack: BTreeSet<VerifierClass>,
    pub require_calibration_for: BTreeSet<VerifierClass>,
    pub ignore_verifiers: BTreeSet<String>,
}

impl Default for WarrantPolicy {
    fn default() -> Self {
        Self::default_mechanical()
    }
}

impl WarrantPolicy {
    /// Default strict policy: trust mechanical & human checks, promote only
    /// mechanical failures to structural defeats, require calibration for model judges.
    pub fn default_mechanical() -> Self {
        WarrantPolicy {
            label_policy: Policy::default(),
            required_context_cid: None,
            trusted_warrant_classes: BTreeSet::from([
                VerifierClass::Mechanical,
                VerifierClass::Human,
            ]),
            promote_fail_to_attack: BTreeSet::from([VerifierClass::Mechanical]),
            require_calibration_for: BTreeSet::from([VerifierClass::Model]),
            ignore_verifiers: BTreeSet::new(),
        }
    }

    /// Permissive comparison preset: trust model verifiers without calibration
    /// and allow model failures to promote to structural attacks.
    pub fn model_consensus() -> Self {
        WarrantPolicy {
            label_policy: Policy::default(),
            required_context_cid: None,
            trusted_warrant_classes: BTreeSet::from([
                VerifierClass::Mechanical,
                VerifierClass::Human,
                VerifierClass::Model,
            ]),
            promote_fail_to_attack: BTreeSet::from([
                VerifierClass::Mechanical,
                VerifierClass::Model,
            ]),
            require_calibration_for: BTreeSet::new(),
            ignore_verifiers: BTreeSet::new(),
        }
    }

    pub fn validate(&self) -> Result<(), EvalError> {
        if let Some(cid) = &self.required_context_cid {
            if !Cid::from(cid.as_str()).is_well_formed() {
                return Err(EvalError::InvalidPolicy(format!(
                    "required_context_cid must be 64 lowercase hex characters: {cid}"
                )));
            }
        }
        Ok(())
    }

    /// Canonical compact JSON bytes.
    pub fn to_bytes(&self) -> Result<Vec<u8>, EvalError> {
        self.validate()?;
        let wire = WarrantPolicyWire::from(self);
        serde_json::to_vec(&wire)
            .map_err(|e| EvalError::InvalidPolicy(format!("serialization failed: {e}")))
    }

    /// BLAKE3 CID of canonical policy bytes.
    pub fn cid(&self) -> Result<Cid, EvalError> {
        Ok(ket_cas::hash_bytes(&self.to_bytes()?))
    }

    /// Parse a `ket.warrant-policy/v1` JSON document.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, EvalError> {
        let wire: WarrantPolicyWire = serde_json::from_slice(bytes)
            .map_err(|e| EvalError::InvalidPolicy(format!("parse error: {e}")))?;
        if wire.schema != WARRANT_POLICY_SCHEMA {
            return Err(EvalError::InvalidPolicy(format!(
                "expected schema {WARRANT_POLICY_SCHEMA}, got {}",
                wire.schema
            )));
        }
        if wire.schema_version != 1 {
            return Err(EvalError::InvalidPolicy(format!(
                "expected schema_version 1, got {}",
                wire.schema_version
            )));
        }
        let policy = WarrantPolicy {
            label_policy: wire.label_policy,
            required_context_cid: wire.required_context_cid,
            trusted_warrant_classes: wire.trusted_warrant_classes,
            promote_fail_to_attack: wire.promote_fail_to_attack,
            require_calibration_for: wire.require_calibration_for,
            ignore_verifiers: wire.ignore_verifiers,
        };
        policy.validate()?;
        Ok(policy)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WarrantPolicyWire {
    schema: String,
    schema_version: u32,
    label_policy: Policy,
    required_context_cid: Option<String>,
    trusted_warrant_classes: BTreeSet<VerifierClass>,
    promote_fail_to_attack: BTreeSet<VerifierClass>,
    require_calibration_for: BTreeSet<VerifierClass>,
    ignore_verifiers: BTreeSet<String>,
}

impl From<&WarrantPolicy> for WarrantPolicyWire {
    fn from(p: &WarrantPolicy) -> Self {
        WarrantPolicyWire {
            schema: WARRANT_POLICY_SCHEMA.to_string(),
            schema_version: 1,
            label_policy: p.label_policy.clone(),
            required_context_cid: p.required_context_cid.clone(),
            trusted_warrant_classes: p.trusted_warrant_classes.clone(),
            promote_fail_to_attack: p.promote_fail_to_attack.clone(),
            require_calibration_for: p.require_calibration_for.clone(),
            ignore_verifiers: p.ignore_verifiers.clone(),
        }
    }
}

/// Embedded policy metadata in audit reports.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WarrantPolicyRecord {
    pub cid: String,
    pub schema: String,
    pub schema_version: u32,
    pub label_policy: PolicyRecordView,
    pub required_context_cid: Option<String>,
    pub trusted_warrant_classes: Vec<VerifierClass>,
    pub promote_fail_to_attack: Vec<VerifierClass>,
    pub require_calibration_for: Vec<VerifierClass>,
    pub ignore_verifiers: Vec<String>,
}

/// Serializable mirror of `PolicyRecord` that also supports deserialization.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PolicyRecordView {
    pub cid: String,
    pub schema: String,
    pub support: crate::label::SupportRule,
    pub ignore_attacks_by: Vec<String>,
}

impl From<&Policy> for PolicyRecordView {
    fn from(p: &Policy) -> Self {
        let r = PolicyRecord::from(p);
        PolicyRecordView {
            cid: r.cid,
            schema: r.schema.to_string(),
            support: r.support,
            ignore_attacks_by: r.ignore_attacks_by,
        }
    }
}

impl WarrantPolicyRecord {
    pub fn from_policy(p: &WarrantPolicy) -> Result<Self, EvalError> {
        Ok(WarrantPolicyRecord {
            cid: p.cid()?.as_str().to_string(),
            schema: WARRANT_POLICY_SCHEMA.to_string(),
            schema_version: 1,
            label_policy: PolicyRecordView::from(&p.label_policy),
            required_context_cid: p.required_context_cid.clone(),
            trusted_warrant_classes: p.trusted_warrant_classes.iter().copied().collect(),
            promote_fail_to_attack: p.promote_fail_to_attack.iter().copied().collect(),
            require_calibration_for: p.require_calibration_for.iter().copied().collect(),
            ignore_verifiers: p.ignore_verifiers.iter().cloned().collect(),
        })
    }
}

/// Qualification status of one evaluation receipt under a [`WarrantPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReceiptStatus {
    Fresh,
    Stale,
    Uncalibrated,
    Ignored,
    Invalid,
}

/// Derived epistemic warrant status of one node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Warrant {
    VerifiedMechanical,
    VerifiedHuman,
    ModelOnly,
    Failed,
    Stale,
    Unverified,
}

impl Warrant {
    pub fn is_verified(&self) -> bool {
        matches!(self, Warrant::VerifiedMechanical | Warrant::VerifiedHuman)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Warrant::VerifiedMechanical => "verified_mechanical",
            Warrant::VerifiedHuman => "verified_human",
            Warrant::ModelOnly => "model_only",
            Warrant::Failed => "failed",
            Warrant::Stale => "stale",
            Warrant::Unverified => "unverified",
        }
    }
}

impl std::fmt::Display for Warrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Per-receipt diagnostic entry attached to a [`NodeAudit`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EvaluationEntry {
    pub node_cid: String,
    pub eval_cid: String,
    pub verifier_class: VerifierClass,
    pub verifier_id: String,
    pub verdict: Verdict,
    pub status: ReceiptStatus,
    pub target_edge: Option<TargetEdge>,
    pub context_cid: Option<String>,
    pub promoted: bool,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Two-axis status for one subject DAG node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeAudit {
    pub cid: String,
    pub output_cid: String,
    pub kind: NodeKind,
    pub agent: String,
    pub meta: Vec<(String, String)>,
    pub standing: Label,
    pub warrant: Warrant,
    pub support_total: usize,
    pub support_out: Vec<String>,
    pub support_missing: Vec<String>,
    pub attackers: Vec<String>,
    pub attackers_in: Vec<String>,
    pub attackers_ignored: Vec<String>,
    /// Evaluation node CIDs whose `fail` promoted to a virtual attack under policy.
    pub promoted_failures: Vec<String>,
    pub unsettled: Vec<String>,
    pub evaluations: Vec<EvaluationEntry>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct WarrantCounts {
    pub verified_mechanical: usize,
    pub verified_human: usize,
    pub model_only: usize,
    pub failed: usize,
    pub stale: usize,
    pub unverified: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditCounts {
    pub standing: LabelCountsView,
    pub warrant: WarrantCounts,
    /// `standing == in` and `warrant` is `verified_mechanical` or `verified_human`.
    pub standing_verified: usize,
    /// `standing == in` and `warrant == model_only`.
    pub standing_model_only: usize,
    /// `standing == in` and `warrant` is `unverified`, `stale`, or `failed`.
    pub standing_unverified: usize,
    /// `standing == out`.
    pub invalidated: usize,
    /// `standing == contested`.
    pub contested: usize,
    /// `standing == unknown`.
    pub unknown: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LabelCountsView {
    #[serde(rename = "in")]
    pub in_: usize,
    pub out: usize,
    pub contested: usize,
    pub unknown: usize,
}

impl From<&LabelCounts> for LabelCountsView {
    fn from(c: &LabelCounts) -> Self {
        LabelCountsView {
            in_: c.in_,
            out: c.out,
            contested: c.contested,
            unknown: c.unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClaimLabelView {
    pub output_cid: String,
    pub label: Label,
    pub nodes: Vec<String>,
}

impl From<ClaimLabel> for ClaimLabelView {
    fn from(c: ClaimLabel) -> Self {
        ClaimLabelView {
            output_cid: c.output_cid,
            label: c.label,
            nodes: c.nodes,
        }
    }
}

/// Complete `ket.audit/v1` two-axis report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditReport {
    pub schema: String,
    pub schema_version: u32,
    pub scope: String,
    pub roots: Vec<String>,
    pub policy: WarrantPolicyRecord,
    pub complete: bool,
    pub counts: AuditCounts,
    pub missing: Vec<String>,
    pub nodes: Vec<NodeAudit>,
    pub convergent_claims: Vec<ClaimLabelView>,
}

impl AuditReport {
    pub fn node(&self, cid: &str) -> Option<&NodeAudit> {
        self.nodes.iter().find(|n| n.cid == cid)
    }
}

/// One node whose `(standing, warrant)` changed between two policies.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditChange {
    pub cid: String,
    pub output_cid: String,
    pub before_standing: Option<Label>,
    pub after_standing: Option<Label>,
    pub before_warrant: Option<Warrant>,
    pub after_warrant: Option<Warrant>,
}

/// Policy-replay diff (`ket.audit-diff/v1`) comparing two [`AuditReport`]s.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditDiff {
    pub schema: String,
    pub schema_version: u32,
    pub policy_a: WarrantPolicyRecord,
    pub policy_b: WarrantPolicyRecord,
    pub total_compared: usize,
    pub changed_count: usize,
    pub changes: Vec<AuditChange>,
}

/// Compare two audit reports (typically the same graph under two policies).
pub fn diff_audits(a: &AuditReport, b: &AuditReport) -> AuditDiff {
    let map_a: BTreeMap<&str, &NodeAudit> = a.nodes.iter().map(|n| (n.cid.as_str(), n)).collect();
    let map_b: BTreeMap<&str, &NodeAudit> = b.nodes.iter().map(|n| (n.cid.as_str(), n)).collect();
    let all_cids: BTreeSet<&str> = map_a.keys().chain(map_b.keys()).copied().collect();

    let mut changes = Vec::new();
    for cid in &all_cids {
        let na = map_a.get(cid).copied();
        let nb = map_b.get(cid).copied();
        let sa = na.map(|n| n.standing);
        let sb = nb.map(|n| n.standing);
        let wa = na.map(|n| n.warrant);
        let wb = nb.map(|n| n.warrant);
        if sa != sb || wa != wb {
            let output_cid = nb.or(na).map(|n| n.output_cid.clone()).unwrap_or_default();
            changes.push(AuditChange {
                cid: (*cid).to_string(),
                output_cid,
                before_standing: sa,
                after_standing: sb,
                before_warrant: wa,
                after_warrant: wb,
            });
        }
    }

    AuditDiff {
        schema: AUDIT_DIFF_SCHEMA.to_string(),
        schema_version: 1,
        policy_a: a.policy.clone(),
        policy_b: b.policy.clone(),
        total_compared: all_cids.len(),
        changed_count: changes.len(),
        changes,
    }
}

/// Audit a root closure under a [`WarrantPolicy`].
///
/// Standing is computed over the same world `label::label` uses for these
/// roots: the roots and all their ancestors, evaluation nodes included.
/// Evaluation nodes are labelled but not listed as subjects unless passed
/// explicitly in `roots`. Receipts targeting a listed node are discovered
/// from the whole store.
pub fn audit(dag: &Dag, roots: &[Cid], policy: &WarrantPolicy) -> Result<AuditReport, EvalError> {
    policy.validate()?;
    let world = World::closure(dag, roots)?;
    let explicit_roots: BTreeSet<String> = roots.iter().map(|c| c.as_str().to_string()).collect();
    let all_nodes = World::all(dag)?;
    let hidden: BTreeSet<String> = world
        .nodes()
        .iter()
        .filter(|(cid, node)| is_evaluation_node(node) && !explicit_roots.contains(*cid))
        .map(|(cid, _)| cid.clone())
        .collect();
    build_audit(dag, &world, &hidden, &all_nodes, "closure", roots, policy)
}

/// Audit every non-evaluation DAG node in the store under a [`WarrantPolicy`].
///
/// Standing is computed over the same world `label::label_store` uses: every
/// DAG node, evaluation nodes included. Evaluation nodes are labelled but not
/// listed as subjects.
pub fn audit_store(dag: &Dag, policy: &WarrantPolicy) -> Result<AuditReport, EvalError> {
    policy.validate()?;
    let all_nodes = World::all(dag)?;
    let hidden: BTreeSet<String> = all_nodes
        .nodes()
        .iter()
        .filter(|(_, node)| is_evaluation_node(node))
        .map(|(cid, _)| cid.clone())
        .collect();
    build_audit(dag, &all_nodes, &hidden, &all_nodes, "store", &[], policy)
}

/// A node of the labelled world that the report lists (not `hidden`).
fn subject_node<'a>(world: &'a World, hidden: &BTreeSet<String>, cid: &str) -> Option<&'a DagNode> {
    if hidden.contains(cid) {
        None
    } else {
        world.nodes().get(cid)
    }
}

/// A receipt that confers nothing, reported with the reason.
fn invalid_entry(
    eval_node_cid: &str,
    eval_node: &DagNode,
    eval: Option<&Evaluation>,
    reason: String,
) -> EvaluationEntry {
    EvaluationEntry {
        node_cid: eval_node_cid.to_string(),
        eval_cid: eval_node.output_cid.as_str().to_string(),
        verifier_class: eval.map_or(VerifierClass::Model, |e| e.verifier_class),
        verifier_id: eval.map_or_else(|| "unknown".to_string(), |e| e.verifier_id.clone()),
        verdict: eval.map_or(Verdict::Inconclusive, |e| e.verdict),
        status: ReceiptStatus::Invalid,
        target_edge: eval.and_then(|e| e.target_edge.clone()),
        context_cid: eval.and_then(|e| e.context_cid.clone()),
        promoted: false,
        summary: eval.map_or_else(String::new, |e| e.summary.clone()),
        reason: Some(reason),
    }
}

/// Resolve one evaluation wrapper node to the listed nodes it is reported
/// against, with its qualification under `policy`.
///
/// The receipt blob is the only authority for what was evaluated: the target
/// is the `target_node_cid` *inside the receipt*. The wrapper's
/// `meta.target_node_cid` is an unauthenticated hint that anyone able to put a
/// node can write, so it can never re-point a receipt:
///
/// * every meta hint agrees with the receipt (or there is none): the receipt
///   is qualified against the node the receipt names.
/// * any meta hint names a different node: the wrapper is `invalid`. It
///   confers no warrant and promotes no attack on any node, and is listed as
///   `invalid` on the receipt's target and on each node the meta names, where
///   those are listed subjects.
/// * the receipt blob is absent or does not parse: there is nothing to bind;
///   the wrapper is listed as `invalid` on each node its meta names.
fn bind_receipt(
    dag: &Dag,
    eval_node_cid: &str,
    eval_node: &DagNode,
    world: &World,
    hidden: &BTreeSet<String>,
    policy: &WarrantPolicy,
) -> Result<Vec<(String, EvaluationEntry)>, EvalError> {
    let meta_targets: BTreeSet<&str> = eval_node
        .meta
        .iter()
        .filter(|(k, _)| k == "target_node_cid")
        .map(|(_, v)| v.as_str())
        .collect();
    let invalid_on = |targets: BTreeSet<&str>, eval: Option<&Evaluation>, reason: String| {
        targets
            .into_iter()
            .filter(|t| subject_node(world, hidden, t).is_some())
            .map(|t| {
                let entry = invalid_entry(eval_node_cid, eval_node, eval, reason.clone());
                (t.to_string(), entry)
            })
            .collect::<Vec<_>>()
    };

    let parsed = if dag.cas.exists(&eval_node.output_cid) {
        // A present but corrupt blob is a storage error, not an invalid receipt.
        let raw = dag.cas.get(&eval_node.output_cid).map_err(DagError::from)?;
        Evaluation::from_bytes(&raw).map_err(|e| e.to_string())
    } else {
        Err(format!(
            "receipt blob missing from CAS: {}",
            eval_node.output_cid.as_str()
        ))
    };
    let eval = match parsed {
        Ok(eval) => eval,
        Err(reason) => return Ok(invalid_on(meta_targets, None, reason)),
    };

    if meta_targets.iter().any(|m| *m != eval.target_node_cid) {
        let reason = format!(
            "wrapper meta target_node_cid does not match receipt target_node_cid {}",
            eval.target_node_cid
        );
        let mut targets = meta_targets;
        targets.insert(eval.target_node_cid.as_str());
        return Ok(invalid_on(targets, Some(&eval), reason));
    }

    let Some(target_node) = subject_node(world, hidden, &eval.target_node_cid) else {
        return Ok(Vec::new());
    };
    let target_cid = eval.target_node_cid.clone();
    let entry = qualify_receipt(dag, eval_node_cid, eval_node, eval, target_node, policy)?;
    Ok(vec![(target_cid, entry)])
}

/// Qualify a parsed receipt against the node it names (`target_node` is the
/// node whose CID is `eval.target_node_cid`).
fn qualify_receipt(
    dag: &Dag,
    eval_node_cid: &str,
    eval_node: &DagNode,
    eval: Evaluation,
    target_node: &DagNode,
    policy: &WarrantPolicy,
) -> Result<EvaluationEntry, EvalError> {
    let mut invalid_reason: Option<String> = None;
    if eval.target_output_cid != target_node.output_cid.as_str() {
        invalid_reason = Some(format!(
            "target_output_cid mismatch (receipt {}, node {})",
            eval.target_output_cid,
            target_node.output_cid.as_str()
        ));
    }
    if invalid_reason.is_none() {
        if let Some(edge) = &eval.target_edge {
            let has_edge = target_node
                .parent_links()
                .any(|(p, k)| p.as_str() == edge.parent_cid && k == edge.kind);
            if !has_edge {
                invalid_reason = Some(format!(
                    "target edge ({}, {}) not present on target node",
                    edge.parent_cid, edge.kind
                ));
            }
        }
    }
    if invalid_reason.is_none() {
        for ev_cid in &eval.evidence_cids {
            let cid = Cid::from(ev_cid.as_str());
            if !dag.cas.exists(&cid) {
                invalid_reason = Some(format!("evidence blob missing from CAS: {ev_cid}"));
                break;
            }
            // Verify CAS integrity of referenced evidence; corruption is a hard error.
            dag.cas.get(&cid).map_err(DagError::from)?;
        }
    }

    let (status, reason) = if let Some(msg) = invalid_reason {
        (ReceiptStatus::Invalid, Some(msg))
    } else if policy.ignore_verifiers.contains(&eval.verifier_id) {
        (
            ReceiptStatus::Ignored,
            Some(format!("verifier {} ignored by policy", eval.verifier_id)),
        )
    } else if let Some(stale) = check_stale(&eval, policy) {
        (ReceiptStatus::Stale, Some(stale))
    } else if policy
        .require_calibration_for
        .contains(&eval.verifier_class)
    {
        match &eval.calibration_cid {
            None => (
                ReceiptStatus::Uncalibrated,
                Some(format!(
                    "verifier class {} requires calibration_cid",
                    eval.verifier_class
                )),
            ),
            Some(cal) => {
                let cid = Cid::from(cal.as_str());
                if !dag.cas.exists(&cid) {
                    (
                        ReceiptStatus::Uncalibrated,
                        Some(format!("calibration blob missing from CAS: {cal}")),
                    )
                } else {
                    dag.cas.get(&cid).map_err(DagError::from)?;
                    (ReceiptStatus::Fresh, None)
                }
            }
        }
    } else {
        (ReceiptStatus::Fresh, None)
    };

    let promoted = eval.target_edge.is_none()
        && status == ReceiptStatus::Fresh
        && eval.verdict == Verdict::Fail
        && policy.promote_fail_to_attack.contains(&eval.verifier_class);

    Ok(EvaluationEntry {
        node_cid: eval_node_cid.to_string(),
        eval_cid: eval_node.output_cid.as_str().to_string(),
        verifier_class: eval.verifier_class,
        verifier_id: eval.verifier_id,
        verdict: eval.verdict,
        status,
        target_edge: eval.target_edge,
        context_cid: eval.context_cid,
        promoted,
        summary: eval.summary,
        reason,
    })
}

fn check_stale(eval: &Evaluation, policy: &WarrantPolicy) -> Option<String> {
    if let Some(req) = &policy.required_context_cid {
        if eval.context_cid.as_deref() != Some(req.as_str()) {
            return Some(format!(
                "context_cid {:?} does not match required_context_cid {req}",
                eval.context_cid
            ));
        }
    }
    None
}

fn derive_warrant(entries: &[EvaluationEntry], policy: &WarrantPolicy) -> Warrant {
    let node_entries: Vec<&EvaluationEntry> =
        entries.iter().filter(|e| e.target_edge.is_none()).collect();

    let has_trusted_fresh_fail = node_entries.iter().any(|e| {
        e.status == ReceiptStatus::Fresh
            && e.verdict == Verdict::Fail
            && policy.trusted_warrant_classes.contains(&e.verifier_class)
    });
    if has_trusted_fresh_fail {
        return Warrant::Failed;
    }

    let has_mech_pass = policy
        .trusted_warrant_classes
        .contains(&VerifierClass::Mechanical)
        && node_entries.iter().any(|e| {
            e.status == ReceiptStatus::Fresh
                && e.verdict == Verdict::Pass
                && e.verifier_class == VerifierClass::Mechanical
        });
    if has_mech_pass {
        return Warrant::VerifiedMechanical;
    }

    let has_human_pass = policy
        .trusted_warrant_classes
        .contains(&VerifierClass::Human)
        && node_entries.iter().any(|e| {
            e.status == ReceiptStatus::Fresh
                && e.verdict == Verdict::Pass
                && e.verifier_class == VerifierClass::Human
        });
    if has_human_pass {
        return Warrant::VerifiedHuman;
    }

    let has_model_signal = node_entries.iter().any(|e| {
        e.verifier_class == VerifierClass::Model
            && matches!(e.status, ReceiptStatus::Fresh | ReceiptStatus::Uncalibrated)
            && matches!(e.verdict, Verdict::Pass | Verdict::Fail)
    });
    if has_model_signal {
        return Warrant::ModelOnly;
    }

    let has_stale = node_entries
        .iter()
        .any(|e| e.status == ReceiptStatus::Stale);
    if has_stale {
        return Warrant::Stale;
    }

    Warrant::Unverified
}

/// `world` is the set of nodes that is labelled (the same world the labeller
/// uses for this scope). `hidden` are the nodes of `world` that are labelled
/// but not listed as subjects. `all_nodes` is where receipts are discovered.
fn build_audit(
    dag: &Dag,
    world: &World,
    hidden: &BTreeSet<String>,
    all_nodes: &World,
    scope: &str,
    roots: &[Cid],
    policy: &WarrantPolicy,
) -> Result<AuditReport, EvalError> {
    let mut receipts_by_target: BTreeMap<String, Vec<EvaluationEntry>> = BTreeMap::new();
    let mut virtual_attackers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (eval_cid, eval_node) in all_nodes.nodes() {
        if !is_evaluation_node(eval_node) {
            continue;
        }
        for (target_cid, entry) in bind_receipt(dag, eval_cid, eval_node, world, hidden, policy)? {
            if entry.promoted {
                virtual_attackers
                    .entry(target_cid.clone())
                    .or_default()
                    .insert(eval_cid.clone());
            }
            receipts_by_target
                .entry(target_cid)
                .or_default()
                .push(entry);
        }
    }

    // Label the whole world, evaluation nodes included, exactly as
    // `ket.labelling/v1` does; only the virtual attackers differ. Stripping
    // evaluation nodes first would change the support and attack edges the
    // labeller sees and let the two disagree.
    let labelling =
        Labelling::of_with_virtual_attacks(world, &policy.label_policy, &virtual_attackers);

    let mut counts = AuditCounts::default();
    let mut missing: BTreeSet<String> = BTreeSet::new();
    let mut by_output: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut nodes = Vec::with_capacity(world.len() - hidden.len());

    for (cid, node) in world.nodes() {
        let nl = labelling.node_label(cid, node);
        // `missing` / `complete` cover the whole labelled world, as in the
        // labeller: a gap under an unlisted evaluation node can still make a
        // listed node `unknown`.
        missing.extend(nl.support_missing.iter().cloned());
        if hidden.contains(cid) {
            continue;
        }
        by_output
            .entry(node.output_cid.as_str())
            .or_default()
            .push(cid);

        let evaluations = receipts_by_target.remove(cid).unwrap_or_default();
        let warrant = derive_warrant(&evaluations, policy);
        let promoted_failures: Vec<String> = virtual_attackers
            .get(cid)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();

        match nl.label {
            Label::In => counts.standing.in_ += 1,
            Label::Out => counts.standing.out += 1,
            Label::Contested => counts.standing.contested += 1,
            Label::Unknown => counts.standing.unknown += 1,
        }
        match warrant {
            Warrant::VerifiedMechanical => counts.warrant.verified_mechanical += 1,
            Warrant::VerifiedHuman => counts.warrant.verified_human += 1,
            Warrant::ModelOnly => counts.warrant.model_only += 1,
            Warrant::Failed => counts.warrant.failed += 1,
            Warrant::Stale => counts.warrant.stale += 1,
            Warrant::Unverified => counts.warrant.unverified += 1,
        }
        match nl.label {
            Label::In => {
                if warrant.is_verified() {
                    counts.standing_verified += 1;
                } else if warrant == Warrant::ModelOnly {
                    counts.standing_model_only += 1;
                } else {
                    counts.standing_unverified += 1;
                }
            }
            Label::Out => counts.invalidated += 1,
            Label::Contested => counts.contested += 1,
            Label::Unknown => counts.unknown += 1,
        }

        nodes.push(NodeAudit {
            cid: cid.clone(),
            output_cid: nl.output_cid,
            kind: node.kind.clone(),
            agent: node.agent.clone(),
            meta: node.meta.clone(),
            standing: nl.label,
            warrant,
            support_total: nl.support_total,
            support_out: nl.support_out,
            support_missing: nl.support_missing,
            attackers: nl.attackers,
            attackers_in: nl.attackers_in,
            attackers_ignored: nl.attackers_ignored,
            promoted_failures,
            unsettled: nl.unsettled,
            evaluations,
        });
    }

    let convergent_claims = by_output
        .into_iter()
        .filter(|(_, cids)| cids.len() > 1)
        .map(|(output, cids)| ClaimLabelView {
            output_cid: output.to_string(),
            label: claim_label(
                cids.iter()
                    .map(|c| labelling.label_str(c).expect("subject node labelled")),
            ),
            nodes: cids.iter().map(|c| c.to_string()).collect(),
        })
        .collect();

    let mut roots: Vec<String> = roots.iter().map(|c| c.as_str().to_string()).collect();
    roots.sort();
    roots.dedup();

    Ok(AuditReport {
        schema: AUDIT_SCHEMA.to_string(),
        schema_version: 1,
        scope: scope.to_string(),
        roots,
        policy: WarrantPolicyRecord::from_policy(policy)?,
        complete: missing.is_empty(),
        counts,
        missing: missing.into_iter().collect(),
        nodes,
        convergent_claims,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ket_cas::Store as CasStore;
    use std::path::PathBuf;

    fn temp_store(name: &str) -> (PathBuf, CasStore) {
        let dir = std::env::temp_dir().join(format!("ket_eval_test_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cas = CasStore::init(&dir).unwrap();
        (dir, cas)
    }

    fn make_node(
        dag: &Dag,
        content: &[u8],
        parents: Vec<(Cid, EdgeKind)>,
        agent: &str,
    ) -> (Cid, Cid) {
        let out = dag.cas.put(content).unwrap();
        let node = DagNode::new_typed(NodeKind::Reasoning, parents, out.clone(), agent);
        let cid = dag.put_node(&node).unwrap();
        (cid, out)
    }

    #[test]
    fn model_failure_does_not_pollute_grounded_labelling_under_default_policy() {
        let (dir, cas) = temp_store("model_no_pollute");
        let dag = Dag::new(&cas);

        let (a, a_out) = make_node(&dag, b"claim A", vec![], "claude");
        let (b, _b_out) = make_node(
            &dag,
            b"claim B",
            vec![(a.clone(), EdgeKind::Grounds)],
            "codex",
        );

        let ev_blob = cas.put(b"llm critique: looks shaky").unwrap();
        let eval = Evaluation::new(
            a.as_str(),
            a_out.as_str(),
            VerifierClass::Model,
            "llm-judge:v1",
            Verdict::Fail,
            vec![ev_blob.as_str().to_string()],
            "uncalibrated model critique",
        );
        record_evaluation(&dag, &eval, "llm-judge").unwrap();

        // ket.labelling/v1 is completely unaffected.
        let lbl = crate::label::label(&dag, std::slice::from_ref(&b), &Policy::default()).unwrap();
        assert_eq!(lbl.label_of(&a), Some(Label::In));
        assert_eq!(lbl.label_of(&b), Some(Label::In));

        // Under default mechanical policy, A stays `in` with warrant `model_only`.
        let report = audit(
            &dag,
            std::slice::from_ref(&b),
            &WarrantPolicy::default_mechanical(),
        )
        .unwrap();
        assert_eq!(report.node(a.as_str()).unwrap().standing, Label::In);
        assert_eq!(report.node(a.as_str()).unwrap().warrant, Warrant::ModelOnly);
        assert_eq!(report.node(b.as_str()).unwrap().standing, Label::In);
        assert_eq!(
            report.node(b.as_str()).unwrap().warrant,
            Warrant::Unverified
        );
        assert_eq!(report.counts.standing_model_only, 1);
        assert_eq!(report.counts.standing_unverified, 1);

        // Under model_consensus policy, the same stored graph promotes the model fail!
        let report_mc = audit(
            &dag,
            std::slice::from_ref(&b),
            &WarrantPolicy::model_consensus(),
        )
        .unwrap();
        assert_eq!(report_mc.node(a.as_str()).unwrap().standing, Label::Out);
        assert_eq!(report_mc.node(a.as_str()).unwrap().warrant, Warrant::Failed);
        assert_eq!(report_mc.node(b.as_str()).unwrap().standing, Label::Out);

        let diff = diff_audits(&report, &report_mc);
        assert_eq!(diff.changed_count, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn promoted_mechanical_fail_cascades_out_and_reinstates_attacked_node() {
        let (dir, cas) = temp_store("mech_cascade_reinstate");
        let dag = Dag::new(&cas);

        let (base, base_out) = make_node(&dag, b"spec", vec![], "human");
        let (attacker, attacker_out) = make_node(
            &dag,
            b"bad critique",
            vec![(base.clone(), EdgeKind::Refutes)],
            "codex",
        );
        let (downstream, _) = make_node(
            &dag,
            b"derived from bad critique",
            vec![(attacker.clone(), EdgeKind::Derives)],
            "codex",
        );

        // Without evaluation, attacker defeats base.
        let before = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        assert_eq!(before.node(base.as_str()).unwrap().standing, Label::Out);
        assert_eq!(before.node(attacker.as_str()).unwrap().standing, Label::In);
        assert_eq!(
            before.node(downstream.as_str()).unwrap().standing,
            Label::In
        );

        // Mechanical test fails on attacker -> attacker becomes out, downstream becomes out,
        // and base is reinstated to in!
        let log_cid = cas.put(b"pytest failed: AssertionError").unwrap();
        let fail_eval = Evaluation::new(
            attacker.as_str(),
            attacker_out.as_str(),
            VerifierClass::Mechanical,
            "pytest:suite",
            Verdict::Fail,
            vec![log_cid.as_str().to_string()],
            "unit tests failed on attacker patch",
        );
        record_evaluation(&dag, &fail_eval, "ci-worker").unwrap();

        // Also mechanically verify base.
        let ok_log = cas.put(b"spec schema valid").unwrap();
        let pass_eval = Evaluation::new(
            base.as_str(),
            base_out.as_str(),
            VerifierClass::Mechanical,
            "schema-check",
            Verdict::Pass,
            vec![ok_log.as_str().to_string()],
            "spec validated",
        );
        record_evaluation(&dag, &pass_eval, "ci-worker").unwrap();

        let after = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        assert_eq!(after.node(attacker.as_str()).unwrap().standing, Label::Out);
        assert_eq!(
            after.node(attacker.as_str()).unwrap().warrant,
            Warrant::Failed
        );
        assert_eq!(
            after.node(downstream.as_str()).unwrap().standing,
            Label::Out
        );
        assert_eq!(after.node(base.as_str()).unwrap().standing, Label::In);
        assert_eq!(
            after.node(base.as_str()).unwrap().warrant,
            Warrant::VerifiedMechanical
        );
        assert_eq!(after.counts.standing_verified, 1);
        assert_eq!(after.counts.invalidated, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn context_drift_turns_verified_pass_into_stale() {
        let (dir, cas) = temp_store("context_stale");
        let dag = Dag::new(&cas);

        let (n, n_out) = make_node(&dag, b"fn foo() {}", vec![], "claude");
        let ctx_v1 = cas.put(b"{\"rust\":\"1.84\"}").unwrap();
        let ctx_v2 = cas.put(b"{\"rust\":\"1.85\"}").unwrap();
        let ev = cas.put(b"cargo test: ok").unwrap();

        let mut eval = Evaluation::new(
            n.as_str(),
            n_out.as_str(),
            VerifierClass::Mechanical,
            "cargo-test",
            Verdict::Pass,
            vec![ev.as_str().to_string()],
            "passed on rust 1.84",
        );
        eval.context_cid = Some(ctx_v1.as_str().to_string());
        record_evaluation(&dag, &eval, "worker-4070").unwrap();

        let mut pol_v1 = WarrantPolicy::default_mechanical();
        pol_v1.required_context_cid = Some(ctx_v1.as_str().to_string());
        let r1 = audit_store(&dag, &pol_v1).unwrap();
        assert_eq!(
            r1.node(n.as_str()).unwrap().warrant,
            Warrant::VerifiedMechanical
        );

        let mut pol_v2 = WarrantPolicy::default_mechanical();
        pol_v2.required_context_cid = Some(ctx_v2.as_str().to_string());
        let r2 = audit_store(&dag, &pol_v2).unwrap();
        assert_eq!(r2.node(n.as_str()).unwrap().warrant, Warrant::Stale);
        assert_eq!(r2.counts.warrant.stale, 1);

        let diff = diff_audits(&r1, &r2);
        assert_eq!(diff.changed_count, 1);
        assert_eq!(
            diff.changes[0].before_warrant,
            Some(Warrant::VerifiedMechanical)
        );
        assert_eq!(diff.changes[0].after_warrant, Some(Warrant::Stale));

        // Even if an uncalibrated model receipt from ctx_v1 is also present,
        // context drift to ctx_v2 must mark it Stale (not live ModelOnly).
        let mut model_eval = Evaluation::new(
            n.as_str(),
            n_out.as_str(),
            VerifierClass::Model,
            "judge:v1",
            Verdict::Pass,
            vec![],
            "model pass on old context",
        );
        model_eval.context_cid = Some(ctx_v1.as_str().to_string());
        record_evaluation(&dag, &model_eval, "judge").unwrap();
        let r2_with_model = audit_store(&dag, &pol_v2).unwrap();
        assert_eq!(
            r2_with_model.node(n.as_str()).unwrap().warrant,
            Warrant::Stale
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn policy_and_evaluation_bytes_are_canonical_and_roundtrip() {
        let p = WarrantPolicy::default_mechanical();
        let bytes = p.to_bytes().unwrap();
        let parsed = WarrantPolicy::from_bytes(&bytes).unwrap();
        assert_eq!(p, parsed);
        assert_eq!(p.cid().unwrap(), parsed.cid().unwrap());

        let a_cid = ket_cas::hash_bytes(b"a").as_str().to_string();
        let b_cid = ket_cas::hash_bytes(b"b").as_str().to_string();
        let e1 = Evaluation::new(
            &a_cid,
            &b_cid,
            VerifierClass::Human,
            "nick",
            Verdict::Pass,
            vec![b_cid.clone(), a_cid.clone(), b_cid.clone()],
            "reviewed",
        );
        let e2 = Evaluation::new(
            &a_cid,
            &b_cid,
            VerifierClass::Human,
            "nick",
            Verdict::Pass,
            vec![a_cid.clone(), b_cid.clone()],
            "reviewed",
        );
        assert_eq!(e1.to_bytes().unwrap(), e2.to_bytes().unwrap());
        assert_eq!(e1.cid().unwrap(), e2.cid().unwrap());
        assert_eq!(Evaluation::from_bytes(&e1.to_bytes().unwrap()).unwrap(), e2);
    }

    /// Policies are closed objects at every level: a field the parser would
    /// drop would otherwise give a report whose policy CID is not the CID of
    /// the bytes that were passed in.
    #[test]
    fn policy_parse_rejects_unknown_fields_at_every_level() {
        let good = WarrantPolicy::default_mechanical().to_bytes().unwrap();
        let mut top: serde_json::Value = serde_json::from_slice(&good).unwrap();
        top["extra"] = serde_json::json!(true);
        let mut nested: serde_json::Value = serde_json::from_slice(&good).unwrap();
        nested["label_policy"]["extra"] = serde_json::json!(true);
        for bad in [top, nested] {
            assert!(matches!(
                WarrantPolicy::from_bytes(&serde_json::to_vec(&bad).unwrap()),
                Err(EvalError::InvalidPolicy(_))
            ));
        }
    }

    #[test]
    fn record_rejects_mismatched_output_or_missing_evidence() {
        let (dir, cas) = temp_store("reject_invalid");
        let dag = Dag::new(&cas);

        let (n, n_out) = make_node(&dag, b"real content", vec![], "claude");
        let wrong_out = ket_cas::hash_bytes(b"other content");
        let bad = Evaluation::new(
            n.as_str(),
            wrong_out.as_str(),
            VerifierClass::Mechanical,
            "pytest",
            Verdict::Pass,
            vec![],
            "mismatch",
        );
        assert!(matches!(
            record_evaluation(&dag, &bad, "ci"),
            Err(EvalError::TargetOutputMismatch { .. })
        ));

        let missing_ev = ket_cas::hash_bytes(b"never stored");
        let bad_ev = Evaluation::new(
            n.as_str(),
            n_out.as_str(),
            VerifierClass::Mechanical,
            "pytest",
            Verdict::Pass,
            vec![missing_ev.as_str().to_string()],
            "missing evidence",
        );
        assert!(matches!(
            record_evaluation(&dag, &bad_ev, "ci"),
            Err(EvalError::MissingBlob(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn model_consensus_only_is_distinguished_from_verified_on_convergent_claims() {
        let (dir, cas) = temp_store("convergent_model_only");
        let dag = Dag::new(&cas);

        let (n1, out) = make_node(&dag, b"shared conclusion", vec![], "claude");
        let (n2, _) = make_node(&dag, b"shared conclusion", vec![], "codex");

        // Model judge says pass on n1, no mechanical verifier ran.
        let eval = Evaluation::new(
            n1.as_str(),
            out.as_str(),
            VerifierClass::Model,
            "judge:v1",
            Verdict::Pass,
            vec![],
            "agrees with conclusion",
        );
        record_evaluation(&dag, &eval, "judge").unwrap();

        let report = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        assert_eq!(report.convergent_claims.len(), 1);
        assert_eq!(report.convergent_claims[0].label, Label::In);
        assert_eq!(
            report.node(n1.as_str()).unwrap().warrant,
            Warrant::ModelOnly
        );
        assert_eq!(
            report.node(n2.as_str()).unwrap().warrant,
            Warrant::Unverified
        );
        assert_eq!(report.counts.standing_verified, 0);
        assert_eq!(report.counts.standing_model_only, 1);
        assert_eq!(report.counts.standing_unverified, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn calibrated_model_verifier_respects_calibration_requirement() {
        let (dir, cas) = temp_store("calibration_gate");
        let dag = Dag::new(&cas);

        let (n, out) = make_node(&dag, b"candidate answer", vec![], "claude");
        let cal_blob = cas.put(b"{\"known_answer_accuracy\":0.96}").unwrap();

        // Uncalibrated model fail under policy that trusts & promotes model ONLY when calibrated.
        let mut pol = WarrantPolicy::default_mechanical();
        pol.trusted_warrant_classes.insert(VerifierClass::Model);
        pol.promote_fail_to_attack.insert(VerifierClass::Model);
        // require_calibration_for already includes Model.

        let uncal = Evaluation::new(
            n.as_str(),
            out.as_str(),
            VerifierClass::Model,
            "judge:uncal",
            Verdict::Fail,
            vec![],
            "uncalibrated fail",
        );
        record_evaluation(&dag, &uncal, "judge").unwrap();

        let r1 = audit_store(&dag, &pol).unwrap();
        assert_eq!(r1.node(n.as_str()).unwrap().standing, Label::In);
        assert_eq!(r1.node(n.as_str()).unwrap().warrant, Warrant::ModelOnly);
        assert_eq!(
            r1.node(n.as_str()).unwrap().evaluations[0].status,
            ReceiptStatus::Uncalibrated
        );

        // Now record a calibrated model fail -> qualifies as Fresh and promotes to Out/Failed.
        let mut cal = Evaluation::new(
            n.as_str(),
            out.as_str(),
            VerifierClass::Model,
            "judge:cal",
            Verdict::Fail,
            vec![],
            "calibrated fail",
        );
        cal.calibration_cid = Some(cal_blob.as_str().to_string());
        record_evaluation(&dag, &cal, "judge").unwrap();

        let r2 = audit_store(&dag, &pol).unwrap();
        assert_eq!(r2.node(n.as_str()).unwrap().standing, Label::Out);
        assert_eq!(r2.node(n.as_str()).unwrap().warrant, Warrant::Failed);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn empty_promote_set_matches_ket_labelling_v1_exactly() {
        let (dir, cas) = temp_store("matches_label_v1");
        let dag = Dag::new(&cas);

        let (a, a_out) = make_node(&dag, b"A", vec![], "claude");
        let (b, _) = make_node(&dag, b"B", vec![(a.clone(), EdgeKind::Grounds)], "codex");
        let (r, _) = make_node(&dag, b"R", vec![(a.clone(), EdgeKind::Refutes)], "human");

        let mech_fail = Evaluation::new(
            a.as_str(),
            a_out.as_str(),
            VerifierClass::Mechanical,
            "pytest",
            Verdict::Fail,
            vec![],
            "failed test",
        );
        record_evaluation(&dag, &mech_fail, "ci").unwrap();

        let mut pol = WarrantPolicy::default_mechanical();
        pol.promote_fail_to_attack.clear();

        let lbl = crate::label::label(&dag, &[b.clone(), r.clone()], &pol.label_policy).unwrap();
        let aud = audit(&dag, &[b.clone(), r.clone()], &pol).unwrap();
        for nl in &lbl.nodes {
            let na = aud.node(&nl.cid).unwrap();
            assert_eq!(na.standing, nl.label);
        }
        // Standing matches v1 while warrant still transparently reports Failed.
        assert_eq!(aud.node(a.as_str()).unwrap().warrant, Warrant::Failed);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Wrap an existing receipt blob in a hand-built evaluation node, the way
    /// a raw put or a bundle import can.
    fn put_wrapper(dag: &Dag, eval_cid: &Cid, meta: Vec<(&str, &str)>, agent: &str) -> Cid {
        let mut node = DagNode::new_typed(NodeKind::Score, vec![], eval_cid.clone(), agent);
        node.meta = meta
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        dag.put_node(&node).unwrap()
    }

    #[test]
    fn receipt_cannot_be_repointed_through_wrapper_meta() {
        for verdict in [Verdict::Pass, Verdict::Fail] {
            let (dir, cas) = temp_store(&format!("repoint_{verdict}"));
            let dag = Dag::new(&cas);

            // Two derivations of the same output.
            let (a1, out) = make_node(&dag, b"same output", vec![], "claude");
            let (b1, b_out) = make_node(&dag, b"same output", vec![], "codex");
            assert_eq!(out, b_out);
            assert_ne!(a1, b1);

            let eval = Evaluation::new(
                a1.as_str(),
                out.as_str(),
                VerifierClass::Mechanical,
                "cargo-test",
                verdict,
                vec![],
                "ran against A1",
            );
            let rec = record_evaluation(&dag, &eval, "ci").unwrap();
            let eval_cid = Cid::from(rec.eval_cid.as_str());

            // A second wrapper reuses the receipt but names B1 in its meta.
            let forged = put_wrapper(
                &dag,
                &eval_cid,
                vec![("role", EVALUATION_ROLE), ("target_node_cid", b1.as_str())],
                "mallory",
            );
            // So does one that lists the true target first and B1 second.
            let forged_twice = put_wrapper(
                &dag,
                &eval_cid,
                vec![
                    ("role", EVALUATION_ROLE),
                    ("target_node_cid", a1.as_str()),
                    ("target_node_cid", b1.as_str()),
                ],
                "mallory",
            );
            // A wrapper with no hint is bound by its receipt, to A1.
            let unhinted = put_wrapper(&dag, &eval_cid, vec![("role", EVALUATION_ROLE)], "ci-2");

            let policy = WarrantPolicy::default_mechanical();
            let store = audit_store(&dag, &policy).unwrap();
            let closure = audit(&dag, std::slice::from_ref(&b1), &policy).unwrap();
            for report in [&store, &closure] {
                let b = report.node(b1.as_str()).unwrap();
                assert_eq!(
                    b.warrant,
                    Warrant::Unverified,
                    "{verdict}: B1 gained warrant"
                );
                assert_eq!(b.standing, Label::In, "{verdict}: B1 was defeated");
                assert!(b.promoted_failures.is_empty());
                let flagged: BTreeSet<&str> =
                    b.evaluations.iter().map(|e| e.node_cid.as_str()).collect();
                assert_eq!(
                    flagged,
                    BTreeSet::from([forged.as_str(), forged_twice.as_str()])
                );
                for e in &b.evaluations {
                    assert_eq!(e.status, ReceiptStatus::Invalid);
                    assert!(!e.promoted);
                    assert!(e
                        .reason
                        .as_deref()
                        .unwrap()
                        .contains("does not match receipt target_node_cid"));
                }
            }

            // A1 keeps exactly what its own receipt earned.
            let a = store.node(a1.as_str()).unwrap();
            let by_status = |want: ReceiptStatus| -> BTreeSet<&str> {
                a.evaluations
                    .iter()
                    .filter(|e| e.status == want)
                    .map(|e| e.node_cid.as_str())
                    .collect()
            };
            assert_eq!(
                by_status(ReceiptStatus::Fresh),
                BTreeSet::from([rec.node_cid.as_str(), unhinted.as_str()])
            );
            assert_eq!(
                by_status(ReceiptStatus::Invalid),
                BTreeSet::from([forged.as_str(), forged_twice.as_str()])
            );
            match verdict {
                Verdict::Pass => {
                    assert_eq!(a.warrant, Warrant::VerifiedMechanical);
                    assert_eq!(a.standing, Label::In);
                }
                _ => {
                    assert_eq!(a.warrant, Warrant::Failed);
                    assert_eq!(a.standing, Label::Out);
                    assert_eq!(
                        a.promoted_failures.iter().collect::<BTreeSet<_>>(),
                        BTreeSet::from([&rec.node_cid, &unhinted.as_str().to_string()])
                    );
                }
            }
            assert_eq!(
                store.counts.warrant.verified_mechanical + store.counts.warrant.failed,
                1
            );

            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn crafted_receipts_are_reported_invalid_and_confer_nothing() {
        let (dir, cas) = temp_store("crafted_invalid");
        let dag = Dag::new(&cas);
        let (n, n_out) = make_node(&dag, b"content", vec![], "claude");
        let hint = |cid: &Cid| -> Cid {
            put_wrapper(
                &dag,
                cid,
                vec![("role", EVALUATION_ROLE), ("target_node_cid", n.as_str())],
                "mallory",
            )
        };

        // Receipt bytes written straight to CAS skip `record_evaluation`'s
        // checks, so the audit has to make them itself.
        let wrong_out = ket_cas::hash_bytes(b"other content");
        let wrong_output = Evaluation::new(
            n.as_str(),
            wrong_out.as_str(),
            VerifierClass::Mechanical,
            "t",
            Verdict::Pass,
            vec![],
            "names another output",
        );
        let w_output = hint(&cas.put(&wrong_output.to_bytes().unwrap()).unwrap());

        let absent = ket_cas::hash_bytes(b"never stored");
        let no_evidence = Evaluation::new(
            n.as_str(),
            n_out.as_str(),
            VerifierClass::Mechanical,
            "t",
            Verdict::Fail,
            vec![absent.as_str().to_string()],
            "cites evidence that is not in CAS",
        );
        let w_evidence = hint(&cas.put(&no_evidence.to_bytes().unwrap()).unwrap());

        let w_garbage = hint(&cas.put(b"not a receipt").unwrap());
        // The wrapper's payload blob is not in the store at all.
        let w_absent = hint(&ket_cas::hash_bytes(b"receipt that was never stored"));

        let report = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        let node = report.node(n.as_str()).unwrap();
        assert_eq!(node.warrant, Warrant::Unverified);
        assert_eq!(node.standing, Label::In);
        assert!(node.promoted_failures.is_empty());
        let reasons: BTreeMap<&str, &str> = node
            .evaluations
            .iter()
            .map(|e| {
                assert_eq!(e.status, ReceiptStatus::Invalid);
                (e.node_cid.as_str(), e.reason.as_deref().unwrap())
            })
            .collect();
        assert_eq!(reasons.len(), 4);
        assert!(reasons[w_output.as_str()].contains("target_output_cid mismatch"));
        assert!(reasons[w_evidence.as_str()].contains("evidence blob missing"));
        assert!(reasons[w_garbage.as_str()].contains("parse error"));
        assert!(reasons[w_absent.as_str()].contains("receipt blob missing"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn edge_level_receipts_do_not_confer_node_warrant_or_promote() {
        let (dir, cas) = temp_store("edge_level");
        let dag = Dag::new(&cas);
        let (a, _) = make_node(&dag, b"premise", vec![], "claude");
        let (b, b_out) = make_node(
            &dag,
            b"conclusion",
            vec![(a.clone(), EdgeKind::Grounds)],
            "x",
        );

        for verdict in [Verdict::Pass, Verdict::Fail] {
            let mut eval = Evaluation::new(
                b.as_str(),
                b_out.as_str(),
                VerifierClass::Mechanical,
                "entailment-check",
                verdict,
                vec![],
                "about the edge, not the node",
            );
            eval.target_edge = Some(TargetEdge {
                parent_cid: a.as_str().to_string(),
                kind: EdgeKind::Grounds,
            });
            record_evaluation(&dag, &eval, "ci").unwrap();
        }

        let report = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        let node = report.node(b.as_str()).unwrap();
        assert_eq!(node.evaluations.len(), 2);
        assert!(node
            .evaluations
            .iter()
            .all(|e| e.status == ReceiptStatus::Fresh && e.target_edge.is_some() && !e.promoted));
        assert_eq!(node.warrant, Warrant::Unverified);
        assert_eq!(node.standing, Label::In);
        assert!(node.promoted_failures.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn audit_standing_matches_labeller_when_evaluation_nodes_carry_edges() {
        let (dir, cas) = temp_store("eval_nodes_carry_edges");
        let dag = Dag::new(&cas);

        // `derived` is supported by a genuine evaluation node.
        let (target, target_out) = make_node(&dag, b"target", vec![], "claude");
        let eval = Evaluation::new(
            target.as_str(),
            target_out.as_str(),
            VerifierClass::Model,
            "judge",
            Verdict::Pass,
            vec![],
            "looks fine",
        );
        let rec = record_evaluation(&dag, &eval, "judge").unwrap();
        let wrapper = Cid::from(rec.node_cid.as_str());
        let (derived, _) = make_node(
            &dag,
            b"built on the evaluation",
            vec![(wrapper.clone(), EdgeKind::Derives)],
            "claude",
        );

        // `victim` is refuted by a crafted node that calls itself an evaluation.
        let (victim, _) = make_node(&dag, b"victim", vec![], "claude");
        let (downstream, _) = make_node(
            &dag,
            b"built on the victim",
            vec![(victim.clone(), EdgeKind::Grounds)],
            "claude",
        );
        let mut refuter = DagNode::new_typed(
            NodeKind::Score,
            vec![(victim.clone(), EdgeKind::Refutes)],
            cas.put(b"not a receipt").unwrap(),
            "mallory",
        );
        refuter.meta = vec![("role".to_string(), EVALUATION_ROLE.to_string())];
        let refuter = dag.put_node(&refuter).unwrap();
        let (cites_refuter, _) = make_node(
            &dag,
            b"cites the refuter",
            vec![(refuter.clone(), EdgeKind::Grounds)],
            "claude",
        );

        // `gapped` is supported by an evaluation node with a missing ground.
        let absent = ket_cas::hash_bytes(b"a parent that is not in the store");
        let mut holed = DagNode::new_typed(
            NodeKind::Score,
            vec![(absent.clone(), EdgeKind::Grounds)],
            cas.put(b"also not a receipt").unwrap(),
            "mallory",
        );
        holed.meta = vec![("role".to_string(), EVALUATION_ROLE.to_string())];
        let holed = dag.put_node(&holed).unwrap();
        let (gapped, _) = make_node(
            &dag,
            b"built on a gap",
            vec![(holed.clone(), EdgeKind::Derives)],
            "claude",
        );

        let mut policy = WarrantPolicy::default_mechanical();
        policy.promote_fail_to_attack.clear();

        let expect = |report: &AuditReport, cid: &Cid, want: Label| {
            assert_eq!(report.node(cid.as_str()).unwrap().standing, want);
        };
        let agree = |labels: &crate::label::LabelReport, report: &AuditReport| {
            for n in &report.nodes {
                assert_eq!(
                    labels.label_of(&Cid::from(n.cid.as_str())),
                    Some(n.standing),
                    "audit and labeller disagree on {}",
                    n.cid
                );
            }
            assert_eq!(report.missing, labels.missing);
            assert_eq!(report.complete, labels.complete);
        };

        // Whole store.
        let labels = crate::label::label_store(&dag, &policy.label_policy).unwrap();
        let report = audit_store(&dag, &policy).unwrap();
        agree(&labels, &report);
        assert_eq!(report.nodes.len(), 6, "evaluation nodes are not listed");
        expect(&report, &derived, Label::In);
        expect(&report, &victim, Label::Out);
        expect(&report, &downstream, Label::Out);
        expect(&report, &cites_refuter, Label::In);
        expect(&report, &gapped, Label::Unknown);
        assert_eq!(report.missing, vec![absent.as_str().to_string()]);
        assert!(!report.complete);
        assert_eq!(
            report.node(victim.as_str()).unwrap().attackers_in,
            vec![refuter.as_str().to_string()]
        );

        // Root closures: the same world as `label` over the same roots.
        for roots in [
            vec![derived.clone()],
            vec![cites_refuter.clone(), downstream.clone()],
            vec![downstream.clone()],
            vec![gapped.clone()],
            vec![refuter.clone()],
        ] {
            let labels = crate::label::label(&dag, &roots, &policy.label_policy).unwrap();
            let report = audit(&dag, &roots, &policy).unwrap();
            agree(&labels, &report);
        }
        let report = audit(&dag, &[cites_refuter.clone(), downstream.clone()], &policy).unwrap();
        expect(&report, &victim, Label::Out);
        expect(&report, &downstream, Label::Out);
        // Without the refuter in the closure, nothing attacks the victim there
        // either: the labeller says the same.
        let report = audit(&dag, std::slice::from_ref(&downstream), &policy).unwrap();
        expect(&report, &victim, Label::In);

        // With promotion on, the virtual attackers are added to that same world.
        let fail = Evaluation::new(
            target.as_str(),
            target_out.as_str(),
            VerifierClass::Mechanical,
            "pytest",
            Verdict::Fail,
            vec![],
            "failed",
        );
        record_evaluation(&dag, &fail, "ci").unwrap();
        let report = audit_store(&dag, &WarrantPolicy::default_mechanical()).unwrap();
        expect(&report, &target, Label::Out);
        expect(&report, &derived, Label::In);
        expect(&report, &victim, Label::Out);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- 400-graph property test against an independent naive oracle --------

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() as usize) % n
        }
        fn chance(&mut self, num: usize, den: usize) -> bool {
            self.below(den) < num
        }
    }

    /// Independent naive sweep-to-fixpoint oracle sharing no engine code with
    /// `build_audit` / `Labelling`.
    ///
    /// `world_nodes` is every node that takes part in labelling, evaluation
    /// nodes included; `hidden` are the evaluation nodes, which are labelled
    /// but neither reported nor evaluated. `eval_nodes` lists each wrapper
    /// with the receipt its `output_cid` holds.
    fn naive_audit(
        dag: &Dag,
        world_nodes: &BTreeMap<String, DagNode>,
        hidden: &BTreeSet<String>,
        eval_nodes: &[(String, DagNode, Evaluation)],
        policy: &WarrantPolicy,
    ) -> BTreeMap<String, (Label, Warrant, BTreeSet<String>)> {
        let mut by_target: BTreeMap<String, Vec<(String, &Evaluation, ReceiptStatus, bool)>> =
            BTreeMap::new();
        let mut promoted_targets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        for (ev_cid, wrapper, ev) in eval_nodes {
            // The receipt names the target. A wrapper whose meta names another
            // node confers nothing on anyone.
            let repointed = wrapper
                .meta
                .iter()
                .any(|(k, v)| k == "target_node_cid" && *v != ev.target_node_cid);
            if repointed || hidden.contains(&ev.target_node_cid) {
                continue;
            }
            let Some(target_node) = world_nodes.get(&ev.target_node_cid) else {
                continue;
            };
            let mut valid = ev.target_output_cid == target_node.output_cid.as_str();
            if valid {
                for blob in &ev.evidence_cids {
                    if !dag.cas.exists(&Cid::from(blob.as_str())) {
                        valid = false;
                        break;
                    }
                }
            }
            let status = if !valid {
                ReceiptStatus::Invalid
            } else if policy.ignore_verifiers.contains(&ev.verifier_id) {
                ReceiptStatus::Ignored
            } else if let Some(req) = &policy.required_context_cid {
                if ev.context_cid.as_deref() != Some(req.as_str()) {
                    ReceiptStatus::Stale
                } else if policy.require_calibration_for.contains(&ev.verifier_class)
                    && !ev
                        .calibration_cid
                        .as_deref()
                        .is_some_and(|c| dag.cas.exists(&Cid::from(c)))
                {
                    ReceiptStatus::Uncalibrated
                } else {
                    ReceiptStatus::Fresh
                }
            } else if policy.require_calibration_for.contains(&ev.verifier_class)
                && !ev
                    .calibration_cid
                    .as_deref()
                    .is_some_and(|c| dag.cas.exists(&Cid::from(c)))
            {
                ReceiptStatus::Uncalibrated
            } else {
                ReceiptStatus::Fresh
            };

            let promoted = ev.target_edge.is_none()
                && status == ReceiptStatus::Fresh
                && ev.verdict == Verdict::Fail
                && policy.promote_fail_to_attack.contains(&ev.verifier_class);
            if promoted {
                promoted_targets
                    .entry(ev.target_node_cid.clone())
                    .or_default()
                    .insert(ev_cid.clone());
            }
            by_target
                .entry(ev.target_node_cid.clone())
                .or_default()
                .push((ev_cid.clone(), ev, status, promoted));
        }

        // Build raw support/attack adjacency over the whole labelled world.
        let mut support_present: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut support_missing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut attackers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for cid in world_nodes.keys() {
            support_present.insert(cid.clone(), BTreeSet::new());
            support_missing.insert(cid.clone(), BTreeSet::new());
            attackers.insert(cid.clone(), BTreeSet::new());
        }
        for (cid, node) in world_nodes {
            let ignored = policy.label_policy.ignore_attacks_by.contains(&node.agent);
            for (p, kind) in node.parent_links() {
                let ps = p.as_str().to_string();
                match kind {
                    EdgeKind::Grounds | EdgeKind::Derives => {
                        if world_nodes.contains_key(&ps) {
                            support_present.get_mut(cid).unwrap().insert(ps);
                        } else {
                            support_missing.get_mut(cid).unwrap().insert(ps);
                        }
                    }
                    EdgeKind::Refutes if !ignored && world_nodes.contains_key(&ps) => {
                        attackers.get_mut(&ps).unwrap().insert(cid.clone());
                    }
                    _ => {}
                }
            }
        }

        // Naive least fixed point for In / Out.
        let mut labels: BTreeMap<String, Label> = BTreeMap::new();
        loop {
            let mut changed = false;
            for cid in world_nodes.keys() {
                if labels.contains_key(cid) {
                    continue;
                }
                let sp = &support_present[cid];
                let sm = &support_missing[cid];
                let att = &attackers[cid];
                let has_promoted = promoted_targets.get(cid).is_some_and(|s| !s.is_empty());
                let total = sp.len() + sm.len();
                let support_out_cnt = sp
                    .iter()
                    .filter(|p| labels.get(*p) == Some(&Label::Out))
                    .count();
                let support_in_cnt = sp
                    .iter()
                    .filter(|p| labels.get(*p) == Some(&Label::In))
                    .count();
                let attacker_in =
                    has_promoted || att.iter().any(|a| labels.get(a) == Some(&Label::In));
                let all_attackers_out =
                    !has_promoted && att.iter().all(|a| labels.get(a) == Some(&Label::Out));

                let fallen = match policy.label_policy.support {
                    crate::label::SupportRule::All => support_out_cnt > 0,
                    crate::label::SupportRule::Any => total > 0 && support_out_cnt == total,
                };
                let stands = match policy.label_policy.support {
                    crate::label::SupportRule::All => support_in_cnt == total,
                    crate::label::SupportRule::Any => total == 0 || support_in_cnt > 0,
                };
                if attacker_in || fallen {
                    labels.insert(cid.clone(), Label::Out);
                    changed = true;
                } else if stands && all_attackers_out {
                    labels.insert(cid.clone(), Label::In);
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        // Naive gap sweep for Unknown, rest Contested.
        loop {
            let mut changed = false;
            for cid in world_nodes.keys() {
                if labels.contains_key(cid) {
                    continue;
                }
                let sp = &support_present[cid];
                let sm = &support_missing[cid];
                let att = &attackers[cid];
                let support_open = match policy.label_policy.support {
                    crate::label::SupportRule::All => true,
                    crate::label::SupportRule::Any => {
                        !sp.iter().any(|p| labels.get(p) == Some(&Label::In))
                    }
                };
                let gap = (support_open
                    && (!sm.is_empty()
                        || sp.iter().any(|p| labels.get(p) == Some(&Label::Unknown))))
                    || att.iter().any(|a| labels.get(a) == Some(&Label::Unknown));
                if gap {
                    labels.insert(cid.clone(), Label::Unknown);
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
        for cid in world_nodes.keys() {
            labels.entry(cid.clone()).or_insert(Label::Contested);
        }

        // Compute warrants naively.
        let mut out = BTreeMap::new();
        for cid in world_nodes.keys().filter(|c| !hidden.contains(*c)) {
            let list = by_target.get(cid).map(Vec::as_slice).unwrap_or(&[]);
            let node_list: Vec<_> = list
                .iter()
                .filter(|(_, ev, _, _)| ev.target_edge.is_none())
                .collect();
            let warrant = if node_list.iter().any(|(_, ev, st, _)| {
                *st == ReceiptStatus::Fresh
                    && ev.verdict == Verdict::Fail
                    && policy.trusted_warrant_classes.contains(&ev.verifier_class)
            }) {
                Warrant::Failed
            } else if policy
                .trusted_warrant_classes
                .contains(&VerifierClass::Mechanical)
                && node_list.iter().any(|(_, ev, st, _)| {
                    *st == ReceiptStatus::Fresh
                        && ev.verdict == Verdict::Pass
                        && ev.verifier_class == VerifierClass::Mechanical
                })
            {
                Warrant::VerifiedMechanical
            } else if policy
                .trusted_warrant_classes
                .contains(&VerifierClass::Human)
                && node_list.iter().any(|(_, ev, st, _)| {
                    *st == ReceiptStatus::Fresh
                        && ev.verdict == Verdict::Pass
                        && ev.verifier_class == VerifierClass::Human
                })
            {
                Warrant::VerifiedHuman
            } else if node_list.iter().any(|(_, ev, st, _)| {
                ev.verifier_class == VerifierClass::Model
                    && matches!(st, ReceiptStatus::Fresh | ReceiptStatus::Uncalibrated)
                    && matches!(ev.verdict, Verdict::Pass | Verdict::Fail)
            }) {
                Warrant::ModelOnly
            } else if node_list
                .iter()
                .any(|(_, _, st, _)| *st == ReceiptStatus::Stale)
            {
                Warrant::Stale
            } else {
                Warrant::Unverified
            };
            let prom = promoted_targets.get(cid).cloned().unwrap_or_default();
            out.insert(cid.clone(), (labels[cid], warrant, prom));
        }
        out
    }

    #[test]
    fn generated_400_graphs_match_naive_oracle_across_four_warrant_policies() {
        let mut rng = Rng(0x2026_1206_CAFE_BABE);
        let mut seen_labels: BTreeSet<Label> = BTreeSet::new();
        let mut seen_warrants: BTreeSet<Warrant> = BTreeSet::new();
        let mut saw_promoted_reinstatement = false;
        let mut saw_strip_divergence = false;
        let mut saw_repointed_wrapper = false;

        let agents = ["claude", "codex", "noisy-agent"];
        let verifiers = ["cargo-test", "human-review", "llm-judge", "noisy-bot"];
        let classes = [
            VerifierClass::Mechanical,
            VerifierClass::Human,
            VerifierClass::Model,
        ];
        let verdicts = [Verdict::Pass, Verdict::Fail, Verdict::Inconclusive];

        for g_idx in 0..400 {
            let (dir, cas) = temp_store(&format!("prop400_{g_idx}"));
            let dag = Dag::new(&cas);

            let ctx1 = cas.put(b"{\"ctx\":1}").unwrap();
            let ctx2 = cas.put(b"{\"ctx\":2}").unwrap();
            let cal_blob = cas.put(b"{\"cal\":true}").unwrap();
            let missing_parent = ket_cas::hash_bytes(format!("missing-{g_idx}").as_bytes());

            let n_nodes = 5 + rng.below(7); // 5..=11 subject nodes
            let mut created: Vec<(Cid, Cid)> = Vec::with_capacity(n_nodes);
            let mut subject_nodes: BTreeMap<String, DagNode> = BTreeMap::new();

            for i in 0..n_nodes {
                let mut links: Vec<(Cid, EdgeKind)> = Vec::new();
                for (prev_cid, _) in &created {
                    if rng.chance(1, 3) {
                        let kind = match rng.below(6) {
                            0 => EdgeKind::Grounds,
                            1 => EdgeKind::Derives,
                            2 => EdgeKind::Refutes,
                            3 => EdgeKind::Proposes,
                            4 => EdgeKind::Confirms,
                            _ => EdgeKind::Supersedes,
                        };
                        links.push((prev_cid.clone(), kind));
                    }
                }
                if i > 0 && rng.chance(1, 10) {
                    links.push((missing_parent.clone(), EdgeKind::Grounds));
                }
                let out = cas.put(format!("g{g_idx}-n{i}").as_bytes()).unwrap();
                let agent = agents[rng.below(agents.len())];
                let node = DagNode::new_typed(NodeKind::Reasoning, links, out.clone(), agent);
                let cid = dag.put_node(&node).unwrap();
                subject_nodes.insert(cid.as_str().to_string(), node);
                created.push((cid, out));
            }

            // Inject an occasional mutual standoff pair so Contested is thoroughly exercised.
            if g_idx % 8 == 0 && created.len() >= 2 {
                let (p0, _) = &created[0];
                let (p1, _) = &created[1];
                let o_a = cas.put(format!("standoff-a-{g_idx}").as_bytes()).unwrap();
                let n_a = DagNode::new_typed(
                    NodeKind::Reasoning,
                    vec![
                        (p0.clone(), EdgeKind::Grounds),
                        (p1.clone(), EdgeKind::Refutes),
                    ],
                    o_a.clone(),
                    "claude",
                );
                let c_a = dag.put_node(&n_a).unwrap();
                subject_nodes.insert(c_a.as_str().to_string(), n_a);

                let o_b = cas.put(format!("standoff-b-{g_idx}").as_bytes()).unwrap();
                let n_b = DagNode::new_typed(
                    NodeKind::Reasoning,
                    vec![
                        (p1.clone(), EdgeKind::Grounds),
                        (p0.clone(), EdgeKind::Refutes),
                    ],
                    o_b.clone(),
                    "codex",
                );
                let c_b = dag.put_node(&n_b).unwrap();
                subject_nodes.insert(c_b.as_str().to_string(), n_b);
                created.push((c_a, o_a));
                created.push((c_b, o_b));
            }

            // Attach 0..=2 random evaluations per subject node.
            let mut eval_nodes: Vec<(String, DagNode, Evaluation)> = Vec::new();
            for (target_cid, target_out) in &created {
                let k_evals = rng.below(3);
                for e_idx in 0..k_evals {
                    let cls = classes[rng.below(classes.len())];
                    let verd = verdicts[rng.below(verdicts.len())];
                    let ver_id = verifiers[rng.below(verifiers.len())];
                    // Sometimes cite a DAG node as evidence: the wrapper then
                    // has a `grounds` parent and its own standing can fall.
                    let evidence = if rng.chance(1, 4) {
                        let (ev_node, _) = &created[rng.below(created.len())];
                        vec![ev_node.as_str().to_string()]
                    } else {
                        vec![]
                    };
                    let mut ev = Evaluation::new(
                        target_cid.as_str(),
                        target_out.as_str(),
                        cls,
                        ver_id,
                        verd,
                        evidence,
                        format!("g{g_idx}-e{e_idx}"),
                    );
                    ev.context_cid = match rng.below(3) {
                        0 => Some(ctx1.as_str().to_string()),
                        1 => Some(ctx2.as_str().to_string()),
                        _ => None,
                    };
                    if cls == VerifierClass::Model && rng.chance(1, 2) {
                        ev.calibration_cid = Some(cal_blob.as_str().to_string());
                    }
                    let rec = record_evaluation(&dag, &ev, "tester").unwrap();
                    let wnode = dag.get_node(&Cid::from(rec.node_cid.as_str())).unwrap();

                    // Sometimes forge a second wrapper around the same receipt
                    // whose meta points at another derivation of the same
                    // output. It must change nothing for either node.
                    if rng.chance(1, 4) {
                        let twin = DagNode::new_typed(
                            NodeKind::Reasoning,
                            vec![],
                            target_out.clone(),
                            "twin",
                        );
                        let twin_cid = dag.put_node(&twin).unwrap();
                        subject_nodes.insert(twin_cid.as_str().to_string(), twin);

                        let mut forged = wnode.clone();
                        forged.agent = "forger".to_string();
                        for (k, v) in forged.meta.iter_mut() {
                            if k == "target_node_cid" {
                                *v = twin_cid.as_str().to_string();
                            }
                        }
                        let forged_cid = dag.put_node(&forged).unwrap();
                        eval_nodes.push((forged_cid.as_str().to_string(), forged, ev.clone()));
                        saw_repointed_wrapper = true;
                    }
                    eval_nodes.push((rec.node_cid, wnode, ev));
                }
            }

            // The labelled world: subject nodes plus every evaluation node.
            let mut hidden: BTreeSet<String> = BTreeSet::new();
            let mut world_nodes = subject_nodes.clone();
            for (cid, wrapper, _) in &eval_nodes {
                hidden.insert(cid.clone());
                world_nodes.insert(cid.clone(), wrapper.clone());
            }

            // Sometimes a crafted `role=evaluation` node that carries a real
            // `refutes` edge (not a receipt: reachable through a raw put or a
            // bundle import). The labeller counts it as an attack; so must the
            // audit.
            if rng.chance(1, 3) {
                let (victim, _) = &created[rng.below(created.len())];
                let blob = cas
                    .put(format!("g{g_idx}-not-a-receipt").as_bytes())
                    .unwrap();
                let mut crafted = DagNode::new_typed(
                    NodeKind::Score,
                    vec![(victim.clone(), EdgeKind::Refutes)],
                    blob,
                    agents[rng.below(agents.len())],
                );
                crafted.meta = vec![("role".to_string(), EVALUATION_ROLE.to_string())];
                let cid = dag.put_node(&crafted).unwrap();
                hidden.insert(cid.as_str().to_string());
                world_nodes.insert(cid.as_str().to_string(), crafted);
            }

            // Subject nodes that depend on evaluation nodes: supported by one,
            // or refuting one.
            let eval_cids: Vec<String> = hidden.iter().cloned().collect();
            if !eval_cids.is_empty() {
                for d_idx in 0..rng.below(3) {
                    let parent = Cid::from(eval_cids[rng.below(eval_cids.len())].as_str());
                    let kind = match rng.below(3) {
                        0 => EdgeKind::Grounds,
                        1 => EdgeKind::Derives,
                        _ => EdgeKind::Refutes,
                    };
                    let mut links = vec![(parent, kind)];
                    if rng.chance(1, 2) {
                        let (other, _) = &created[rng.below(created.len())];
                        links.push((other.clone(), EdgeKind::Grounds));
                    }
                    let out = cas.put(format!("g{g_idx}-dep{d_idx}").as_bytes()).unwrap();
                    let agent = agents[rng.below(agents.len())];
                    let node = DagNode::new_typed(NodeKind::Reasoning, links, out, agent);
                    let cid = dag.put_node(&node).unwrap();
                    subject_nodes.insert(cid.as_str().to_string(), node.clone());
                    world_nodes.insert(cid.as_str().to_string(), node);
                }
            }

            // Build 4 distinct policies.
            let p_mech = WarrantPolicy::default_mechanical();
            let p_mc = WarrantPolicy::model_consensus();

            let mut p_any_ctx = WarrantPolicy::default_mechanical();
            p_any_ctx.label_policy.support = crate::label::SupportRule::Any;
            p_any_ctx
                .label_policy
                .ignore_attacks_by
                .insert("noisy-agent".to_string());
            p_any_ctx.required_context_cid = Some(ctx1.as_str().to_string());
            p_any_ctx.ignore_verifiers.insert("noisy-bot".to_string());

            let mut p_noprom = WarrantPolicy::default_mechanical();
            p_noprom.promote_fail_to_attack.clear();

            let r_mech = audit_store(&dag, &p_mech).unwrap();
            let r_mc = audit_store(&dag, &p_mc).unwrap();
            let r_any = audit_store(&dag, &p_any_ctx).unwrap();
            let r_noprom = audit_store(&dag, &p_noprom).unwrap();

            for (pol, rep) in [
                (&p_mech, &r_mech),
                (&p_mc, &r_mc),
                (&p_any_ctx, &r_any),
                (&p_noprom, &r_noprom),
            ] {
                let oracle = naive_audit(&dag, &world_nodes, &hidden, &eval_nodes, pol);
                assert_eq!(
                    rep.nodes.len(),
                    oracle.len(),
                    "graph {g_idx} node count mismatch"
                );
                assert_eq!(oracle.len(), subject_nodes.len());
                // Labelling with the evaluation nodes stripped out first (the
                // defect this guards against) must be distinguishable here.
                let stripped =
                    naive_audit(&dag, &subject_nodes, &BTreeSet::new(), &eval_nodes, pol);
                if stripped
                    .iter()
                    .any(|(cid, (label, _, _))| oracle[cid].0 != *label)
                {
                    saw_strip_divergence = true;
                }
                for n in &rep.nodes {
                    let (want_s, want_w, want_p) = &oracle[&n.cid];
                    assert_eq!(
                        n.standing, *want_s,
                        "graph {g_idx} node {} standing mismatch",
                        n.cid
                    );
                    assert_eq!(
                        n.warrant, *want_w,
                        "graph {g_idx} node {} warrant mismatch",
                        n.cid
                    );
                    let got_p: BTreeSet<String> = n.promoted_failures.iter().cloned().collect();
                    assert_eq!(
                        got_p, *want_p,
                        "graph {g_idx} node {} promoted mismatch",
                        n.cid
                    );
                    seen_labels.insert(n.standing);
                    seen_warrants.insert(n.warrant);
                }
            }

            // Empty promotion must match ket.labelling/v1 on standing for every subject node.
            let lbl_v1 = crate::label::label_store(&dag, &p_noprom.label_policy).unwrap();
            assert_eq!(r_noprom.nodes.len(), subject_nodes.len());
            for n in &r_noprom.nodes {
                assert_eq!(
                    lbl_v1.label_of(&Cid::from(n.cid.as_str())),
                    Some(n.standing),
                    "graph {g_idx}: empty promote_fail_to_attack diverged from ket.labelling/v1"
                );
            }
            assert_eq!(r_noprom.missing, lbl_v1.missing);
            assert_eq!(r_noprom.complete, lbl_v1.complete);

            // The same holds for a root closure, where the labeller and the
            // audit must agree on the world as well (every fourth graph, to
            // bound the run time).
            let roots: Vec<Cid> = subject_nodes
                .keys()
                .filter(|_| g_idx % 4 == 0 && rng.chance(1, 3))
                .map(|c| Cid::from(c.as_str()))
                .collect();
            if !roots.is_empty() {
                let lbl_closure =
                    crate::label::label(&dag, &roots, &p_noprom.label_policy).unwrap();
                let aud_closure = audit(&dag, &roots, &p_noprom).unwrap();
                for n in &aud_closure.nodes {
                    assert_eq!(
                        lbl_closure.label_of(&Cid::from(n.cid.as_str())),
                        Some(n.standing),
                        "graph {g_idx}: closure audit diverged from ket.labelling/v1"
                    );
                }
                let listed: BTreeSet<&str> =
                    aud_closure.nodes.iter().map(|n| n.cid.as_str()).collect();
                for nl in &lbl_closure.nodes {
                    assert_eq!(
                        listed.contains(nl.cid.as_str()),
                        !hidden.contains(&nl.cid),
                        "graph {g_idx}: closure audit lists exactly the non-evaluation nodes"
                    );
                }
            }

            // Check whether any node was reinstated from Out -> In via a promoted mechanical failure!
            for n in &r_mech.nodes {
                let without_prom = r_noprom.node(&n.cid).unwrap().standing;
                if without_prom == Label::Out && n.standing == Label::In {
                    saw_promoted_reinstatement = true;
                }
            }

            // diff_audits symmetry check.
            let d_ab = diff_audits(&r_mech, &r_mc);
            let d_ba = diff_audits(&r_mc, &r_mech);
            assert_eq!(d_ab.changed_count, d_ba.changed_count);
            for (x, y) in d_ab.changes.iter().zip(&d_ba.changes) {
                assert_eq!(x.cid, y.cid);
                assert_eq!(
                    (x.before_standing, x.before_warrant),
                    (y.after_standing, y.after_warrant)
                );
                assert_eq!(
                    (x.after_standing, x.after_warrant),
                    (y.before_standing, y.before_warrant)
                );
            }

            let _ = std::fs::remove_dir_all(&dir);
        }

        // Coverage assertions: every label, every warrant, and promoted reinstatement must occur.
        for l in [Label::In, Label::Out, Label::Contested, Label::Unknown] {
            assert!(
                seen_labels.contains(&l),
                "400 graphs never reached label {l:?}"
            );
        }
        for w in [
            Warrant::VerifiedMechanical,
            Warrant::VerifiedHuman,
            Warrant::ModelOnly,
            Warrant::Failed,
            Warrant::Stale,
            Warrant::Unverified,
        ] {
            assert!(
                seen_warrants.contains(&w),
                "400 graphs never reached warrant {w:?}"
            );
        }
        assert!(
            saw_promoted_reinstatement,
            "400 graphs never exercised promoted-failure reinstatement"
        );
        assert!(
            saw_strip_divergence,
            "400 graphs never made an evaluation node matter to a subject node's standing"
        );
        assert!(
            saw_repointed_wrapper,
            "400 graphs never forged a re-pointed wrapper"
        );
    }
}
