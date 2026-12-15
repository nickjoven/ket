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
//!   making information/tooling privilege explicit.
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
/// Evaluation nodes targeting any node inside the closure are discovered from
/// CAS automatically and excluded from the subject node list unless explicitly
/// passed in `roots`.
pub fn audit(dag: &Dag, roots: &[Cid], policy: &WarrantPolicy) -> Result<AuditReport, EvalError> {
    policy.validate()?;
    let closure = World::closure(dag, roots)?;
    let explicit_roots: BTreeSet<String> = roots.iter().map(|c| c.as_str().to_string()).collect();
    let all_nodes = World::all(dag)?;
    let eval_node_cids: BTreeSet<String> = all_nodes
        .nodes()
        .iter()
        .filter(|(cid, node)| is_evaluation_node(node) && !explicit_roots.contains(*cid))
        .map(|(cid, _)| cid.clone())
        .collect();
    let subject = closure.without_nodes(&eval_node_cids);
    build_audit(dag, &subject, &all_nodes, "closure", roots, policy)
}

/// Audit every non-evaluation DAG node in the store under a [`WarrantPolicy`].
pub fn audit_store(dag: &Dag, policy: &WarrantPolicy) -> Result<AuditReport, EvalError> {
    policy.validate()?;
    let all_nodes = World::all(dag)?;
    let eval_node_cids: BTreeSet<String> = all_nodes
        .nodes()
        .iter()
        .filter(|(_, node)| is_evaluation_node(node))
        .map(|(cid, _)| cid.clone())
        .collect();
    let subject = all_nodes.without_nodes(&eval_node_cids);
    build_audit(dag, &subject, &all_nodes, "store", &[], policy)
}

fn qualify_receipt(
    dag: &Dag,
    eval_node_cid: &str,
    eval_node: &DagNode,
    target_node: &DagNode,
    policy: &WarrantPolicy,
) -> Result<EvaluationEntry, EvalError> {
    let raw = dag.cas.get(&eval_node.output_cid).map_err(DagError::from)?;
    let eval = match Evaluation::from_bytes(&raw) {
        Ok(e) => e,
        Err(err) => {
            return Ok(EvaluationEntry {
                node_cid: eval_node_cid.to_string(),
                eval_cid: eval_node.output_cid.as_str().to_string(),
                verifier_class: VerifierClass::Model,
                verifier_id: "unknown".to_string(),
                verdict: Verdict::Inconclusive,
                status: ReceiptStatus::Invalid,
                target_edge: None,
                context_cid: None,
                promoted: false,
                summary: String::new(),
                reason: Some(err.to_string()),
            });
        }
    };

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

fn target_cid_for_eval_node(dag: &Dag, node: &DagNode) -> Result<Option<String>, EvalError> {
    if let Some((_, target)) = node.meta.iter().find(|(k, _)| k == "target_node_cid") {
        return Ok(Some(target.clone()));
    }
    // Fallback: inspect payload if role=evaluation omitted the meta hint.
    let raw = dag.cas.get(&node.output_cid).map_err(DagError::from)?;
    if let Ok(eval) = Evaluation::from_bytes(&raw) {
        return Ok(Some(eval.target_node_cid));
    }
    Ok(None)
}

fn build_audit(
    dag: &Dag,
    subject: &World,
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
        let Some(target_cid) = target_cid_for_eval_node(dag, eval_node)? else {
            continue;
        };
        let Some(target_node) = subject.nodes().get(&target_cid) else {
            continue;
        };
        let entry = qualify_receipt(dag, eval_cid, eval_node, target_node, policy)?;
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

    let labelling =
        Labelling::of_with_virtual_attacks(subject, &policy.label_policy, &virtual_attackers);

    let mut counts = AuditCounts::default();
    let mut missing: BTreeSet<String> = BTreeSet::new();
    let mut by_output: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut nodes = Vec::with_capacity(subject.len());

    for (cid, node) in subject.nodes() {
        let nl = labelling.node_label(cid, node);
        missing.extend(nl.support_missing.iter().cloned());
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
    fn naive_audit(
        dag: &Dag,
        subject_nodes: &BTreeMap<String, DagNode>,
        eval_nodes: &[(String, DagNode, Evaluation)],
        policy: &WarrantPolicy,
    ) -> BTreeMap<String, (Label, Warrant, BTreeSet<String>)> {
        let mut by_target: BTreeMap<String, Vec<(String, &Evaluation, ReceiptStatus, bool)>> =
            BTreeMap::new();
        let mut promoted_targets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        for (ev_cid, _, ev) in eval_nodes {
            let Some(target_node) = subject_nodes.get(&ev.target_node_cid) else {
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

        // Build raw support/attack adjacency over subject nodes.
        let mut support_present: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut support_missing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut attackers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for cid in subject_nodes.keys() {
            support_present.insert(cid.clone(), BTreeSet::new());
            support_missing.insert(cid.clone(), BTreeSet::new());
            attackers.insert(cid.clone(), BTreeSet::new());
        }
        for (cid, node) in subject_nodes {
            let ignored = policy.label_policy.ignore_attacks_by.contains(&node.agent);
            for (p, kind) in node.parent_links() {
                let ps = p.as_str().to_string();
                match kind {
                    EdgeKind::Grounds | EdgeKind::Derives => {
                        if subject_nodes.contains_key(&ps) {
                            support_present.get_mut(cid).unwrap().insert(ps);
                        } else {
                            support_missing.get_mut(cid).unwrap().insert(ps);
                        }
                    }
                    EdgeKind::Refutes if !ignored && subject_nodes.contains_key(&ps) => {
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
            for cid in subject_nodes.keys() {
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
            for cid in subject_nodes.keys() {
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
        for cid in subject_nodes.keys() {
            labels.entry(cid.clone()).or_insert(Label::Contested);
        }

        // Compute warrants naively.
        let mut out = BTreeMap::new();
        for cid in subject_nodes.keys() {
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
                    let mut ev = Evaluation::new(
                        target_cid.as_str(),
                        target_out.as_str(),
                        cls,
                        ver_id,
                        verd,
                        vec![],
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
                    eval_nodes.push((rec.node_cid, wnode, ev));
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
                let oracle = naive_audit(&dag, &subject_nodes, &eval_nodes, pol);
                assert_eq!(
                    rep.nodes.len(),
                    oracle.len(),
                    "graph {g_idx} node count mismatch"
                );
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
            for n in &r_noprom.nodes {
                assert_eq!(
                    lbl_v1.label_of(&Cid::from(n.cid.as_str())),
                    Some(n.standing),
                    "graph {g_idx}: empty promote_fail_to_attack diverged from ket.labelling/v1"
                );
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
    }
}
