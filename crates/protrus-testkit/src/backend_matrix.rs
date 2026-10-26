//! Machine-readable verdict model for the required backend × DB provisioning matrix.
//!
//! A `Skipped` or `Blocked` criterion never satisfies a required cell. Reports are
//! evidence containers; they do not infer a pass from a unit test count. `Partial`
//! records evidence that exists but does not cover the whole criterion or cell.
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const REQUIRED_CRITERIA: [&str; 6] = [
    "route",
    "propagation",
    "reporting",
    "secrets",
    "reconcile",
    "legacy_scenario",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Backend {
    Wasm,
    Worker,
    Oci,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Provisioning {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Partial,
    Fail,
    Blocked,
    Skipped,
    NotApplicable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CriterionResult {
    pub name: String,
    pub verdict: Verdict,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatrixCell {
    pub backend: Backend,
    pub provisioning: Provisioning,
    pub verdict: Verdict,
    pub criteria: Vec<CriterionResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub command: String,
    pub result: Verdict,
    pub summary: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendMatrixReport {
    pub schema_version: u32,
    pub source_revision: String,
    pub recorded_at_utc: String,
    pub environment: String,
    pub fixture_digest: Option<String>,
    #[serde(default)]
    pub commands: Vec<CommandResult>,
    pub cells: Vec<MatrixCell>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MatrixError {
    #[error("backend matrix must contain exactly six unique cells")]
    CellSet,
    #[error("backend matrix report requires source revision, UTC time, and runner environment")]
    Metadata,
    #[error("backend matrix cell {backend:?}/{provisioning:?} must contain each required criterion once")]
    Criteria { backend: Backend, provisioning: Provisioning },
    #[error("backend matrix cell {backend:?}/{provisioning:?} verdict does not match its criteria")]
    Verdict { backend: Backend, provisioning: Provisioning },
}

impl BackendMatrixReport {
    /// Validates the report's shape and prevents a cell from claiming `pass`
    /// while any required criterion is skipped, blocked, failed, or unverified.
    pub fn validate(&self) -> Result<(), MatrixError> {
        if self.source_revision.trim().is_empty()
            || self.recorded_at_utc.trim().is_empty()
            || self.environment.trim().is_empty()
        {
            return Err(MatrixError::Metadata);
        }
        let cells: BTreeSet<_> = self
            .cells
            .iter()
            .map(|cell| (cell.backend, cell.provisioning))
            .collect();
        if self.cells.len() != 6 || cells.len() != 6 {
            return Err(MatrixError::CellSet);
        }
        for cell in &self.cells {
            let criteria: BTreeSet<_> = cell.criteria.iter().map(|item| item.name.as_str()).collect();
            if cell.criteria.len() != REQUIRED_CRITERIA.len()
                || criteria.len() != REQUIRED_CRITERIA.len()
                || REQUIRED_CRITERIA.iter().any(|name| !criteria.contains(name))
            {
                return Err(MatrixError::Criteria {
                    backend: cell.backend,
                    provisioning: cell.provisioning,
                });
            }
            let expected = if cell
                .criteria
                .iter()
                .all(|item| matches!(item.verdict, Verdict::Pass | Verdict::NotApplicable))
                && cell.criteria.iter().any(|item| item.verdict == Verdict::Pass)
            {
                Verdict::Pass
            } else if cell.criteria.iter().any(|item| item.verdict == Verdict::Fail) {
                Verdict::Fail
            } else if cell.criteria.iter().any(|item| item.verdict == Verdict::Blocked) {
                Verdict::Blocked
            } else if cell.criteria.iter().all(|item| item.verdict == Verdict::NotApplicable) {
                Verdict::NotApplicable
            } else if cell.criteria.iter().any(|item| item.verdict == Verdict::Partial) {
                Verdict::Partial
            } else {
                Verdict::Skipped
            };
            if cell.verdict != expected {
                return Err(MatrixError::Verdict {
                    backend: cell.backend,
                    provisioning: cell.provisioning,
                });
            }
            for criterion in &cell.criteria {
                let has_reason = criterion
                    .reason
                    .as_deref()
                    .or(cell.reason.as_deref())
                    .is_some_and(|reason| !reason.trim().is_empty());
                if (criterion.verdict == Verdict::Pass && criterion.evidence.is_empty())
                    || (criterion.verdict != Verdict::Pass && !has_reason)
                {
                    return Err(MatrixError::Criteria {
                        backend: cell.backend,
                        provisioning: cell.provisioning,
                    });
                }
            }
        }
        Ok(())
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    pub fn to_json(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec_pretty(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(backend: Backend, provisioning: Provisioning, criterion_verdict: Verdict) -> MatrixCell {
        let criteria: Vec<_> = REQUIRED_CRITERIA
            .iter()
            .map(|name| CriterionResult {
                name: (*name).into(),
                verdict: criterion_verdict,
                evidence: if criterion_verdict == Verdict::Pass {
                    vec!["fixture assertion".into()]
                } else {
                    vec![]
                },
                reason: (criterion_verdict != Verdict::Pass)
                    .then(|| "fixture criterion did not run".into()),
            })
            .collect();
        MatrixCell {
            backend,
            provisioning,
            verdict: criterion_verdict,
            criteria,
            reason: None,
        }
    }

    fn report() -> BackendMatrixReport {
        BackendMatrixReport {
            schema_version: 1,
            source_revision: "test".into(),
            recorded_at_utc: "2026-10-12T00:00:00Z".into(),
            environment: "fixture".into(),
            fixture_digest: None,
            commands: vec![],
            cells: [Backend::Wasm, Backend::Worker, Backend::Oci]
                .into_iter()
                .flat_map(|backend| {
                    [Provisioning::Off, Provisioning::On]
                        .into_iter()
                        .map(move |provisioning| cell(backend, provisioning, Verdict::Pass))
                })
                .collect(),
        }
    }

    #[test]
    fn matrix_requires_all_six_unique_cells_and_criteria() {
        let matrix = report();
        assert!(matrix.validate().is_ok());
        let mut incomplete = matrix.clone();
        incomplete.cells.pop();
        assert_eq!(incomplete.validate(), Err(MatrixError::CellSet));
        let mut duplicate = matrix;
        duplicate.cells[5] = duplicate.cells[4].clone();
        assert_eq!(duplicate.validate(), Err(MatrixError::CellSet));
    }

    #[test]
    fn required_cell_cannot_pass_with_skipped_or_blocked_criteria() {
        let mut matrix = report();
        matrix.cells[0].criteria[0].verdict = Verdict::Skipped;
        matrix.cells[0].criteria[0].reason = Some("criterion not exercised".into());
        assert_eq!(
            matrix.validate(),
            Err(MatrixError::Verdict { backend: Backend::Wasm, provisioning: Provisioning::Off })
        );
        matrix.cells[0].verdict = Verdict::Skipped;
        assert!(matrix.validate().is_ok());
        matrix.cells[0].criteria[1].verdict = Verdict::Blocked;
        matrix.cells[0].criteria[1].reason = Some("required prerequisite unavailable".into());
        matrix.cells[0].verdict = Verdict::Blocked;
        assert!(matrix.validate().is_ok());
    }

    #[test]
    fn recorded_matrix_snapshot_uses_the_conformance_schema() {
        let bytes = include_bytes!("../../../docs/verification/backend-matrix-2026-10-12.json");
        let matrix = BackendMatrixReport::from_json(bytes).unwrap();
        matrix.validate().unwrap();
        assert_eq!(matrix.cells.len(), 6);
        assert!(!matrix.commands.is_empty());
        assert!(matrix.cells.iter().any(|cell| cell.verdict == Verdict::Blocked));
    }

    #[test]
    fn every_recorded_matrix_snapshot_validates() {
        for bytes in [
            include_bytes!("../../../docs/verification/backend-matrix-2026-10-12.json").as_slice(),
            include_bytes!("../../../docs/verification/backend-matrix-2026-10-19.json").as_slice(),
            include_bytes!("../../../docs/verification/backend-matrix-2026-10-20.json").as_slice(),
        ] {
            BackendMatrixReport::from_json(bytes)
                .unwrap()
                .validate()
                .unwrap();
        }
    }

    #[test]
    fn partial_progress_cannot_claim_pass_or_skip() {
        let mut matrix = report();
        matrix.cells[0].criteria[0].verdict = Verdict::Partial;
        matrix.cells[0].criteria[0].reason = Some("one surface compared".into());
        assert_eq!(
            matrix.validate(),
            Err(MatrixError::Verdict { backend: Backend::Wasm, provisioning: Provisioning::Off })
        );
        matrix.cells[0].verdict = Verdict::Skipped;
        assert!(matrix.validate().is_err());
        matrix.cells[0].verdict = Verdict::Partial;
        assert!(matrix.validate().is_ok());
    }

    #[test]
    fn not_applicable_criteria_do_not_block_a_passing_cell() {
        let mut matrix = report();
        matrix.cells[0].criteria[3].verdict = Verdict::NotApplicable;
        matrix.cells[0].criteria[3].evidence.clear();
        matrix.cells[0].criteria[3].reason = Some("no secret channel on this backend".into());
        assert!(matrix.validate().is_ok());
    }
}
