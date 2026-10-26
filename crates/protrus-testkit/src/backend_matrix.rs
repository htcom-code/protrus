//! Machine-readable verdict model for the required backend × DB provisioning matrix.
//!
//! A `Skipped` or `Blocked` criterion never satisfies a required cell. Reports are
//! evidence containers; they do not infer a pass from a unit test count. `Partial`
//! records evidence that exists but does not cover the whole criterion or cell.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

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
#[serde(deny_unknown_fields)]
pub struct CriterionResult {
    pub name: String,
    pub verdict: Verdict,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixCell {
    pub backend: Backend,
    pub provisioning: Provisioning,
    pub verdict: Verdict,
    /// Revision whose run produced this cell's evidence, when it differs from the report's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_revision: Option<String>,
    pub criteria: Vec<CriterionResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Cell-level evidence used by the first recorded report.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_utc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_utc: Option<String>,
    /// Commands that ran for this cell alone; their wall time is the cell's run time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<CommandResult>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandResult {
    pub command: String,
    pub result: Verdict,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_utc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_utc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendMatrixReport {
    pub schema_version: u32,
    pub source_revision: String,
    pub recorded_at_utc: String,
    pub environment: String,
    /// Single fixture digest used by the first recorded report; later reports use `fixture_digests`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fixture_digest: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fixture_digests: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_image_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_verdict: Option<Verdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_reason: Option<String>,
    /// Free-text timing note from hand-written reports that predate per-cell timestamps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_timing: Option<String>,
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
    #[error("backend matrix cell {backend:?}/{provisioning:?} has an incomplete or reversed time range")]
    Timing { backend: Backend, provisioning: Provisioning },
    #[error("backend matrix release verdict claims pass while a cell does not pass")]
    Release,
}

/// The only verdict a cell may record: a failed cell command fails it, otherwise its criteria decide.
pub fn expected_cell_verdict(cell: &MatrixCell) -> Verdict {
    if cell.commands.iter().any(|command| command.result == Verdict::Fail) {
        Verdict::Fail
    } else if cell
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
    }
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
            let expected = expected_cell_verdict(cell);
            if cell.verdict != expected {
                return Err(MatrixError::Verdict {
                    backend: cell.backend,
                    provisioning: cell.provisioning,
                });
            }
            let ranges = std::iter::once((&cell.started_at_utc, &cell.finished_at_utc)).chain(
                cell.commands
                    .iter()
                    .map(|command| (&command.started_at_utc, &command.finished_at_utc)),
            );
            for range in ranges {
                // RFC 3339 UTC timestamps with a fixed `Z` suffix order lexically.
                let valid = match range {
                    (None, None) => true,
                    (Some(started), Some(finished)) => started <= finished,
                    _ => false,
                };
                if !valid {
                    return Err(MatrixError::Timing {
                        backend: cell.backend,
                        provisioning: cell.provisioning,
                    });
                }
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
        if self.release_verdict == Some(Verdict::Pass)
            && self.cells.iter().any(|cell| cell.verdict != Verdict::Pass)
        {
            return Err(MatrixError::Release);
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
            source_revision: None,
            criteria,
            reason: None,
            evidence: vec![],
            started_at_utc: None,
            finished_at_utc: None,
            commands: vec![],
        }
    }

    fn report() -> BackendMatrixReport {
        BackendMatrixReport {
            schema_version: 1,
            source_revision: "test".into(),
            recorded_at_utc: "2026-10-12T00:00:00Z".into(),
            environment: "fixture".into(),
            fixture_digest: None,
            fixture_digests: BTreeMap::new(),
            worker_image_digest: None,
            release_verdict: None,
            release_reason: None,
            validation_timing: None,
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
            include_bytes!("../../../docs/verification/backend-matrix-2026-10-26.json").as_slice(),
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

    fn timed(result: Verdict, started: &str, finished: &str) -> CommandResult {
        CommandResult {
            command: "cargo test".into(),
            result,
            summary: "fixture".into(),
            started_at_utc: Some(started.into()),
            finished_at_utc: Some(finished.into()),
            duration_ms: Some(1),
        }
    }

    #[test]
    fn a_failed_cell_command_fails_the_cell() {
        let mut matrix = report();
        matrix.cells[2].commands = vec![timed(
            Verdict::Fail,
            "2026-10-26T00:00:00Z",
            "2026-10-26T00:00:01Z",
        )];
        assert!(matches!(matrix.validate(), Err(MatrixError::Verdict { .. })));
        matrix.cells[2].verdict = Verdict::Fail;
        assert!(matrix.validate().is_ok());
    }

    #[test]
    fn time_ranges_must_be_complete_and_ordered() {
        let mut matrix = report();
        matrix.cells[0].started_at_utc = Some("2026-10-26T00:00:02Z".into());
        assert!(matches!(matrix.validate(), Err(MatrixError::Timing { .. })));
        matrix.cells[0].finished_at_utc = Some("2026-10-26T00:00:01Z".into());
        assert!(matches!(matrix.validate(), Err(MatrixError::Timing { .. })));
        matrix.cells[0].finished_at_utc = Some("2026-10-26T00:00:03Z".into());
        matrix.cells[0].commands = vec![timed(
            Verdict::Pass,
            "2026-10-26T00:00:02Z",
            "2026-10-26T00:00:03Z",
        )];
        assert!(matrix.validate().is_ok());
    }

    #[test]
    fn release_cannot_pass_over_a_non_passing_cell() {
        let mut matrix = report();
        matrix.release_verdict = Some(Verdict::Pass);
        assert!(matrix.validate().is_ok());
        matrix.cells[1].criteria[0].verdict = Verdict::Skipped;
        matrix.cells[1].criteria[0].reason = Some("not run".into());
        matrix.cells[1].verdict = Verdict::Skipped;
        assert_eq!(matrix.validate(), Err(MatrixError::Release));
    }

    #[test]
    fn unknown_report_fields_are_rejected() {
        let mut json: serde_json::Value =
            serde_json::from_slice(&report().to_json().unwrap()).unwrap();
        json["fixture_digestz"] = serde_json::json!("sha256:typo");
        assert!(BackendMatrixReport::from_json(json.to_string().as_bytes()).is_err());
    }
}
