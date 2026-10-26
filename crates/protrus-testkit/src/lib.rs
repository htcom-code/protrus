//! Deterministic P0/P1 fixtures.  Production runtimes must not depend on this crate.
pub mod backend_matrix;

use protrus_core::{ModuleRecord, RuntimeBackend, RuntimeError};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailurePoint {
    Prepare,
    Verify,
    Activate,
    Stop,
}

#[derive(Default)]
pub struct FixtureBackend {
    failure: Mutex<Option<FailurePoint>>,
    events: Mutex<Vec<&'static str>>,
}
impl FixtureBackend {
    pub fn fail_at(&self, point: FailurePoint) {
        *self.failure.lock().expect("fixture lock is not poisoned") = Some(point);
    }
    pub fn events(&self) -> Vec<&'static str> {
        self.events
            .lock()
            .expect("fixture lock is not poisoned")
            .clone()
    }
    fn run(&self, point: FailurePoint, name: &'static str) -> Result<(), RuntimeError> {
        self.events
            .lock()
            .expect("fixture lock is not poisoned")
            .push(name);
        if *self.failure.lock().expect("fixture lock is not poisoned") == Some(point) {
            Err(RuntimeError {
                phase: name,
                message: "injected fixture failure".into(),
            })
        } else {
            Ok(())
        }
    }
}
impl RuntimeBackend for FixtureBackend {
    fn prepare(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
        self.run(FailurePoint::Prepare, "prepare")
    }
    fn verify(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
        self.run(FailurePoint::Verify, "verify")
    }
    fn activate(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
        self.run(FailurePoint::Activate, "activate")
    }
    fn drain_and_stop(&self, _: &ModuleRecord) -> Result<(), RuntimeError> {
        self.run(FailurePoint::Stop, "stop")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protrus_core::{DesiredState, ModuleId, ObservedState, Revision};
    fn record() -> ModuleRecord {
        ModuleRecord {
            module_id: ModuleId::parse("fixture").unwrap(),
            revision: Revision(1),
            scope: None,
            artifact_digest: "sha256:fixture".into(),
            dependency_generations: vec![],
            provided_generation: None,
            observed_binding: None,
            sticky_reason: None,
            routes: vec![],
            pending_cleanup: vec![],
            desired_state: DesiredState::Active,
            observed_state: ObservedState::Preparing,
        }
    }
    #[test]
    fn fixture_records_lifecycle_and_injects_a_failure() {
        let backend = FixtureBackend::default();
        backend.fail_at(FailurePoint::Verify);
        backend.prepare(&record()).unwrap();
        assert!(backend.verify(&record()).is_err());
        backend.drain_and_stop(&record()).unwrap();
        assert_eq!(backend.events(), ["prepare", "verify", "stop"]);
    }
}
