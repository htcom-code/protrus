use protrus_core::{DesiredState, ModuleId, ModuleRecord, ObservedState, Revision, RuntimeBackend};
use protrus_runtime_wasm::{WasmArtifact, WasmBackend};
use std::{collections::BTreeSet, env, fs};

fn main() {
    let path = env::args()
        .nth(1)
        .expect("usage: tinygo_core_smoke <core.wasm>");
    let backend = WasmBackend::new(20_000).expect("create runtime");
    backend.register_artifact(
        "tinygo-core",
        WasmArtifact {
            bytes: fs::read(path).expect("read core wasm"),
            declared_capabilities: BTreeSet::new(),
        },
    );
    let record = ModuleRecord {
        module_id: ModuleId::parse("tinygo-golden").expect("valid module id"),
        revision: Revision(1),
        scope: None,
        artifact_digest: "tinygo-core".into(),
        dependency_generations: vec![],
        provided_generation: None,
        observed_binding: None,
        sticky_reason: None,
        routes: vec![],
        pending_cleanup: vec![],
        desired_state: DesiredState::Active,
        observed_state: ObservedState::Absent,
    };
    backend.prepare(&record).expect("prepare tinygo module");
    backend.verify(&record).expect("verify tinygo module");
    backend.activate(&record).expect("activate tinygo module");
    assert_eq!(
        backend.invoke_version(&record.module_id, 20_000).unwrap(),
        7
    );
}
