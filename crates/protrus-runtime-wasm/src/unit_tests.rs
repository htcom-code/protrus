//! Promotion gate 1 (Protean `ModuleTestRunner`): runs the unit tests a module component bundles
//! through its `protrus:module/tests` export, before the candidate is prepared (design 04 §3.2).
//!
//! Each test runs in a fresh instance of the signed component, as JUnit creates a fresh test
//! instance per test, and nothing it does reaches a deployment: the host imports are stubs.
//! `config.get` answers `none`, `control.cancelled` answers `false`, `observe.log` lines are
//! collected as the test output, and every other import (bridge, db, streams) traps when called,
//! the way a unit test cannot reach a database or a bridged service.

use crate::shared_lib::{LinkedSharedLib, link_shared_libs};
use std::sync::{Arc, Mutex};
use wasmtime::component::types::ComponentItem;
use wasmtime::component::{Component, Linker, Val};
use wasmtime::{Config, Engine, Store};

/// The interface a component exports to bundle its unit tests:
/// `run: func(name: string) -> result<_, string>`, one call per test name.
pub const TESTS_INTERFACE: &str = "protrus:module/tests";

/// Fuel one test may burn before it is stopped, so a test that never returns cannot hold the
/// deploy forever (Protean's JUnit run has no limit; a Wasm guest loop would never yield).
pub const TEST_FUEL: u64 = 2_000_000_000;

/// What the bundled tests did (Protean `ModuleTestRunner.Result`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ComponentTestRun {
    pub succeeded: u64,
    pub failed: u64,
    /// `<name>: <reason>` for each failed test, the reason being the test's error message or the
    /// trap with its Wasm backtrace (Protean reports the stack trace).
    pub failures: Vec<String>,
    /// The `observe.log` lines the tests wrote, only when `capture_output` is on.
    pub output: String,
}

struct TestState {
    output: Option<Arc<Mutex<String>>>,
}

/// Runs each named test in a fresh instance of `component`, linking `libs` first as a deploy
/// would. An `Err` means the tests could not run at all: the component does not compile or
/// instantiate, or it does not export [`TESTS_INTERFACE`].
pub fn run_component_tests(
    component: &[u8],
    libs: &[LinkedSharedLib],
    tests: &[String],
    capture_output: bool,
) -> Result<ComponentTestRun, String> {
    let mut config = Config::new();
    config.consume_fuel(true);
    let engine = Engine::new(&config).map_err(|error| error.to_string())?;
    let component = Component::new(&engine, component)
        .map_err(|error| format!("test component does not compile: {error}"))?;
    let interface = tests_export(&engine, &component)?;
    let output = capture_output.then(|| Arc::new(Mutex::new(String::new())));
    let mut run = ComponentTestRun::default();
    for name in tests {
        match run_one(&engine, &component, libs, &interface, name, output.clone()) {
            Ok(Ok(())) => run.succeeded += 1,
            Ok(Err(reason)) => {
                run.failed += 1;
                run.failures.push(format!("{name}: {reason}"));
            }
            Err(error) => return Err(error),
        }
    }
    if let Some(output) = output {
        run.output = output.lock().map(|text| text.clone()).unwrap_or_default();
    }
    Ok(run)
}

/// The exported name of the tests interface, whatever its package version.
fn tests_export(engine: &Engine, component: &Component) -> Result<String, String> {
    component
        .component_type()
        .exports(engine)
        .map(|(name, _)| name.to_owned())
        .find(|name| {
            name == TESTS_INTERFACE || name.starts_with(&format!("{TESTS_INTERFACE}@"))
        })
        .ok_or_else(|| {
            format!("the component does not export {TESTS_INTERFACE}, so its unit tests cannot run")
        })
}

/// `Ok(Ok(()))` passed, `Ok(Err(reason))` failed, `Err` could not run.
fn run_one(
    engine: &Engine,
    component: &Component,
    libs: &[LinkedSharedLib],
    interface: &str,
    name: &str,
    output: Option<Arc<Mutex<String>>>,
) -> Result<Result<(), String>, String> {
    let mut store = Store::new(engine, TestState { output });
    store
        .set_fuel(TEST_FUEL)
        .map_err(|error| error.to_string())?;
    let mut linker = Linker::<TestState>::new(engine);
    link_shared_libs(engine, &mut linker, &mut store, libs)?;
    stub_host_imports(engine, component, &mut linker)?;
    linker
        .define_unknown_imports_as_traps(component)
        .map_err(|error| error.to_string())?;
    let instance = linker
        .instantiate(&mut store, component)
        .map_err(|error| format!("test component does not instantiate: {error}"))?;
    let parent = instance
        .get_export_index(&mut store, None, interface)
        .ok_or_else(|| format!("{interface} is missing"))?;
    let run = instance
        .get_export_index(&mut store, Some(&parent), "run")
        .and_then(|index| instance.get_func(&mut store, index))
        .ok_or_else(|| format!("{interface} does not export run"))?;
    let mut results = [Val::Bool(false)];
    if let Err(trap) = run.call(&mut store, &[Val::String(name.to_owned())], &mut results) {
        return Ok(Err(format!("{trap:?}")));
    }
    Ok(match &results[0] {
        Val::Result(Ok(_)) => Ok(()),
        Val::Result(Err(Some(reason))) => Err(match reason.as_ref() {
            Val::String(message) => message.clone(),
            other => format!("{other:?}"),
        }),
        Val::Result(Err(None)) => Err("test failed".into()),
        other => {
            return Err(format!(
                "{interface}.run must return result<_, string>, returned {other:?}"
            ));
        }
    })
}

/// Defines the host interfaces a unit test may use: `config`, `observe` and `control`, in
/// whichever `protrus:module` version the component imports.
fn stub_host_imports(
    engine: &Engine,
    component: &Component,
    linker: &mut Linker<TestState>,
) -> Result<(), String> {
    for (import, item) in component.component_type().imports(engine) {
        let ComponentItem::ComponentInstance(instance) = item.ty else {
            continue;
        };
        let Some(interface) = import
            .strip_prefix("protrus:module/")
            .map(|rest| rest.split('@').next().unwrap_or(rest))
        else {
            continue;
        };
        let functions: Vec<String> = instance
            .exports(engine)
            .filter(|(_, item)| matches!(item.ty, ComponentItem::ComponentFunc(_)))
            .map(|(name, _)| name.to_owned())
            .collect();
        let mut defined = linker.instance(import).map_err(|error| error.to_string())?;
        for function in functions {
            let stubbed = match (interface, function.as_str()) {
                ("config", "get") => defined.func_new(&function, |_, _, _, results| {
                    results[0] = Val::Option(None);
                    Ok(())
                }),
                ("control", "cancelled") => defined.func_new(&function, |_, _, _, results| {
                    results[0] = Val::Bool(false);
                    Ok(())
                }),
                ("observe", "log") => defined.func_new(&function, |store, _, params, _| {
                    if let Some(output) = &store.data().output {
                        let level = match params.first() {
                            Some(Val::Enum(level)) => level.as_str(),
                            _ => "info",
                        };
                        let message = match params.get(1) {
                            Some(Val::String(message)) => message.as_str(),
                            _ => "",
                        };
                        if let Ok(mut text) = output.lock() {
                            text.push_str(&format!("[{level}] {message}\n"));
                        }
                    }
                    Ok(())
                }),
                ("observe", "event") => defined.func_new(&function, |_, _, _, _| Ok(())),
                _ => continue,
            };
            stubbed.map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}
