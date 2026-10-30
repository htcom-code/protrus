//! Guest trap capture for the debug surface (design 17 §5): a trap's code and its Wasm backtrace,
//! kept in the invocation's [`TrapStore`] instead of being flattened into the error text.

use protrus_core::ModuleRecord;
use protrus_observe::{GuestFrame, GuestTrap, TraceStore};

/// The trap and backtrace of `error`, when it is a guest trap; `None` for a host or link error.
pub(crate) fn guest_trap(error: &wasmtime::Error) -> Option<(String, Vec<GuestFrame>)> {
    let trap = error.downcast_ref::<wasmtime::Trap>()?;
    // An epoch interrupt is the host's cancellation or deadline, not the guest's fault.
    if *trap == wasmtime::Trap::Interrupt {
        return None;
    }
    let frames = error
        .downcast_ref::<wasmtime::WasmBacktrace>()
        .map(|backtrace| {
            backtrace
                .frames()
                .iter()
                .enumerate()
                .map(|(index, frame)| {
                    let symbol = frame.symbols().first();
                    GuestFrame {
                        index,
                        module: frame.module().name().map(str::to_owned),
                        function: frame
                            .func_name()
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("func[{}]", frame.func_index())),
                        offset: frame.module_offset(),
                        // Only the file's name: DWARF paths are the build machine's (design 08).
                        file: symbol
                            .and_then(|symbol| symbol.file())
                            .map(|file| file.rsplit(['/', '\\']).next().unwrap_or(file).to_owned()),
                        line: symbol.and_then(|symbol| symbol.line()),
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    Some((trap.to_string(), frames))
}

/// Records `error` in `traces`' trap store when it is a guest trap of `record`'s revision.
pub(crate) fn record_trap(
    traces: &TraceStore,
    record: &ModuleRecord,
    epoch_millis: u64,
    error: &wasmtime::Error,
) {
    if let Some((trap, frames)) = guest_trap(error) {
        traces.traps().record(GuestTrap {
            seq: 0,
            module_id: record.module_id.to_string(),
            revision: record.revision.0,
            epoch_millis,
            trap,
            frames,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmtime::component::{Component, Linker};
    use wasmtime::{Config, Engine, Store};

    #[test]
    fn a_guest_trap_keeps_its_code_and_named_frames() {
        let mut config = Config::new();
        config.wasm_component_model(true);
        let engine = Engine::new(&config).unwrap();
        let component = Component::new(
            &engine,
            wat::parse_str(
                r#"(component
                     (core module $m
                       (func $inner (unreachable))
                       (func (export "run") (call $inner)))
                     (core instance $i (instantiate $m))
                     (func (export "run") (canon lift (core func $i "run"))))"#,
            )
            .unwrap(),
        )
        .unwrap();
        let mut store = Store::new(&engine, ());
        let instance = Linker::new(&engine)
            .instantiate(&mut store, &component)
            .unwrap();
        let run = instance.get_func(&mut store, "run").unwrap();
        let error = run.call(&mut store, &[], &mut []).unwrap_err();
        let (trap, frames) = guest_trap(&error).unwrap();
        assert_eq!(trap, wasmtime::Trap::UnreachableCodeReached.to_string());
        let functions: Vec<_> = frames.iter().map(|frame| frame.function.as_str()).collect();
        assert_eq!(functions, ["inner", "func[1]"]);
        assert_eq!(frames[0].index, 0);
        assert!(frames[0].offset.is_some());

        // A host error is not a guest trap.
        assert_eq!(guest_trap(&wasmtime::Error::msg("host failure")), None);
    }
}
