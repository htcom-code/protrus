//! Shared-lib linking (design 17 §4.4): a stored shared lib is a component whose exported
//! interfaces satisfy a module component's imports of the same names, as a Protean shared jar
//! satisfies a module's class references from the parent tier.
//!
//! A lib is instantiated in the module's own store, before the module, with the same host
//! interfaces and the libs declared before it; each function it exports is forwarded into the
//! linker under the export's interface name. Forwarded functions are dynamic, which wasmtime does
//! not type-check at instantiation, so [`preflight_shared_libs`] compares every import the module
//! takes from a lib with the lib's export, structurally, before a revision is accepted.

use std::collections::BTreeMap;
use std::sync::Arc;
use wasmtime::component::types::{ComponentFunc, ComponentItem};
use wasmtime::component::{Component, Linker};
use wasmtime::{Engine, Store};

/// One shared lib linked into a module invocation: its store name and component bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkedSharedLib {
    pub name: String,
    pub bytes: Arc<[u8]>,
}

/// Interface names a lib may not export: the host's own ABI.
const HOST_NAMESPACE: &str = "protrus:";

/// The functions of each interface a lib exports, by interface name.
type Exports = BTreeMap<String, Vec<(String, ComponentFunc)>>;

fn exported_interfaces(
    engine: &Engine,
    lib: &LinkedSharedLib,
    component: &Component,
) -> Result<Exports, String> {
    let mut exports = Exports::new();
    for (name, item) in component.component_type().exports(engine) {
        let ComponentItem::ComponentInstance(instance) = item.ty else {
            continue;
        };
        if name.starts_with(HOST_NAMESPACE) {
            return Err(format!(
                "shared lib {}: export {name} is in the host namespace",
                lib.name
            ));
        }
        let mut functions = Vec::new();
        for (function, item) in instance.exports(engine) {
            match item.ty {
                ComponentItem::ComponentFunc(ty) => {
                    if ty.params().any(|(_, ty)| is_resource(&ty))
                        || ty.results().any(|ty| is_resource(&ty))
                    {
                        return Err(format!(
                            "shared lib {}: {name}.{function} passes a resource, which a shared lib cannot share",
                            lib.name
                        ));
                    }
                    functions.push((function.to_owned(), ty));
                }
                ComponentItem::Resource(_) => {
                    return Err(format!(
                        "shared lib {}: {name} exports resource {function}, which a shared lib cannot share",
                        lib.name
                    ));
                }
                _ => {}
            }
        }
        exports.insert(name.to_owned(), functions);
    }
    if exports.is_empty() {
        return Err(format!("shared lib {}: exports no interface", lib.name));
    }
    Ok(exports)
}

fn is_resource(ty: &wasmtime::component::types::Type) -> bool {
    matches!(
        ty,
        wasmtime::component::types::Type::Own(_) | wasmtime::component::types::Type::Borrow(_)
    )
}

fn compile(engine: &Engine, lib: &LinkedSharedLib) -> Result<Component, String> {
    Component::new(engine, &*lib.bytes).map_err(|error| {
        format!(
            "shared lib {}: component validation failed: {error}",
            lib.name
        )
    })
}

/// Checks, without running anything, that the libs link in their declared order and that every
/// import `module` takes from a lib matches that lib's export. On success `linker` holds a stand-in
/// for each lib export, so the caller's `instantiate_pre(module)` checks the module's other imports.
pub fn preflight_shared_libs<T: 'static>(
    engine: &Engine,
    linker: &mut Linker<T>,
    module: &Component,
    libs: &[LinkedSharedLib],
) -> Result<(), String> {
    let mut provided: BTreeMap<String, (String, Vec<(String, ComponentFunc)>)> = BTreeMap::new();
    for lib in libs {
        let component = compile(engine, lib)?;
        linker.instantiate_pre(&component).map_err(|error| {
            format!("shared lib {}: linker validation failed: {error}", lib.name)
        })?;
        for (interface, functions) in exported_interfaces(engine, lib, &component)? {
            if let Some((other, _)) = provided.get(&interface) {
                return Err(format!(
                    "shared libs {other} and {} both export {interface}",
                    lib.name
                ));
            }
            let mut instance = linker
                .instance(&interface)
                .map_err(|error| format!("shared lib {}: {interface}: {error}", lib.name))?;
            for (function, _) in &functions {
                let name = format!("{interface}.{function}");
                instance
                    .func_new(function, move |_, _, _, _| {
                        Err(wasmtime::Error::msg(format!(
                            "{name} is a preflight stand-in"
                        )))
                    })
                    .map_err(|error| format!("shared lib {}: {interface}: {error}", lib.name))?;
            }
            provided.insert(interface, (lib.name.clone(), functions));
        }
    }
    for (interface, item) in module.component_type().imports(engine) {
        let Some((lib, functions)) = provided.get(interface) else {
            continue;
        };
        let ComponentItem::ComponentInstance(imported) = item.ty else {
            return Err(format!(
                "module import {interface} is not an interface of shared lib {lib}"
            ));
        };
        for (function, item) in imported.exports(engine) {
            let ComponentItem::ComponentFunc(wanted) = item.ty else {
                return Err(format!(
                    "module import {interface}.{function} is not a function of shared lib {lib}"
                ));
            };
            let Some((_, offered)) = functions.iter().find(|(name, _)| name == function) else {
                return Err(format!(
                    "shared lib {lib} does not export {interface}.{function}"
                ));
            };
            let same = wanted
                .params()
                .map(|(_, ty)| ty)
                .eq(offered.params().map(|(_, ty)| ty))
                && wanted.results().eq(offered.results());
            if !same {
                return Err(format!(
                    "module import {interface}.{function} does not match the type shared lib {lib} exports"
                ));
            }
        }
    }
    Ok(())
}

fn export_func<T: 'static>(
    store: &mut Store<T>,
    instance: &wasmtime::component::Instance,
    interface: &str,
    function: &str,
) -> Result<wasmtime::component::Func, String> {
    let parent = instance
        .get_export_index(&mut *store, None, interface)
        .ok_or_else(|| format!("shared lib export {interface} is missing"))?;
    let index = instance
        .get_export_index(&mut *store, Some(&parent), function)
        .ok_or_else(|| format!("shared lib export {interface}.{function} is missing"))?;
    instance
        .get_func(&mut *store, index)
        .ok_or_else(|| format!("shared lib export {interface}.{function} is not a function"))
}

/// Instantiates each lib in `store`, in order, and forwards its exported functions into `linker`
/// for the module instantiated next. For a synchronous store.
pub fn link_shared_libs<T: 'static>(
    engine: &Engine,
    linker: &mut Linker<T>,
    store: &mut Store<T>,
    libs: &[LinkedSharedLib],
) -> Result<(), String> {
    for lib in libs {
        let component = compile(engine, lib)?;
        let instance = linker
            .instantiate(&mut *store, &component)
            .map_err(|error| format!("shared lib {}: instantiation failed: {error}", lib.name))?;
        for (interface, functions) in exported_interfaces(engine, lib, &component)? {
            let mut forwarded = linker
                .instance(&interface)
                .map_err(|error| error.to_string())?;
            for (function, _) in functions {
                let func = export_func(store, &instance, &interface, &function)?;
                forwarded
                    .func_new(&function, move |mut store, _, params, results| {
                        func.call(&mut store, params, results)
                    })
                    .map_err(|error| error.to_string())?;
            }
        }
    }
    Ok(())
}

/// [`link_shared_libs`] for an async store.
pub async fn link_shared_libs_async<T: Send + 'static>(
    engine: &Engine,
    linker: &mut Linker<T>,
    store: &mut Store<T>,
    libs: &[LinkedSharedLib],
) -> Result<(), String> {
    for lib in libs {
        let component = compile(engine, lib)?;
        let instance = linker
            .instantiate_async(&mut *store, &component)
            .await
            .map_err(|error| format!("shared lib {}: instantiation failed: {error}", lib.name))?;
        for (interface, functions) in exported_interfaces(engine, lib, &component)? {
            let mut forwarded = linker
                .instance(&interface)
                .map_err(|error| error.to_string())?;
            for (function, _) in functions {
                let func = export_func(store, &instance, &interface, &function)?;
                forwarded
                    .func_new_async(&function, move |mut store, _, params, results| {
                        Box::new(async move { func.call_async(&mut store, params, results).await })
                    })
                    .map_err(|error| error.to_string())?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmtime::Config;
    use wasmtime::component::Val;

    /// A lib exporting `acme:math/ops` with `add: func(a: u32, b: u32) -> u32`.
    const MATH_LIB: &str = r#"
        (component
          (core module $m
            (func (export "add") (param i32 i32) (result i32)
              local.get 0 local.get 1 i32.add))
          (core instance $i (instantiate $m))
          (func $add (param "a" u32) (param "b" u32) (result u32) (canon lift (core func $i "add")))
          (instance $ops (export "add" (func $add)))
          (export "acme:math/ops" (instance $ops)))
    "#;

    /// A consumer importing `acme:math/ops` and exporting `run: func() -> u32` = add(40, 2).
    const CONSUMER: &str = r#"
        (component
          (import "acme:math/ops" (instance $ops
            (export "add" (func (param "a" u32) (param "b" u32) (result u32)))))
          (core func $add (canon lower (func $ops "add")))
          (core module $m
            (import "ops" "add" (func $add (param i32 i32) (result i32)))
            (func (export "run") (result i32) i32.const 40 i32.const 2 call $add))
          (core instance $host (export "add" (func $add)))
          (core instance $i (instantiate $m (with "ops" (instance $host))))
          (func (export "run") (result u32) (canon lift (core func $i "run"))))
    "#;

    /// A consumer that expects `add` over `u64`.
    const MISMATCHED: &str = r#"
        (component
          (import "acme:math/ops" (instance $ops
            (export "add" (func (param "a" u64) (param "b" u64) (result u64))))))
    "#;

    fn lib(name: &str, wat: &str) -> LinkedSharedLib {
        LinkedSharedLib {
            name: name.into(),
            bytes: wat::parse_str(wat).unwrap().into(),
        }
    }

    fn engine() -> Engine {
        let mut config = Config::new();
        config.wasm_component_model(true);
        // As the production engines: a lib export is called from inside the module's call.
        config.concurrency_support(false);
        Engine::new(&config).unwrap()
    }

    #[test]
    fn a_module_calls_a_lib_export_through_the_sync_linker() {
        let engine = engine();
        let consumer = Component::new(&engine, wat::parse_str(CONSUMER).unwrap()).unwrap();
        let libs = [lib("math", MATH_LIB)];
        preflight_shared_libs(&engine, &mut Linker::<()>::new(&engine), &consumer, &libs).unwrap();
        let mut linker = Linker::new(&engine);
        let mut store = Store::new(&engine, ());
        link_shared_libs(&engine, &mut linker, &mut store, &libs).unwrap();
        let instance = linker.instantiate(&mut store, &consumer).unwrap();
        let run = instance.get_func(&mut store, "run").unwrap();
        let mut results = [Val::U32(0)];
        run.call(&mut store, &[], &mut results).unwrap();
        assert_eq!(results[0], Val::U32(42));
    }

    #[tokio::test]
    async fn a_module_calls_a_lib_export_through_the_async_linker() {
        let engine = engine();
        let consumer = Component::new(&engine, wat::parse_str(CONSUMER).unwrap()).unwrap();
        let libs = [lib("math", MATH_LIB)];
        let mut linker = Linker::new(&engine);
        let mut store = Store::new(&engine, ());
        link_shared_libs_async(&engine, &mut linker, &mut store, &libs)
            .await
            .unwrap();
        let instance = linker
            .instantiate_async(&mut store, &consumer)
            .await
            .unwrap();
        let run = instance.get_func(&mut store, "run").unwrap();
        let mut results = [Val::U32(0)];
        run.call_async(&mut store, &[], &mut results).await.unwrap();
        assert_eq!(results[0], Val::U32(42));
    }

    #[test]
    fn preflight_rejects_a_missing_lib_a_type_mismatch_and_a_host_namespace_export() {
        let engine = engine();
        let consumer = Component::new(&engine, wat::parse_str(CONSUMER).unwrap()).unwrap();
        // Without the lib the module's import stays unsatisfied.
        let mut linker = Linker::<()>::new(&engine);
        preflight_shared_libs(&engine, &mut linker, &consumer, &[]).unwrap();
        assert!(linker.instantiate_pre(&consumer).is_err());

        let mismatched = Component::new(&engine, wat::parse_str(MISMATCHED).unwrap()).unwrap();
        let error = preflight_shared_libs(
            &engine,
            &mut Linker::<()>::new(&engine),
            &mismatched,
            &[lib("math", MATH_LIB)],
        )
        .unwrap_err();
        assert_eq!(
            error,
            "module import acme:math/ops.add does not match the type shared lib math exports"
        );

        let error = preflight_shared_libs(
            &engine,
            &mut Linker::<()>::new(&engine),
            &consumer,
            &[lib("math", MATH_LIB), lib("again", MATH_LIB)],
        )
        .unwrap_err();
        assert_eq!(
            error,
            "shared libs math and again both export acme:math/ops"
        );

        let host = MATH_LIB.replace("acme:math/ops", "protrus:module/config");
        let error = preflight_shared_libs(
            &engine,
            &mut Linker::<()>::new(&engine),
            &consumer,
            &[lib("evil", &host)],
        )
        .unwrap_err();
        assert_eq!(
            error,
            "shared lib evil: export protrus:module/config is in the host namespace"
        );
    }
}

/// Checks a LIBRARY module's component before it is published (design 01 §6): it must compile,
/// export each interface its manifest lists in `exports`, and pass the same rules as a shared lib
/// (no host namespace, no resources), since dependents link it the same way.
pub fn preflight_library(lib: &LinkedSharedLib, declared: &[String]) -> Result<(), String> {
    let engine = Engine::default();
    let component = compile(&engine, lib)?;
    let exports = exported_interfaces(&engine, lib, &component)?;
    for interface in declared {
        if !exports.contains_key(interface) {
            return Err(format!(
                "library {} declares export {interface} but its component does not export it",
                lib.name
            ));
        }
    }
    Ok(())
}
