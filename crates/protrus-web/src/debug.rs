//! The debug surface on Wasm (design 17 §5): Protean's `debug.*` MCP tools where their meaning
//! carries over to a guest trap, over the host's trap store.
//!
//! Java registers its debug tools whenever MCP is on and gates their execution on
//! `protean.mcp.debug.enabled` (`DebugSurfaceState`), before strict-schema checks and the
//! authorizer. Protrus does the same with `debug.frames` (the latest trap's backtrace),
//! `debug.await_stop` (the next trap), and the Wasm-only `debug.traps`. JDI's attach, launch,
//! breakpoints, stepping, evaluate, and redefine have no wasmtime equivalent and are not listed.
use super::{AuthenticatedPrincipal, ControlAuthorizer, jackson_text, mcp_authorize, mcp_tool_ok};
use axum::Router;
use protrus_observe::{GuestTrap, TrapStore};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(super) const MCP_DEBUG_TOOLS: [&str; 3] = ["debug.frames", "debug.await_stop", "debug.traps"];

/// Java's `DebugSurfaceState`: whether debug tools run, and the traps they read.
pub struct DebugSurface {
    enabled: AtomicBool,
    traps: Arc<TrapStore>,
}

impl DebugSurface {
    /// `enabled` is `mcp.debug.enabled` as the host read it at startup.
    pub fn new(traps: Arc<TrapStore>, enabled: bool) -> Self {
        Self {
            enabled: AtomicBool::new(enabled),
            traps,
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }

    /// Java's `DebugSurfaceState.setEnabled`: an embedder may flip it at runtime.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::SeqCst);
    }
}

/// Serves the debug tools over `surface`. Without it, as with Java's null state, every debug
/// call answers `DEBUG_DISABLED`.
pub fn with_debug_surface(router: Router, surface: Arc<DebugSurface>) -> Router {
    router.layer(axum::Extension(surface))
}

/// The detail of Java's `DEBUG_DISABLED` problem.
pub(super) const DEBUG_DISABLED_DETAIL: &str =
    "debug surface disabled (protean.mcp.debug.enabled=false)";

pub(super) fn mcp_debug_tools() -> Vec<Value> {
    let observe = json!({"readOnlyHint": true, "idempotentHint": true, "openWorldHint": false});
    let frame = json!({
        "type": "object",
        "properties": {
            "index": {"type": "integer"},
            "module": {"type": ["string", "null"], "description": "Core module name inside the component."},
            "function": {"type": "string"},
            "offset": {"type": ["integer", "null"], "description": "Byte offset in the core module."},
            "file": {"type": ["string", "null"], "description": "Source file name, with DWARF."},
            "line": {"type": ["integer", "null"], "description": "Source line, with DWARF."}
        },
        "required": ["index", "function"]
    });
    let trap = json!({
        "type": "object",
        "properties": {
            "seq": {"type": "integer"},
            "moduleId": {"type": "string"},
            "revision": {"type": "integer"},
            "epochMillis": {"type": "integer"},
            "trap": {"type": "string"},
            "frames": {"type": "array", "items": frame}
        },
        "required": ["seq", "moduleId", "revision", "epochMillis", "trap", "frames"]
    });
    let id = json!({"type": "string", "description": "Module id."});
    vec![
        json!({
            "name": "debug.frames",
            "title": "Get Frames",
            "description": "Returns the backtrace frames of the module's latest guest trap.",
            "inputSchema": {"type": "object", "properties": {"id": id}, "required": ["id"]},
            "outputSchema": {
                "type": "object",
                "properties": {
                    "frames": {"type": "array", "items": frame},
                    "trap": {"type": ["string", "null"]},
                    "revision": {"type": ["integer", "null"]}
                },
                "required": ["frames"]
            },
            "annotations": observe
        }),
        json!({
            "name": "debug.await_stop",
            "title": "Await Stop",
            "description": "Waits for the module's next guest trap and returns where it stopped.",
            "inputSchema": {
                "type": "object",
                "properties": {"id": id, "timeoutMs": {"type": "integer"}},
                "required": ["id"]
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "stopped": {"type": "boolean"},
                    "trap": {"type": ["string", "null"]},
                    "revision": {"type": ["integer", "null"]},
                    "frames": {"type": "array", "items": frame}
                },
                "required": ["stopped"]
            },
            "annotations": observe
        }),
        json!({
            "name": "debug.traps",
            "title": "List Traps",
            "description": "Lists recent guest traps with their backtraces, newest first, for one module or all.",
            "inputSchema": {
                "type": "object",
                "properties": {"id": id, "limit": {"type": "integer", "description": "At most this many (default 20)."}}
            },
            "outputSchema": {
                "type": "object",
                "properties": {"traps": {"type": "array", "items": trap}},
                "required": ["traps"]
            },
            "annotations": observe
        }),
    ]
}

/// Java's debug tools read required arguments with `str(args, key)`: a missing one is a
/// protocol `INVALID_ARGUMENT`.
fn required(arguments: Option<&Value>, key: &str) -> Result<String, String> {
    arguments
        .and_then(|arguments| arguments.get(key))
        .filter(|value| !value.is_null())
        .and_then(jackson_text)
        .ok_or_else(|| format!("missing required argument: {key}"))
}

fn integer(arguments: Option<&Value>, key: &str, default: i64) -> i64 {
    arguments
        .and_then(|arguments| arguments.get(key))
        .and_then(Value::as_i64)
        .unwrap_or(default)
}

fn stop(trap: Option<&GuestTrap>) -> (String, Value) {
    match trap {
        Some(trap) => {
            let at = trap
                .frames
                .first()
                .map(|frame| format!(" at {}", frame.function))
                .unwrap_or_default();
            (
                format!("{}{at}", trap.trap),
                json!({"stopped": true, "trap": trap.trap, "revision": trap.revision, "frames": trap.frames}),
            )
        }
        None => ("No stop (timeout)".into(), json!({"stopped": false})),
    }
}

/// A debug tool call that passed the gate: authorize (`DEBUG`, target `id`), then run. `Err`
/// is a protocol `INVALID_ARGUMENT`.
pub(super) async fn mcp_debug_call(
    surface: &DebugSurface,
    authorizer: &dyn ControlAuthorizer,
    principal: Option<&AuthenticatedPrincipal>,
    name: &str,
    arguments: Option<&Value>,
) -> Result<Value, String> {
    if let Some(denied) = mcp_authorize(authorizer, principal, name, arguments) {
        return Ok(denied);
    }
    let traps = &surface.traps;
    match name {
        "debug.frames" => {
            let id = required(arguments, "id")?;
            let latest = traps.recent(Some(&id), 0, 1).into_iter().next();
            let structured = match &latest {
                Some(trap) => {
                    json!({"frames": trap.frames, "trap": trap.trap, "revision": trap.revision})
                }
                None => json!({"frames": [], "trap": null, "revision": null}),
            };
            let count = latest.as_ref().map_or(0, |trap| trap.frames.len());
            Ok(mcp_tool_ok(format!("{count} frame(s)"), structured))
        }
        "debug.await_stop" => {
            let id = required(arguments, "id")?;
            let timeout =
                Duration::from_millis(integer(arguments, "timeoutMs", 10_000).max(0) as u64);
            let after = traps.last_seq();
            let deadline = tokio::time::Instant::now() + timeout;
            let trap = loop {
                if let Some(trap) = traps.recent(Some(&id), after, 1).into_iter().next() {
                    break Some(trap);
                }
                if tokio::time::Instant::now() >= deadline {
                    break None;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            };
            let (text, structured) = stop(trap.as_ref());
            Ok(mcp_tool_ok(text, structured))
        }
        "debug.traps" => {
            let id = arguments
                .and_then(|arguments| arguments.get("id"))
                .filter(|value| !value.is_null())
                .and_then(jackson_text);
            let limit = integer(arguments, "limit", 20)
                .clamp(0, protrus_observe::TRAP_CAPACITY as i64) as usize;
            let recent = traps.recent(id.as_deref(), 0, limit);
            Ok(mcp_tool_ok(
                format!("{} trap(s)", recent.len()),
                json!({"traps": recent}),
            ))
        }
        _ => Err(format!("unknown debug tool: {name}")),
    }
}
