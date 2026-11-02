//! The debug surface on Wasm (design 17 §5): Protean's `debug.*` MCP tools where their meaning
//! carries over to Wasm.
//!
//! Java registers its debug tools whenever MCP is on and gates their execution on
//! `protean.mcp.debug.enabled` (`DebugSurfaceState`), before strict-schema checks and the
//! authorizer. Protrus does the same with two groups:
//! - guest traps (§5.1): `debug.frames` and `debug.await_stop` by module `id`, and the Wasm-only
//!   `debug.traps`, over the host's trap store;
//! - interactive sessions (§5.3): `debug.launch`, breakpoints, continue/step, and the stopped
//!   frames and locals by `sessionId`, over wasmtime guest debugging.
//!
//! JDI's attach, evaluate, and redefine have no Wasm equivalent and are not listed.
use super::{
    AuthenticatedPrincipal, ControlAuthorizer, jackson_text, mcp_authorize,
    mcp_read_only_annotations, mcp_tool_error, mcp_tool_ok, mcp_tool_text,
};
use axum::Router;
use protrus_observe::{GuestTrap, TrapStore};
use protrus_runtime_wasm::debug_session::{
    BreakpointSpec, DebugSession, DebugSessions, DebugStop, Resume, StepDepth,
};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(super) const MCP_DEBUG_TOOLS: [&str; 10] = [
    "debug.list_sessions",
    "debug.launch",
    "debug.set_breakpoint",
    "debug.continue",
    "debug.step",
    "debug.await_stop",
    "debug.frames",
    "debug.get_variables",
    "debug.terminate",
    "debug.traps",
];

/// Java's `DebugSurfaceState`: whether debug tools run, the traps they read, and the sessions.
pub struct DebugSurface {
    enabled: AtomicBool,
    traps: Arc<TrapStore>,
    sessions: Option<Arc<DebugSessions>>,
}

impl DebugSurface {
    /// `enabled` is `mcp.debug.enabled` as the host read it at startup.
    pub fn new(traps: Arc<TrapStore>, enabled: bool) -> Self {
        Self {
            enabled: AtomicBool::new(enabled),
            traps,
            sessions: None,
        }
    }

    /// Serves the interactive session tools over `sessions`; without them those tools answer
    /// that sessions are not available.
    pub fn with_sessions(mut self, sessions: Arc<DebugSessions>) -> Self {
        self.sessions = Some(sessions);
        self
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

/// Java's `IllegalStateException` text when no request is stopped.
const NOT_STOPPED: &str = "thread is not in a stopped state";

pub(super) fn mcp_debug_tools() -> Vec<Value> {
    let observe = mcp_read_only_annotations();
    let mutate = |idempotent: bool| json!({"readOnlyHint": false, "destructiveHint": false, "idempotentHint": idempotent, "openWorldHint": false});
    let destroy = json!({"readOnlyHint": false, "destructiveHint": true, "idempotentHint": true, "openWorldHint": false});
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
    let session_id = json!({"type": "string", "description": "Debug session id."});
    let session = json!({
        "type": "object",
        "properties": {"sessionId": session_id},
        "required": ["sessionId"]
    });
    vec![
        json!({
            "name": "debug.list_sessions",
            "title": "List Debug Sessions",
            "description": "List of active debug sessions (sessionId, vmName = module id, idle time, paused state, last stop location).",
            "inputSchema": {"type": "object", "properties": {}},
            "outputSchema": {
                "type": "object",
                "properties": {"sessions": {"type": "array", "items": {
                    "type": "object",
                    "properties": {
                        "sessionId": {"type": "string"},
                        "vmName": {"type": "string"},
                        "idleMs": {"type": "integer"},
                        "paused": {"type": "boolean"},
                        "lastStop": {"type": "string"}
                    },
                    "required": ["sessionId", "vmName", "idleMs", "paused"]
                }}},
                "required": ["sessions"]
            },
            "annotations": observe
        }),
        json!({
            "name": "debug.launch",
            "title": "Launch Debug Session",
            "description": "Opens a debug session on a deployed module: its new requests run with guest debugging, stopping at the session's breakpoints.",
            "inputSchema": {"type": "object", "properties": {"id": id}, "required": ["id"]},
            "outputSchema": {
                "type": "object",
                "properties": {
                    "sessionId": {"type": "string"},
                    "vmName": {"type": "string"},
                    "moduleId": {"type": "string"}
                },
                "required": ["sessionId", "vmName", "moduleId"]
            },
            "annotations": mutate(false)
        }),
        json!({
            "name": "debug.set_breakpoint",
            "title": "Set Breakpoint",
            "description": "Sets a breakpoint at file:line (needs DWARF in the module), at a function's first instruction, or at a byte offset in a core module (the offset debug.frames shows). Applies to requests that start afterwards.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sessionId": session_id,
                    "file": {"type": "string", "description": "Source file name, or a path suffix."},
                    "line": {"type": "integer"},
                    "function": {"type": "string", "description": "Function name, or func[N]."},
                    "offset": {"type": "integer", "description": "Byte offset in the core module."},
                    "module": {"type": "string", "description": "Core module name, to pick one for an offset."}
                },
                "required": ["sessionId"]
            },
            "annotations": mutate(true)
        }),
        json!({
            "name": "debug.continue",
            "title": "Continue Execution",
            "description": "Resumes the stopped request.",
            "inputSchema": session,
            "annotations": mutate(false)
        }),
        json!({
            "name": "debug.step",
            "title": "Step",
            "description": "Executes one Wasm instruction (depth: over|into|out) and stops again.",
            "inputSchema": {
                "type": "object",
                "properties": {"sessionId": session_id, "depth": {"type": "string", "description": "over|into|out"}},
                "required": ["sessionId"]
            },
            "outputSchema": {
                "type": "object",
                "properties": {"depth": {"type": "string"}},
                "required": ["depth"]
            },
            "annotations": mutate(false)
        }),
        json!({
            "name": "debug.await_stop",
            "title": "Await Stop",
            "description": "With sessionId, waits for the session's next stop (breakpoint/step); with id, waits for the module's next guest trap. Returns where it stopped.",
            "inputSchema": {
                "type": "object",
                "properties": {"sessionId": session_id, "id": id, "timeoutMs": {"type": "integer"}}
            },
            "outputSchema": {
                "type": "object",
                "properties": {
                    "stopped": {"type": "boolean"},
                    "trap": {"type": ["string", "null"]},
                    "moduleId": {"type": "string"},
                    "revision": {"type": ["integer", "null"]},
                    "function": {"type": "string"},
                    "offset": {"type": "integer"},
                    "file": {"type": ["string", "null"]},
                    "line": {"type": ["integer", "null"]},
                    "frames": {"type": "array", "items": frame}
                },
                "required": ["stopped"]
            },
            "annotations": observe
        }),
        json!({
            "name": "debug.frames",
            "title": "Get Frames",
            "description": "With sessionId, the frames of the stopped request; with id, the backtrace of the module's latest guest trap.",
            "inputSchema": {"type": "object", "properties": {"sessionId": session_id, "id": id}},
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
            "name": "debug.get_variables",
            "title": "Get Variables",
            "description": "Returns the frame's Wasm locals (local<N> → value); Wasm locals have no names.",
            "inputSchema": {
                "type": "object",
                "properties": {"sessionId": session_id, "frame": {"type": "integer", "description": "Frame index (default 0)"}},
                "required": ["sessionId"]
            },
            "outputSchema": {"type": "object", "additionalProperties": {"type": "string"}},
            "annotations": observe
        }),
        json!({
            "name": "debug.terminate",
            "title": "Terminate Debug Session",
            "description": "Terminates the debug session, resuming every request it stopped.",
            "inputSchema": session,
            "annotations": destroy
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
    optional(arguments, key).ok_or_else(|| format!("missing required argument: {key}"))
}

fn optional(arguments: Option<&Value>, key: &str) -> Option<String> {
    arguments
        .and_then(|arguments| arguments.get(key))
        .filter(|value| !value.is_null())
        .and_then(jackson_text)
}

fn integer(arguments: Option<&Value>, key: &str, default: i64) -> i64 {
    arguments
        .and_then(|arguments| arguments.get(key))
        .and_then(Value::as_i64)
        .unwrap_or(default)
}

fn trap_stop(trap: Option<&GuestTrap>) -> (String, Value) {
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

fn session_stop(stop: Option<&DebugStop>) -> (String, Value) {
    match stop {
        Some(stop) => {
            let top = stop.frames.first();
            (
                stop.location(),
                json!({
                    "stopped": true,
                    "moduleId": stop.module_id,
                    "revision": stop.revision,
                    "function": top.map(|frame| frame.function.clone()).unwrap_or_default(),
                    "offset": top.map_or(0, |frame| frame.offset),
                    "file": top.and_then(|frame| frame.file.clone()),
                    "line": top.and_then(|frame| frame.line),
                    "frames": stop.frames,
                }),
            )
        }
        None => ("No stop (timeout)".into(), json!({"stopped": false})),
    }
}

/// Java's `Base.require`: the named session, or the `IllegalStateException` text as `Err`.
fn require(
    surface: &DebugSurface,
    arguments: Option<&Value>,
) -> Result<Result<Arc<DebugSession>, Value>, String> {
    let id = required(arguments, "sessionId")?;
    Ok(surface
        .sessions
        .as_ref()
        .and_then(|sessions| sessions.get(&id))
        .ok_or_else(|| mcp_tool_error(&format!("no debug session: {id}"))))
}

fn sessions(surface: &DebugSurface) -> Result<&Arc<DebugSessions>, Value> {
    surface.sessions.as_ref().ok_or_else(|| {
        mcp_tool_error("interactive debug sessions are not available in this execution mode")
    })
}

/// A debug tool call that passed the gate: authorize (`DEBUG`; Java's target is the `id` of
/// launch and the trap tools, null for a session), then run. `Err` is a protocol
/// `INVALID_ARGUMENT`.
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
    macro_rules! session {
        () => {
            match require(surface, arguments)? {
                Ok(session) => session,
                Err(error) => return Ok(error),
            }
        };
    }
    let traps = &surface.traps;
    match name {
        "debug.list_sessions" => {
            let listed: Vec<Value> = surface
                .sessions
                .iter()
                .flat_map(|sessions| sessions.list())
                .map(|session| {
                    let mut entry = json!({
                        "sessionId": session.id,
                        "vmName": session.module_id,
                        "idleMs": session.idle().as_millis() as u64,
                        "paused": session.paused(),
                    });
                    if let Some(stop) = session.last_stop() {
                        entry["lastStop"] = json!(stop.location());
                    }
                    entry
                })
                .collect();
            Ok(mcp_tool_ok(
                format!("{} debug session(s)", listed.len()),
                json!({"sessions": listed}),
            ))
        }
        "debug.launch" => {
            let id = required(arguments, "id")?;
            let sessions = match sessions(surface) {
                Ok(sessions) => sessions,
                Err(error) => return Ok(error),
            };
            match sessions.launch(&id) {
                Ok(session) => Ok(mcp_tool_ok(
                    format!("debug-launch: {id} → session {}", session.id),
                    json!({"sessionId": session.id, "vmName": id, "moduleId": id}),
                )),
                Err(open) => Ok(mcp_tool_error(&format!(
                    "module {id} already has debug session {open}"
                ))),
            }
        }
        "debug.set_breakpoint" => {
            let session = session!();
            let number = |key: &str| {
                arguments
                    .and_then(|arguments| arguments.get(key))
                    .and_then(Value::as_u64)
            };
            if let Some(line) = number("line") {
                let file = required(arguments, "file")?;
                let line = u32::try_from(line).map_err(|_| format!("line out of range: {line}"))?;
                session.set_breakpoint(BreakpointSpec::Line { file, line });
                return Ok(mcp_tool_text("Breakpoint set".into()));
            }
            let spec = match (optional(arguments, "function"), number("offset")) {
                (Some(function), _) => BreakpointSpec::Function(function),
                (None, Some(offset)) => BreakpointSpec::Offset {
                    module: optional(arguments, "module"),
                    offset: u32::try_from(offset)
                        .map_err(|_| format!("offset out of range: {offset}"))?,
                },
                (None, None) => return Err("missing required argument: line".into()),
            };
            session.set_breakpoint(spec);
            Ok(mcp_tool_text("Breakpoint set".into()))
        }
        "debug.continue" => {
            let session = session!();
            Ok(if session.resume(Resume::Continue) {
                mcp_tool_text("Resumed".into())
            } else {
                mcp_tool_error(NOT_STOPPED)
            })
        }
        "debug.step" => {
            let session = session!();
            let depth = optional(arguments, "depth").unwrap_or_else(|| "over".into());
            let step = match depth.to_ascii_lowercase().as_str() {
                "over" => StepDepth::Over,
                "into" => StepDepth::Into,
                "out" => StepDepth::Out,
                _ => return Err(format!("depth must be over|into|out: {depth}")),
            };
            Ok(if session.resume(Resume::Step(step)) {
                let depth = depth.to_ascii_lowercase();
                mcp_tool_ok(format!("step {depth}"), json!({"depth": depth}))
            } else {
                mcp_tool_error(NOT_STOPPED)
            })
        }
        "debug.await_stop" => {
            let timeout =
                Duration::from_millis(integer(arguments, "timeoutMs", 10_000).max(0) as u64);
            if optional(arguments, "sessionId").is_some() {
                let session = session!();
                let stop = session.await_stop(timeout).await;
                let (text, structured) = session_stop(stop.as_deref());
                return Ok(mcp_tool_ok(text, structured));
            }
            let id = required(arguments, "id")?;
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
            let (text, structured) = trap_stop(trap.as_ref());
            Ok(mcp_tool_ok(text, structured))
        }
        "debug.frames" => {
            if optional(arguments, "sessionId").is_some() {
                let session = session!();
                return Ok(match session.current() {
                    Some(stop) => mcp_tool_ok(
                        format!("{} frame(s)", stop.frames.len()),
                        json!({"frames": stop.frames, "revision": stop.revision}),
                    ),
                    None => mcp_tool_error(NOT_STOPPED),
                });
            }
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
        "debug.get_variables" => {
            let session = session!();
            let index = integer(arguments, "frame", 0);
            let Some(stop) = session.current() else {
                return Ok(mcp_tool_error(NOT_STOPPED));
            };
            let Some(frame) = usize::try_from(index)
                .ok()
                .and_then(|index| stop.frames.get(index))
            else {
                return Ok(mcp_tool_error(&format!("no frame {index}")));
            };
            let variables: Map<String, Value> = frame
                .locals
                .iter()
                .enumerate()
                .map(|(index, value)| (format!("local{index}"), json!(value)))
                .collect();
            Ok(mcp_tool_ok(
                format!("{} variable(s)", variables.len()),
                Value::Object(variables),
            ))
        }
        "debug.terminate" => {
            let id = required(arguments, "sessionId")?;
            if let Some(sessions) = &surface.sessions {
                sessions.terminate(&id);
            }
            Ok(mcp_tool_text("Session terminated".into()))
        }
        "debug.traps" => {
            let id = optional(arguments, "id");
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
