//! Interactive debug sessions on Wasm (design 17 §5.3): Protean's `debug.launch`, breakpoints,
//! continue/step, and the stopped frames and locals, over wasmtime's guest debugging.
//!
//! A session belongs to one deployed module. Each new request of that module compiles with
//! `guest_debug` and carries a [`SessionHandler`], which applies the session's breakpoints to the
//! request's store and, at a stop, snapshots the frames and locals and waits for a resume command.

use protrus_core::{ModuleId, Revision};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot};
use wasmtime::{AsContextMut, DebugEvent, DebugHandler, Module, ModulePC, StoreContextMut, Val};

/// Where a breakpoint goes: a source line (DWARF), a function's first instruction, or a byte
/// offset in a core module (the unit of a frame's `offset`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BreakpointSpec {
    /// A source file (its name, or a path suffix) and line; needs DWARF in the module.
    Line {
        file: String,
        line: u32,
    },
    /// A name-section function name, or `func[N]`.
    Function(String),
    Offset {
        module: Option<String>,
        offset: u32,
    },
}

/// Java's `StepDepth`, over Wasm instructions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepDepth {
    Over,
    Into,
    Out,
}

/// What a stopped request does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resume {
    Continue,
    Step(StepDepth),
}

/// One frame of a stop, innermost first, with its Wasm locals rendered as text.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DebugFrame {
    pub index: usize,
    pub module: Option<String>,
    pub function: String,
    pub offset: u32,
    /// Source file name and line, with DWARF.
    pub file: Option<String>,
    pub line: Option<u32>,
    #[serde(skip)]
    pub locals: Vec<String>,
}

/// A request stopped at a breakpoint or step.
#[derive(Clone, Debug, PartialEq)]
pub struct DebugStop {
    pub seq: u64,
    pub module_id: String,
    pub revision: u64,
    pub frames: Vec<DebugFrame>,
}

impl DebugStop {
    /// Where the innermost frame stopped, as `lastStop` shows it: `function file:line` with
    /// DWARF, else `function+0x<offset>`.
    pub fn location(&self) -> String {
        self.frames
            .first()
            .map(|frame| match (&frame.file, frame.line) {
                (Some(file), Some(line)) => format!("{} {file}:{line}", frame.function),
                _ => format!("{}+{:#x}", frame.function, frame.offset),
            })
            .unwrap_or_default()
    }
}

/// A stop as a worker reports it to the host (design 17 §5.4): the frames with their locals.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DebugStopWire {
    pub seq: u64,
    pub module_id: String,
    pub revision: u64,
    pub frames: Vec<DebugFrameWire>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DebugFrameWire {
    pub index: usize,
    pub module: Option<String>,
    pub function: String,
    pub offset: u32,
    pub file: Option<String>,
    pub line: Option<u32>,
    pub locals: Vec<String>,
}

impl From<&DebugStop> for DebugStopWire {
    fn from(stop: &DebugStop) -> Self {
        Self {
            seq: stop.seq,
            module_id: stop.module_id.clone(),
            revision: stop.revision,
            frames: stop
                .frames
                .iter()
                .map(|frame| DebugFrameWire {
                    index: frame.index,
                    module: frame.module.clone(),
                    function: frame.function.clone(),
                    offset: frame.offset,
                    file: frame.file.clone(),
                    line: frame.line,
                    locals: frame.locals.clone(),
                })
                .collect(),
        }
    }
}

impl From<DebugStopWire> for DebugStop {
    fn from(wire: DebugStopWire) -> Self {
        Self {
            seq: wire.seq,
            module_id: wire.module_id,
            revision: wire.revision,
            frames: wire
                .frames
                .into_iter()
                .map(|frame| DebugFrame {
                    index: frame.index,
                    module: frame.module,
                    function: frame.function,
                    offset: frame.offset,
                    file: frame.file,
                    line: frame.line,
                    locals: frame.locals,
                })
                .collect(),
        }
    }
}

/// [`BreakpointSpec`] as a worker command carries it: exactly one of `line` (with `file`),
/// `function` or `offset`, as the `debug.set_breakpoint` arguments give it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BreakpointWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u32>,
}

impl From<&BreakpointSpec> for BreakpointWire {
    fn from(spec: &BreakpointSpec) -> Self {
        let mut wire = Self {
            file: None,
            line: None,
            function: None,
            module: None,
            offset: None,
        };
        match spec {
            BreakpointSpec::Line { file, line } => {
                wire.file = Some(file.clone());
                wire.line = Some(*line);
            }
            BreakpointSpec::Function(function) => wire.function = Some(function.clone()),
            BreakpointSpec::Offset { module, offset } => {
                wire.module = module.clone();
                wire.offset = Some(*offset);
            }
        }
        wire
    }
}

impl TryFrom<BreakpointWire> for BreakpointSpec {
    type Error = String;

    fn try_from(wire: BreakpointWire) -> Result<Self, String> {
        match (wire.line, wire.file, wire.function, wire.offset) {
            (Some(line), Some(file), _, _) => Ok(Self::Line { file, line }),
            (None, _, Some(function), _) => Ok(Self::Function(function)),
            (None, _, None, Some(offset)) => Ok(Self::Offset {
                module: wire.module,
                offset,
            }),
            _ => Err("breakpoint needs file+line, function or offset".into()),
        }
    }
}

impl Resume {
    /// The command word of a worker resume: `continue`, `over`, `into` or `out`.
    pub fn word(self) -> &'static str {
        match self {
            Self::Continue => "continue",
            Self::Step(StepDepth::Over) => "over",
            Self::Step(StepDepth::Into) => "into",
            Self::Step(StepDepth::Out) => "out",
        }
    }

    pub fn from_word(word: &str) -> Option<Self> {
        Some(match word {
            "continue" => Self::Continue,
            "over" => Self::Step(StepDepth::Over),
            "into" => Self::Step(StepDepth::Into),
            "out" => Self::Step(StepDepth::Out),
            _ => return None,
        })
    }
}

/// A debug command the host sends a worker over its debug channel (design 17 §5.4). The worker
/// runs it on its own [`DebugSessions`] with [`serve_worker_debug`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum WorkerDebugCommand {
    Launch { module_id: String, idle_timeout_ms: u64 },
    SetBreakpoint { session_id: String, breakpoint: BreakpointWire },
    Resume { session_id: String, resume: String },
    AwaitStop { session_id: String, timeout_ms: u64 },
    Current { session_id: String },
    Status { session_id: String },
    Terminate { session_id: String },
}

/// A worker's answer to a [`WorkerDebugCommand`]; only the fields of that command are set.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkerDebugReply {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// `launch` on a module that already has a session: that session's id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_session_id: Option<String>,
    /// The worker has no session of that id.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub missing: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop: Option<DebugStopWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_stop: Option<String>,
}

/// Runs `command` on a worker's sessions.
pub async fn serve_worker_debug(
    sessions: &DebugSessions,
    command: WorkerDebugCommand,
) -> WorkerDebugReply {
    let missing = WorkerDebugReply {
        missing: true,
        ..WorkerDebugReply::default()
    };
    let stop = |stop: Option<Arc<DebugStop>>| WorkerDebugReply {
        stop: stop.as_deref().map(DebugStopWire::from),
        ..WorkerDebugReply::default()
    };
    match command {
        WorkerDebugCommand::Launch {
            module_id,
            idle_timeout_ms,
        } => {
            sessions.set_idle_timeout(Duration::from_millis(idle_timeout_ms));
            match sessions.launch(&module_id) {
                Ok(session) => WorkerDebugReply {
                    session_id: Some(session.id.clone()),
                    ..WorkerDebugReply::default()
                },
                Err(open) => WorkerDebugReply {
                    open_session_id: Some(open),
                    ..WorkerDebugReply::default()
                },
            }
        }
        WorkerDebugCommand::SetBreakpoint {
            session_id,
            breakpoint,
        } => {
            let Some(session) = sessions.get(&session_id) else {
                return missing;
            };
            match BreakpointSpec::try_from(breakpoint) {
                Ok(spec) => {
                    session.set_breakpoint(spec);
                    WorkerDebugReply::default()
                }
                Err(error) => WorkerDebugReply {
                    error: Some(error),
                    ..WorkerDebugReply::default()
                },
            }
        }
        WorkerDebugCommand::Resume { session_id, resume } => {
            let Some(session) = sessions.get(&session_id) else {
                return missing;
            };
            match Resume::from_word(&resume) {
                Some(resume) => WorkerDebugReply {
                    resumed: Some(session.resume(resume)),
                    ..WorkerDebugReply::default()
                },
                None => WorkerDebugReply {
                    error: Some(format!("unknown resume: {resume}")),
                    ..WorkerDebugReply::default()
                },
            }
        }
        WorkerDebugCommand::AwaitStop {
            session_id,
            timeout_ms,
        } => match sessions.get(&session_id) {
            Some(session) => stop(session.await_stop(Duration::from_millis(timeout_ms)).await),
            None => missing,
        },
        WorkerDebugCommand::Current { session_id } => match sessions.get(&session_id) {
            Some(session) => stop(session.current()),
            None => missing,
        },
        WorkerDebugCommand::Status { session_id } => match sessions.get(&session_id) {
            Some(session) => WorkerDebugReply {
                idle_ms: Some(session.idle().as_millis().try_into().unwrap_or(u64::MAX)),
                paused: Some(session.paused()),
                last_stop: session.last_stop().map(|stop| stop.location()),
                ..WorkerDebugReply::default()
            },
            None => missing,
        },
        WorkerDebugCommand::Terminate { session_id } => {
            if sessions.terminate(&session_id) {
                WorkerDebugReply::default()
            } else {
                missing
            }
        }
    }
}

struct Paused {
    stop: Arc<DebugStop>,
    resume: oneshot::Sender<Resume>,
}

#[derive(Default)]
struct Stops {
    /// Stopped requests, oldest (the current stop) first.
    paused: VecDeque<Paused>,
    seq: u64,
    /// The last stop `await_stop` returned.
    reported: u64,
    last: Option<Arc<DebugStop>>,
}

/// One module's debug session.
pub struct DebugSession {
    pub id: String,
    pub module_id: String,
    breakpoints: Mutex<Vec<BreakpointSpec>>,
    stops: Mutex<Stops>,
    changed: Notify,
    activity: Mutex<Instant>,
    terminated: AtomicBool,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl DebugSession {
    fn touch(&self) {
        *lock(&self.activity) = Instant::now();
    }

    pub fn idle(&self) -> Duration {
        lock(&self.activity).elapsed()
    }

    /// Applies to requests that start after this call.
    pub fn set_breakpoint(&self, spec: BreakpointSpec) {
        self.touch();
        let mut breakpoints = lock(&self.breakpoints);
        if !breakpoints.contains(&spec) {
            breakpoints.push(spec);
        }
    }

    pub fn breakpoints(&self) -> Vec<BreakpointSpec> {
        lock(&self.breakpoints).clone()
    }

    pub fn paused(&self) -> bool {
        !lock(&self.stops).paused.is_empty()
    }

    /// The current stop: the oldest stopped request.
    pub fn current(&self) -> Option<Arc<DebugStop>> {
        self.touch();
        lock(&self.stops)
            .paused
            .front()
            .map(|paused| paused.stop.clone())
    }

    pub fn last_stop(&self) -> Option<Arc<DebugStop>> {
        lock(&self.stops).last.clone()
    }

    /// Resumes the current stop; `false` when nothing is stopped.
    pub fn resume(&self, resume: Resume) -> bool {
        self.touch();
        let paused = lock(&self.stops).paused.pop_front();
        match paused {
            Some(paused) => {
                let _ = paused.resume.send(resume);
                self.changed.notify_waiters();
                true
            }
            None => false,
        }
    }

    /// The next stop not yet returned here, waiting up to `timeout` for one.
    pub async fn await_stop(&self, timeout: Duration) -> Option<Arc<DebugStop>> {
        self.touch();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.changed.notified();
            {
                let mut stops = lock(&self.stops);
                let reported = stops.reported;
                if let Some(stop) = stops
                    .paused
                    .iter()
                    .map(|paused| paused.stop.clone())
                    .find(|stop| stop.seq > reported)
                {
                    stops.reported = stop.seq;
                    return Some(stop);
                }
            }
            if self.terminated.load(Ordering::Acquire)
                || tokio::time::timeout_at(deadline, notified).await.is_err()
            {
                return None;
            }
        }
    }

    fn push_stop(&self, mut stop: DebugStop) -> Option<(u64, oneshot::Receiver<Resume>)> {
        if self.terminated.load(Ordering::Acquire) {
            return None;
        }
        let (sender, receiver) = oneshot::channel();
        let seq = {
            let mut stops = lock(&self.stops);
            stops.seq += 1;
            stop.seq = stops.seq;
            let stop = Arc::new(stop);
            stops.last = Some(stop.clone());
            stops.paused.push_back(Paused {
                stop,
                resume: sender,
            });
            stops.seq
        };
        self.changed.notify_waiters();
        Some((seq, receiver))
    }

    /// Drops a stop whose request gave up waiting, so it is no longer the current one.
    fn withdraw(&self, seq: u64) {
        lock(&self.stops)
            .paused
            .retain(|paused| paused.stop.seq != seq);
        self.changed.notify_waiters();
    }

    fn terminate(&self) {
        self.terminated.store(true, Ordering::Release);
        let paused: Vec<Paused> = lock(&self.stops).paused.drain(..).collect();
        for paused in paused {
            let _ = paused.resume.send(Resume::Continue);
        }
        self.changed.notify_waiters();
    }
}

/// Parses an ISO-8601 duration as Java's `Duration.parse` reads `mcp.debug.session-idle-timeout`:
/// `PnDTnHnMnS`, seconds possibly fractional (`PT30M`, `PT90S`, `P1DT2H`, `PT0.5S`).
pub fn parse_iso_duration(text: &str) -> Result<Duration, String> {
    let invalid = || format!("invalid ISO-8601 duration: {text}");
    let upper = text.trim().to_ascii_uppercase();
    let rest = upper.strip_prefix('P').ok_or_else(invalid)?;
    let (days, time) = match rest.split_once('T') {
        Some((days, time)) => (days, time),
        None => (rest, ""),
    };
    if days.is_empty() && time.is_empty() {
        return Err(invalid());
    }
    let mut seconds = 0f64;
    if !days.is_empty() {
        let count = days.strip_suffix('D').ok_or_else(invalid)?;
        seconds += count.parse::<f64>().map_err(|_| invalid())? * 86_400.0;
    }
    let mut number = String::new();
    for character in time.chars() {
        let unit = match character {
            'H' => 3_600.0,
            'M' => 60.0,
            'S' => 1.0,
            _ => {
                number.push(character);
                continue;
            }
        };
        seconds += number.parse::<f64>().map_err(|_| invalid())? * unit;
        number.clear();
    }
    if !number.is_empty() || !seconds.is_finite() || seconds < 0.0 {
        return Err(invalid());
    }
    Ok(Duration::from_secs_f64(seconds))
}

/// The host's debug sessions, at most one per module.
pub struct DebugSessions {
    sessions: Mutex<BTreeMap<String, Arc<DebugSession>>>,
    next: AtomicU64,
    idle_timeout: Mutex<Duration>,
}

impl Default for DebugSessions {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(1),
            idle_timeout: Mutex::new(Duration::from_secs(30 * 60)),
        }
    }
}

impl DebugSessions {
    /// `mcp.debug.session-idle-timeout`: how long a request may stay stopped before it resumes
    /// by itself.
    pub fn set_idle_timeout(&self, timeout: Duration) {
        *lock(&self.idle_timeout) = timeout;
    }

    pub fn idle_timeout(&self) -> Duration {
        *lock(&self.idle_timeout)
    }

    /// Opens a session on `module_id`; `Err` names the session already open on it.
    pub fn launch(&self, module_id: &str) -> Result<Arc<DebugSession>, String> {
        let mut sessions = lock(&self.sessions);
        if let Some(open) = sessions
            .values()
            .find(|session| session.module_id == module_id)
        {
            return Err(open.id.clone());
        }
        let id = format!("wasm-{}", self.next.fetch_add(1, Ordering::Relaxed));
        let session = Arc::new(DebugSession {
            id: id.clone(),
            module_id: module_id.to_owned(),
            breakpoints: Mutex::new(Vec::new()),
            stops: Mutex::new(Stops::default()),
            changed: Notify::new(),
            activity: Mutex::new(Instant::now()),
            terminated: AtomicBool::new(false),
        });
        sessions.insert(id, session.clone());
        Ok(session)
    }

    pub fn get(&self, id: &str) -> Option<Arc<DebugSession>> {
        lock(&self.sessions).get(id).cloned()
    }

    pub fn for_module(&self, module_id: &str) -> Option<Arc<DebugSession>> {
        lock(&self.sessions)
            .values()
            .find(|session| session.module_id == module_id)
            .cloned()
    }

    pub fn list(&self) -> Vec<Arc<DebugSession>> {
        lock(&self.sessions).values().cloned().collect()
    }

    /// Resumes every stopped request of the session and forgets it.
    pub fn terminate(&self, id: &str) -> bool {
        let removed = lock(&self.sessions).remove(id);
        match removed {
            Some(session) => {
                session.terminate();
                true
            }
            None => false,
        }
    }
}

/// Wall time a request spent stopped, so its deadline counts only running time.
#[derive(Clone, Default)]
pub(crate) struct PauseClock(Arc<Mutex<(Duration, Option<Instant>)>>);

impl PauseClock {
    pub(crate) fn pause(&self) {
        lock(&self.0).1 = Some(Instant::now());
    }

    pub(crate) fn resume(&self) {
        let mut state = lock(&self.0);
        if let Some(since) = state.1.take() {
            state.0 += since.elapsed();
        }
    }

    /// Stopped time so far, and whether the request is stopped now.
    pub(crate) fn paused(&self) -> (Duration, bool) {
        let state = lock(&self.0);
        let current = state.1.map(|since| since.elapsed()).unwrap_or_default();
        (state.0 + current, state.1.is_some())
    }

    /// Sleeps until `deadline` of running (not stopped) time has passed since `started`, or
    /// `done` turns true.
    pub(crate) fn sleep_past(&self, started: Instant, deadline: Duration, done: &AtomicBool) {
        loop {
            if done.load(Ordering::Acquire) {
                return;
            }
            let (stopped, now_stopped) = self.paused();
            let running = started.elapsed().saturating_sub(stopped);
            if running >= deadline && !now_stopped {
                return;
            }
            let wait = if now_stopped {
                Duration::from_millis(50)
            } else {
                deadline - running
            };
            std::thread::sleep(wait);
        }
    }
}

/// One row range of a DWARF line table, in module PCs.
struct LineRange {
    start: u32,
    end: u32,
    /// The source path as DWARF names it; only its file name is shown (design 08).
    path: String,
    line: u32,
    statement: bool,
}

/// Names, function starts, and the DWARF line table of one core module, read from its bytecode.
#[derive(Default)]
struct CoreModuleInfo {
    imported_functions: u32,
    names: HashMap<u32, String>,
    /// First operator offset of each defined function, by defined index.
    starts: Vec<u32>,
    /// Byte range of each defined function body.
    bodies: Vec<std::ops::Range<u32>>,
    /// Sorted by start; empty without DWARF.
    lines: Vec<LineRange>,
}

fn file_name(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

/// The rows of every line program, as ranges of module PCs. DWARF addresses in Wasm are
/// relative to the code section's contents, which start at `code_start`.
fn line_ranges(
    sections: &HashMap<String, Vec<u8>>,
    code_start: u32,
) -> Result<Vec<LineRange>, gimli::Error> {
    use gimli::{EndianSlice, LittleEndian};
    let dwarf = gimli::Dwarf::load(|id| -> Result<_, gimli::Error> {
        Ok(EndianSlice::new(
            sections.get(id.name()).map(Vec::as_slice).unwrap_or(&[]),
            LittleEndian,
        ))
    })?;
    let mut ranges = Vec::new();
    let mut units = dwarf.units();
    while let Some(header) = units.next()? {
        let unit = dwarf.unit(header)?;
        let Some(program) = unit.line_program.clone() else {
            continue;
        };
        let mut rows = program.rows();
        let mut previous: Option<(u64, String, u32, bool)> = None;
        while let Some((header, row)) = rows.next_row()? {
            if let Some((start, path, line, statement)) = previous.take()
                && row.address() > start
            {
                ranges.push(LineRange {
                    start: code_start + start as u32,
                    end: code_start + row.address() as u32,
                    path,
                    line,
                    statement,
                });
            }
            if row.end_sequence() {
                continue;
            }
            let path = row
                .file(header)
                .and_then(|file| dwarf.attr_string(&unit, file.path_name()).ok())
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default();
            let line = row.line().map_or(0, |line| line.get() as u32);
            previous = Some((row.address(), path, line, row.is_stmt()));
        }
    }
    ranges.sort_by_key(|range| range.start);
    Ok(ranges)
}

impl CoreModuleInfo {
    fn read(bytes: &[u8]) -> Self {
        let mut info = Self::default();
        let mut code_start = 0;
        let mut debug_sections = HashMap::new();
        for payload in wasmparser::Parser::new(0).parse_all(bytes).flatten() {
            match payload {
                wasmparser::Payload::CodeSectionStart { unchecked_range, .. } => {
                    // Only the start offset is used; parse_all has already read the
                    // whole section, so the "unchecked" end bound does not matter here.
                    code_start = unchecked_range.start as u32;
                }
                wasmparser::Payload::ImportSection(imports) => {
                    for import in imports.into_imports().flatten() {
                        if matches!(import.ty, wasmparser::TypeRef::Func(_)) {
                            info.imported_functions += 1;
                        }
                    }
                }
                wasmparser::Payload::CodeSectionEntry(body) => {
                    let range = body.range();
                    let start = body
                        .get_operators_reader()
                        .map(|reader| reader.original_position())
                        .unwrap_or(range.start);
                    info.starts.push(start as u32);
                    info.bodies.push(range.start as u32..range.end as u32);
                }
                wasmparser::Payload::CustomSection(section) => {
                    if section.name().starts_with(".debug_") {
                        debug_sections.insert(section.name().to_owned(), section.data().to_vec());
                    }
                    if let wasmparser::KnownCustom::Name(names) = section.as_known() {
                        for name in names.flatten() {
                            if let wasmparser::Name::Function(map) = name {
                                for naming in map.flatten() {
                                    info.names.insert(naming.index, naming.name.to_owned());
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if !debug_sections.is_empty() {
            info.lines = line_ranges(&debug_sections, code_start).unwrap_or_default();
        }
        info
    }

    /// The source file name and line of `pc`, with DWARF.
    fn location(&self, pc: u32) -> Option<(String, u32)> {
        let index = self.lines.partition_point(|range| range.start <= pc);
        let range = self.lines[..index]
            .iter()
            .rev()
            .find(|range| range.end > pc)?;
        (range.line > 0).then(|| (file_name(&range.path).to_owned(), range.line))
    }

    /// The first PC of each run of `file:line` statements. `file` is a file name or a path
    /// suffix.
    fn line_starts(&self, file: &str, line: u32) -> Vec<u32> {
        let matches = |range: &LineRange| {
            range.line == line
                && (range.path.ends_with(file) || file_name(&range.path) == file_name(file))
        };
        let mut starts = Vec::new();
        let mut previous_end = None;
        for range in self
            .lines
            .iter()
            .filter(|range| matches(range) && range.statement)
        {
            if previous_end != Some(range.start) {
                starts.push(range.start);
            }
            previous_end = Some(range.end);
        }
        starts
    }

    fn function_name(&self, defined: u32) -> String {
        let index = self.imported_functions + defined;
        self.names
            .get(&index)
            .cloned()
            .unwrap_or_else(|| format!("func[{index}]"))
    }

    fn function_start(&self, name: &str) -> Option<u32> {
        (0..self.starts.len() as u32)
            .find(|defined| self.function_name(*defined) == name)
            .map(|defined| self.starts[defined as usize])
    }

    fn contains(&self, offset: u32) -> bool {
        self.bodies.iter().any(|body| body.contains(&offset))
    }
}

/// Where a request is: stack depth, the innermost (module, pc), and its source line.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Position {
    depth: usize,
    top: Option<(u64, u32)>,
    line: Option<(String, u32)>,
}

/// A step in progress: what it does and where it started.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StepPlan {
    depth: StepDepth,
    from: Position,
}

impl StepPlan {
    /// Java steps by line; without DWARF a step is one Wasm instruction.
    fn done(&self, at: &Position) -> bool {
        let moved = match &self.from.line {
            Some(_) => at.line.is_some() && at.line != self.from.line,
            None => true,
        };
        match self.depth {
            StepDepth::Out => at.depth < self.from.depth,
            StepDepth::Over => at.depth < self.from.depth || (at.depth == self.from.depth && moved),
            StepDepth::Into => {
                if at.depth == self.from.depth {
                    moved
                } else {
                    self.from.line.is_none() || at.line.is_some()
                }
            }
        }
    }
}

/// The debug handler of one request's store.
pub(crate) struct SessionHandler<T> {
    session: Arc<DebugSession>,
    module_id: String,
    revision: u64,
    idle_timeout: Duration,
    clock: PauseClock,
    plan: Arc<Mutex<Option<StepPlan>>>,
    /// Resolved breakpoints: (module index in engine, pc).
    breakpoints: Arc<Mutex<Vec<(u64, u32)>>>,
    modules: Arc<Mutex<HashMap<u64, Arc<CoreModuleInfo>>>>,
    data: std::marker::PhantomData<fn() -> T>,
}

impl<T> Clone for SessionHandler<T> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            module_id: self.module_id.clone(),
            revision: self.revision,
            idle_timeout: self.idle_timeout,
            clock: self.clock.clone(),
            plan: self.plan.clone(),
            breakpoints: self.breakpoints.clone(),
            modules: self.modules.clone(),
            data: std::marker::PhantomData,
        }
    }
}

impl<T> SessionHandler<T> {
    pub(crate) fn new(
        session: Arc<DebugSession>,
        module_id: &ModuleId,
        revision: &Revision,
        idle_timeout: Duration,
        clock: PauseClock,
    ) -> Self {
        Self {
            session,
            module_id: module_id.to_string(),
            revision: revision.0,
            idle_timeout,
            clock,
            plan: Arc::new(Mutex::new(None)),
            breakpoints: Arc::new(Mutex::new(Vec::new())),
            modules: Arc::new(Mutex::new(HashMap::new())),
            data: std::marker::PhantomData,
        }
    }

    fn info(&self, module: &Module) -> Arc<CoreModuleInfo> {
        lock(&self.modules)
            .entry(module.debug_index_in_engine())
            .or_insert_with(|| {
                Arc::new(
                    module
                        .debug_bytecode()
                        .map(CoreModuleInfo::read)
                        .unwrap_or_default(),
                )
            })
            .clone()
    }

    /// Patches the session's breakpoints into every core module of an instantiated store.
    pub(crate) fn apply_breakpoints(
        &self,
        mut store: StoreContextMut<'_, T>,
    ) -> Result<(), String> {
        let specs = self.session.breakpoints();
        if specs.is_empty() {
            return Ok(());
        }
        let modules = store.as_context_mut().debug_all_modules();
        let mut resolved = Vec::new();
        for spec in &specs {
            for module in &modules {
                let info = self.info(module);
                let pcs: Vec<u32> = match spec {
                    BreakpointSpec::Line { file, line } => info.line_starts(file, *line),
                    BreakpointSpec::Function(name) => {
                        info.function_start(name).into_iter().collect()
                    }
                    BreakpointSpec::Offset {
                        module: wanted,
                        offset,
                    } => {
                        let named = wanted
                            .as_deref()
                            .is_none_or(|wanted| module.name() == Some(wanted));
                        (named && info.contains(*offset))
                            .then_some(*offset)
                            .into_iter()
                            .collect()
                    }
                };
                resolved.extend(pcs.into_iter().map(|pc| (module.clone(), pc)));
            }
        }
        let Some(mut edit) = store.edit_breakpoints() else {
            return Ok(());
        };
        for (module, pc) in &resolved {
            edit.add_breakpoint(module, ModulePC::new(*pc))
                .map_err(|error| error.to_string())?;
        }
        *lock(&self.breakpoints) = resolved
            .iter()
            .map(|(module, pc)| (module.debug_index_in_engine(), *pc))
            .collect();
        Ok(())
    }

    /// The request's position, without reading locals: this runs at every single-step event.
    fn position(&self, store: &mut StoreContextMut<'_, T>) -> Position {
        let mut position = Position {
            depth: 0,
            top: None,
            line: None,
        };
        let exits: Vec<_> = store.debug_exit_frames().collect();
        for exit in exits {
            let mut frame = Some(exit);
            while let Some(current) = frame {
                if position.depth == 0 {
                    let module = current.module(&mut *store).ok().flatten().cloned();
                    let location = current
                        .wasm_function_index_and_pc(&mut *store)
                        .ok()
                        .flatten();
                    if let (Some(module), Some((_, pc))) = (module, location) {
                        position.top = Some((module.debug_index_in_engine(), pc.raw()));
                        position.line = self.info(&module).location(pc.raw());
                    }
                }
                position.depth += 1;
                frame = current.parent(&mut *store).ok().flatten();
            }
        }
        position
    }

    /// The stack at a stop, innermost first, with each frame's locals.
    fn frames(&self, store: &mut StoreContextMut<'_, T>) -> Vec<DebugFrame> {
        let mut frames = Vec::new();
        let exits: Vec<_> = store.debug_exit_frames().collect();
        for exit in exits {
            let mut frame = Some(exit);
            while let Some(current) = frame {
                let module = current.module(&mut *store).ok().flatten().cloned();
                let location = current
                    .wasm_function_index_and_pc(&mut *store)
                    .ok()
                    .flatten();
                if let (Some(module), Some((defined, pc))) = (module, location) {
                    let info = self.info(&module);
                    let source = info.location(pc.raw());
                    let locals = current
                        .num_locals(&mut *store)
                        .map(|count| {
                            (0..count)
                                .map(|index| {
                                    current
                                        .local(&mut *store, index)
                                        .map(|value| render(&value))
                                        .unwrap_or_else(|error| format!("<{error}>"))
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    frames.push(DebugFrame {
                        index: frames.len(),
                        module: module.name().map(str::to_owned),
                        function: info.function_name(defined.as_u32()),
                        offset: pc.raw(),
                        file: source.as_ref().map(|(file, _)| file.clone()),
                        line: source.map(|(_, line)| line),
                        locals,
                    });
                }
                frame = current.parent(&mut *store).ok().flatten();
            }
        }
        frames
    }
}

/// A Wasm value as `debug.get_variables` shows it.
fn render(value: &Val) -> String {
    match value {
        Val::I32(value) => value.to_string(),
        Val::I64(value) => value.to_string(),
        Val::F32(bits) => f32::from_bits(*bits).to_string(),
        Val::F64(bits) => f64::from_bits(*bits).to_string(),
        Val::V128(value) => format!("{:#034x}", value.as_u128()),
        other => format!("{other:?}"),
    }
}

impl<T: Send + 'static> DebugHandler for SessionHandler<T> {
    type Data = T;

    fn handle(
        &self,
        mut store: StoreContextMut<'_, T>,
        event: DebugEvent<'_>,
    ) -> impl Future<Output = ()> + Send {
        let handler = self.clone();
        let stop = if matches!(event, DebugEvent::Breakpoint)
            && !handler.session.terminated.load(Ordering::Acquire)
        {
            let position = handler.position(&mut store);
            let at_breakpoint = position
                .top
                .is_some_and(|top| lock(&handler.breakpoints).contains(&top));
            let stepped = lock(&handler.plan)
                .as_ref()
                .is_some_and(|plan| plan.done(&position));
            (at_breakpoint || stepped).then(|| (handler.frames(&mut store), position))
        } else {
            None
        };
        if stop.is_some() {
            *lock(&handler.plan) = None;
            if let Some(mut edit) = store.as_context_mut().edit_breakpoints() {
                let _ = edit.single_step(false);
            }
        }
        async move {
            let Some((frames, position)) = stop else {
                return;
            };
            let Some((seq, receiver)) = handler.session.push_stop(DebugStop {
                seq: 0,
                module_id: handler.module_id.clone(),
                revision: handler.revision,
                frames,
            }) else {
                return;
            };
            handler.clock.pause();
            let resume = match tokio::time::timeout(handler.idle_timeout, receiver).await {
                Ok(Ok(resume)) => resume,
                // Idle past the session timeout, or the session went away: run on.
                _ => {
                    handler.session.withdraw(seq);
                    Resume::Continue
                }
            };
            handler.clock.resume();
            let plan = match resume {
                Resume::Continue => None,
                Resume::Step(depth) => Some(StepPlan {
                    depth,
                    from: position,
                }),
            };
            let stepping = plan.is_some();
            *lock(&handler.plan) = plan;
            if stepping && let Some(mut edit) = store.edit_breakpoints() {
                let _ = edit.single_step(true);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stop(function: &str) -> DebugStop {
        DebugStop {
            seq: 0,
            module_id: "hello".into(),
            revision: 1,
            frames: vec![DebugFrame {
                index: 0,
                module: None,
                function: function.into(),
                offset: 0x24,
                file: None,
                line: None,
                locals: vec!["21".into()],
            }],
        }
    }

    #[test]
    fn the_line_table_maps_pcs_to_lines_and_lines_to_their_first_pcs() {
        let range = |start, end, path: &str, line, statement| LineRange {
            start,
            end,
            path: path.into(),
            line,
            statement,
        };
        let info = CoreModuleInfo {
            lines: vec![
                range(0x100, 0x104, "/build/src/lib.rs", 10, true),
                range(0x104, 0x108, "/build/src/lib.rs", 10, false),
                range(0x108, 0x110, "/build/src/lib.rs", 11, true),
                range(0x110, 0x118, "/build/src/lib.rs", 10, true),
                range(0x200, 0x204, "/rustc/library/core/src/option.rs", 10, true),
            ],
            ..CoreModuleInfo::default()
        };
        // Only the file name leaves the module (design 08).
        assert_eq!(info.location(0x106), Some(("lib.rs".into(), 10)));
        assert_eq!(info.location(0x10c), Some(("lib.rs".into(), 11)));
        assert_eq!(info.location(0x150), None);
        // One breakpoint per run of the line's statements; the file matches by name or suffix.
        assert_eq!(info.line_starts("lib.rs", 10), vec![0x100, 0x110]);
        assert_eq!(info.line_starts("src/lib.rs", 11), vec![0x108]);
        assert_eq!(info.line_starts("option.rs", 10), vec![0x200]);
        assert!(
            info.line_starts("lib.rs", 99).is_empty(),
            "no such line: nothing to patch"
        );
    }

    #[test]
    fn steps_go_by_line_with_dwarf_and_by_instruction_without() {
        let at = |depth: usize, line: Option<u32>| Position {
            depth,
            top: None,
            line: line.map(|line| ("lib.rs".to_owned(), line)),
        };
        let plan = |depth, from| StepPlan { depth, from };
        // With lines: over waits for another line in the same frame, or a return.
        let over = plan(StepDepth::Over, at(2, Some(10)));
        assert!(!over.done(&at(2, Some(10))));
        assert!(
            !over.done(&at(2, None)),
            "an instruction without a line is not a line"
        );
        assert!(
            !over.done(&at(3, Some(40))),
            "over does not stop in a callee"
        );
        assert!(over.done(&at(2, Some(11))));
        assert!(over.done(&at(1, Some(5))));
        // Into stops in a callee at its first line; out only after returning.
        let into = plan(StepDepth::Into, at(2, Some(10)));
        assert!(!into.done(&at(3, None)));
        assert!(into.done(&at(3, Some(40))));
        let out = plan(StepDepth::Out, at(2, Some(10)));
        assert!(!out.done(&at(2, Some(11))));
        assert!(out.done(&at(1, Some(5))));
        // Without DWARF a step is one instruction.
        assert!(plan(StepDepth::Over, at(2, None)).done(&at(2, None)));
        assert!(plan(StepDepth::Into, at(2, None)).done(&at(3, None)));
    }

    #[test]
    fn iso_durations_parse_as_java_reads_them() {
        assert_eq!(
            parse_iso_duration("PT30M").unwrap(),
            Duration::from_secs(1800)
        );
        assert_eq!(
            parse_iso_duration("pt90s").unwrap(),
            Duration::from_secs(90)
        );
        assert_eq!(
            parse_iso_duration("P1DT2H").unwrap(),
            Duration::from_secs(93_600)
        );
        assert_eq!(
            parse_iso_duration("PT0.5S").unwrap(),
            Duration::from_millis(500)
        );
        for bad in ["", "30M", "P", "PT", "PT5X", "PT-5S"] {
            assert!(parse_iso_duration(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn a_session_reports_each_stop_once_and_resumes_the_oldest_first() {
        let sessions = DebugSessions::default();
        let session = sessions.launch("hello").unwrap();
        assert_eq!(sessions.launch("hello").err(), Some(session.id.clone()));
        assert!(!session.resume(Resume::Continue), "nothing is stopped");
        assert_eq!(session.await_stop(Duration::from_millis(10)).await, None);

        let (first, mut first_resume) = session.push_stop(stop("a")).unwrap();
        let (_, mut second_resume) = session.push_stop(stop("b")).unwrap();
        assert!(session.paused());
        assert_eq!(session.current().unwrap().seq, first);
        let reported = session.await_stop(Duration::ZERO).await.unwrap();
        assert_eq!(reported.location(), "a+0x24");
        assert_eq!(
            session.await_stop(Duration::ZERO).await.unwrap().location(),
            "b+0x24"
        );
        assert_eq!(
            session.await_stop(Duration::from_millis(10)).await,
            None,
            "both reported"
        );

        assert!(session.resume(Resume::Step(StepDepth::Over)));
        assert_eq!(
            first_resume.try_recv().unwrap(),
            Resume::Step(StepDepth::Over)
        );
        assert_eq!(session.current().unwrap().location(), "b+0x24");
        assert_eq!(session.last_stop().unwrap().location(), "b+0x24");

        // Terminating resumes what is still stopped and forgets the session.
        assert!(sessions.terminate(&session.id));
        assert_eq!(second_resume.try_recv().unwrap(), Resume::Continue);
        assert!(sessions.get(&session.id).is_none());
        assert!(
            session.push_stop(stop("c")).is_none(),
            "a terminated session takes no stops"
        );
        assert!(
            sessions.launch("hello").is_ok(),
            "the module can be debugged again"
        );
    }

    #[tokio::test]
    async fn await_stop_wakes_when_a_request_stops() {
        let sessions = Arc::new(DebugSessions::default());
        let session = sessions.launch("hello").unwrap();
        let waiter = tokio::spawn({
            let session = session.clone();
            async move { session.await_stop(Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        session.push_stop(stop("a")).unwrap();
        assert_eq!(waiter.await.unwrap().unwrap().location(), "a+0x24");
    }

    #[test]
    fn the_deadline_counts_only_running_time() {
        let clock = PauseClock::default();
        let done = AtomicBool::new(false);
        let started = Instant::now();
        clock.pause();
        let resumer = {
            let clock = clock.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(150));
                clock.resume();
            })
        };
        clock.sleep_past(started, Duration::from_millis(50), &done);
        resumer.join().unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "{:?}",
            started.elapsed()
        );
        assert!(clock.paused().0 >= Duration::from_millis(150));
    }
}
