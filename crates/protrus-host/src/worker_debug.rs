//! Interactive debug sessions of worker and container modules (design 17 §5.4).
//!
//! Protean's `debug.launch` starts a dedicated JDWP worker and moves the module's routes onto it,
//! because the JVM can only enable JDWP at launch. A Protrus worker builds a fresh store for every
//! request, so the module's own worker opens the session: the host relays each debug tool to it
//! over the worker's signed debug channel, and marks the module as debugging so the proxy skips
//! `module.request-timeout-ms` and waits for a reply a breakpoint holds (Protean's
//! `DebugRouteRegistry`). A session ends with the worker that holds it.

use protrus_core::{ModuleId, Revision};
use protrus_runtime_wasm::debug_session::{
    BreakpointSpec, BreakpointWire, DebugStop, DebugStopWire, Resume, WorkerDebugCommand,
    WorkerDebugReply,
};
use protrus_runtime_worker::{WorkerHttpError, WorkerHttpProxy};
use protrus_web::{
    DebugBackend, DebugFuture, DebugSessionSummary, ModuleStatusSource, debug_session_already_open,
    no_debug_session,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long a debug command other than `await_stop` may take.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct RelayedSession {
    module_id: ModuleId,
    revision: Revision,
    worker_session: String,
}

/// The [`DebugBackend`] of worker and container topologies: sessions held by module workers.
pub struct WorkerDebugRelay {
    proxy: Arc<WorkerHttpProxy>,
    modules: Arc<dyn ModuleStatusSource>,
    idle_timeout: Duration,
    sessions: Mutex<BTreeMap<String, RelayedSession>>,
    next: AtomicU64,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl WorkerDebugRelay {
    /// Relays to the workers `proxy` reaches, finding a module's serving revision in `modules`.
    /// `idle_timeout` is `mcp.debug.session-idle-timeout`, which each worker session applies.
    pub fn new(
        proxy: Arc<WorkerHttpProxy>,
        modules: Arc<dyn ModuleStatusSource>,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            proxy,
            modules,
            idle_timeout,
            sessions: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(1),
        }
    }

    async fn send(
        &self,
        module_id: &ModuleId,
        revision: &Revision,
        command: WorkerDebugCommand,
        read_timeout: Duration,
    ) -> Result<WorkerDebugReply, WorkerHttpError> {
        let command = serde_json::to_value(&command).map_err(|_| WorkerHttpError::InvalidRequest)?;
        let proxy = self.proxy.clone();
        let (module_id, revision) = (module_id.clone(), revision.clone());
        let reply = tokio::task::spawn_blocking(move || {
            proxy.debug(&module_id, &revision, &command, read_timeout)
        })
        .await
        .map_err(|error| WorkerHttpError::Target(error.to_string()))??;
        serde_json::from_value(reply).map_err(|error| WorkerHttpError::Target(error.to_string()))
    }

    /// Forgets a session whose worker no longer holds it.
    fn end(&self, session_id: &str) {
        let ended = lock(&self.sessions).remove(session_id);
        if let Some(session) = ended
            && !lock(&self.sessions)
                .values()
                .any(|other| other.module_id == session.module_id)
        {
            self.proxy.set_debugging(&session.module_id, false);
        }
    }

    /// Runs a session command on the worker holding the session. A worker that is gone, or that
    /// no longer knows the session, ends it.
    async fn relay(
        &self,
        session_id: &str,
        command: impl FnOnce(String) -> WorkerDebugCommand,
        read_timeout: Duration,
    ) -> Result<WorkerDebugReply, String> {
        let session = lock(&self.sessions)
            .get(session_id)
            .cloned()
            .ok_or_else(|| no_debug_session(session_id))?;
        let reply = self
            .send(
                &session.module_id,
                &session.revision,
                command(session.worker_session.clone()),
                read_timeout,
            )
            .await;
        match reply {
            Ok(reply) if reply.missing => {
                self.end(session_id);
                Err(no_debug_session(session_id))
            }
            Ok(reply) => match reply.error {
                Some(error) => Err(error),
                None => Ok(reply),
            },
            Err(WorkerHttpError::Unavailable) => {
                self.end(session_id);
                Err(ended(session_id, &session.module_id))
            }
            Err(error) => Err(format!("debug session {session_id}: {error}")),
        }
    }
}

fn ended(session_id: &str, module_id: &ModuleId) -> String {
    format!("debug session {session_id} ended: the worker of module {module_id} is gone")
}

fn stop(reply: WorkerDebugReply) -> Option<Arc<DebugStop>> {
    reply
        .stop
        .map(|stop: DebugStopWire| Arc::new(DebugStop::from(stop)))
}

impl DebugBackend for WorkerDebugRelay {
    fn has_session(&self, session_id: &str) -> bool {
        lock(&self.sessions).contains_key(session_id)
    }

    fn launch<'a>(&'a self, module_id: &'a str) -> DebugFuture<'a, Result<String, String>> {
        Box::pin(async move {
            if let Some((open, _)) = lock(&self.sessions)
                .iter()
                .find(|(_, session)| session.module_id.as_str() == module_id)
            {
                return Err(debug_session_already_open(module_id, open));
            }
            let not_running = || format!("module {module_id} has no running worker");
            let id = ModuleId::parse(module_id).map_err(|_| not_running())?;
            let revision = self
                .modules
                .module(&id)?
                .map(|record| record.revision)
                .ok_or_else(not_running)?;
            let reply = self
                .send(
                    &id,
                    &revision,
                    WorkerDebugCommand::Launch {
                        module_id: module_id.to_owned(),
                        idle_timeout_ms: self.idle_timeout.as_millis().try_into().unwrap_or(u64::MAX),
                    },
                    COMMAND_TIMEOUT,
                )
                .await
                .map_err(|error| match error {
                    WorkerHttpError::Unavailable => not_running(),
                    error => format!("debug-launch {module_id}: {error}"),
                })?;
            let worker_session = match (reply.session_id, reply.open_session_id) {
                (Some(session), _) => session,
                // The worker kept a session the host forgot; take it over.
                (None, Some(open)) => open,
                (None, None) => return Err(format!("debug-launch {module_id}: no session id")),
            };
            let session_id = format!("worker-{}", self.next.fetch_add(1, Ordering::Relaxed));
            lock(&self.sessions).insert(
                session_id.clone(),
                RelayedSession {
                    module_id: id.clone(),
                    revision,
                    worker_session,
                },
            );
            self.proxy.set_debugging(&id, true);
            Ok(session_id)
        })
    }

    fn list(&self) -> DebugFuture<'_, Vec<DebugSessionSummary>> {
        Box::pin(async move {
            let sessions: Vec<(String, RelayedSession)> = lock(&self.sessions)
                .iter()
                .map(|(id, session)| (id.clone(), session.clone()))
                .collect();
            let mut listed = Vec::new();
            for (session_id, session) in sessions {
                let Ok(reply) = self
                    .relay(
                        &session_id,
                        |session_id| WorkerDebugCommand::Status { session_id },
                        COMMAND_TIMEOUT,
                    )
                    .await
                else {
                    continue;
                };
                listed.push(DebugSessionSummary {
                    session_id,
                    module_id: session.module_id.to_string(),
                    idle_ms: reply.idle_ms.unwrap_or(0),
                    paused: reply.paused.unwrap_or(false),
                    last_stop: reply.last_stop,
                });
            }
            listed
        })
    }

    fn set_breakpoint<'a>(
        &'a self,
        session_id: &'a str,
        spec: BreakpointSpec,
    ) -> DebugFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let breakpoint = BreakpointWire::from(&spec);
            self.relay(
                session_id,
                |session_id| WorkerDebugCommand::SetBreakpoint {
                    session_id,
                    breakpoint,
                },
                COMMAND_TIMEOUT,
            )
            .await
            .map(|_| ())
        })
    }

    fn resume<'a>(
        &'a self,
        session_id: &'a str,
        resume: Resume,
    ) -> DebugFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            self.relay(
                session_id,
                |session_id| WorkerDebugCommand::Resume {
                    session_id,
                    resume: resume.word().to_owned(),
                },
                COMMAND_TIMEOUT,
            )
            .await
            .map(|reply| reply.resumed.unwrap_or(false))
        })
    }

    fn await_stop<'a>(
        &'a self,
        session_id: &'a str,
        timeout: Duration,
    ) -> DebugFuture<'a, Result<Option<Arc<DebugStop>>, String>> {
        Box::pin(async move {
            self.relay(
                session_id,
                |session_id| WorkerDebugCommand::AwaitStop {
                    session_id,
                    timeout_ms: timeout.as_millis().try_into().unwrap_or(u64::MAX),
                },
                timeout.saturating_add(COMMAND_TIMEOUT),
            )
            .await
            .map(stop)
        })
    }

    fn current<'a>(
        &'a self,
        session_id: &'a str,
    ) -> DebugFuture<'a, Result<Option<Arc<DebugStop>>, String>> {
        Box::pin(async move {
            self.relay(
                session_id,
                |session_id| WorkerDebugCommand::Current { session_id },
                COMMAND_TIMEOUT,
            )
            .await
            .map(stop)
        })
    }

    fn terminate<'a>(&'a self, session_id: &'a str) -> DebugFuture<'a, ()> {
        Box::pin(async move {
            // Resumes what the session stopped; a worker that is gone has nothing left to resume.
            let _ = self
                .relay(
                    session_id,
                    |session_id| WorkerDebugCommand::Terminate { session_id },
                    COMMAND_TIMEOUT,
                )
                .await;
            self.end(session_id);
        })
    }
}

/// The sessions of a host that mixes isolation modes (design 30 D10): `debug.launch` opens the
/// session where the module runs, in this process for an `in-process` module and in its worker
/// otherwise. Every later tool goes to the side that holds the session id (`wasm-…` in this
/// process, `worker-…` relayed), so the two sets never collide.
pub struct ModeRoutedDebugBackend {
    modes: Arc<protrus_core::IsolationModes>,
    in_process: Arc<dyn DebugBackend>,
    worker: Arc<dyn DebugBackend>,
}

impl ModeRoutedDebugBackend {
    pub fn new(
        modes: Arc<protrus_core::IsolationModes>,
        in_process: Arc<dyn DebugBackend>,
        worker: Arc<dyn DebugBackend>,
    ) -> Self {
        Self {
            modes,
            in_process,
            worker,
        }
    }

    fn holding(&self, session_id: &str) -> &Arc<dyn DebugBackend> {
        if self.in_process.has_session(session_id) {
            &self.in_process
        } else {
            &self.worker
        }
    }
}

impl DebugBackend for ModeRoutedDebugBackend {
    fn has_session(&self, session_id: &str) -> bool {
        self.in_process.has_session(session_id) || self.worker.has_session(session_id)
    }

    fn launch<'a>(&'a self, module_id: &'a str) -> DebugFuture<'a, Result<String, String>> {
        let mode = ModuleId::parse(module_id)
            .ok()
            .and_then(|id| self.modes.mode_of(&id));
        if mode.as_deref() == Some(protrus_core::IN_PROCESS_MODE) {
            self.in_process.launch(module_id)
        } else {
            self.worker.launch(module_id)
        }
    }

    fn list(&self) -> DebugFuture<'_, Vec<DebugSessionSummary>> {
        Box::pin(async move {
            let mut sessions = self.in_process.list().await;
            sessions.extend(self.worker.list().await);
            sessions
        })
    }

    fn set_breakpoint<'a>(
        &'a self,
        session_id: &'a str,
        spec: BreakpointSpec,
    ) -> DebugFuture<'a, Result<(), String>> {
        self.holding(session_id).set_breakpoint(session_id, spec)
    }

    fn resume<'a>(
        &'a self,
        session_id: &'a str,
        resume: Resume,
    ) -> DebugFuture<'a, Result<bool, String>> {
        self.holding(session_id).resume(session_id, resume)
    }

    fn await_stop<'a>(
        &'a self,
        session_id: &'a str,
        timeout: Duration,
    ) -> DebugFuture<'a, Result<Option<Arc<DebugStop>>, String>> {
        self.holding(session_id).await_stop(session_id, timeout)
    }

    fn current<'a>(
        &'a self,
        session_id: &'a str,
    ) -> DebugFuture<'a, Result<Option<Arc<DebugStop>>, String>> {
        self.holding(session_id).current(session_id)
    }

    fn terminate<'a>(&'a self, session_id: &'a str) -> DebugFuture<'a, ()> {
        self.holding(session_id).terminate(session_id)
    }
}
