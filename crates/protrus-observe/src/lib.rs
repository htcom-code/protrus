//! Bounded request-trace storage shared by REST queries and Console SSE deltas.
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

pub const PLATFORM_METRICS_KEY: &str = "(platform)";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestTrace {
    pub seq: u64,
    pub epoch_millis: u64,
    pub method: String,
    pub uri: String,
    pub pattern: Option<String>,
    pub module_id: Option<String>,
    pub status: u16,
    pub latency_ms: u64,
    pub error: Option<String>,
    pub trace_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceInput {
    pub epoch_millis: u64,
    pub method: String,
    pub uri: String,
    pub pattern: Option<String>,
    pub module_id: Option<String>,
    pub status: u16,
    pub latency_ms: u64,
    pub error: Option<String>,
    pub trace_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceQuery {
    pub limit: usize,
    pub module_id: Option<String>,
    pub errors_only: bool,
    pub status: Option<u16>,
    pub min_latency_ms: Option<u64>,
    pub since: Option<u64>,
    pub before_seq: Option<u64>,
}

impl TraceQuery {
    fn matches(&self, trace: &RequestTrace) -> bool {
        self.module_id
            .as_ref()
            .is_none_or(|id| trace.module_id.as_ref() == Some(id))
            && (!self.errors_only || trace.error.is_some() || trace.status >= 500)
            && self.status.is_none_or(|status| trace.status == status)
            && self
                .min_latency_ms
                .is_none_or(|minimum| trace.latency_ms >= minimum)
            && self.since.is_none_or(|since| trace.epoch_millis >= since)
            && self.before_seq.is_none_or(|before| trace.seq < before)
    }
}

struct TraceState {
    next_seq: u64,
    buffer: VecDeque<RequestTrace>,
}

pub struct TraceStore {
    /// Live `trace.enabled`: recorders skip a request while it is off.
    enabled: AtomicBool,
    capacity: AtomicUsize,
    state: Mutex<TraceState>,
    /// Guest traps of the modules whose requests this store records (design 17 §5).
    traps: std::sync::Arc<TrapStore>,
}

/// One Wasm frame of a guest trap's backtrace, innermost first. `file` is the source file's name
/// only (design 08: no build-machine paths), and `file`/`line` need DWARF in the module.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GuestFrame {
    pub index: usize,
    /// The core module's name inside the component, when it has one.
    pub module: Option<String>,
    /// The function's name, or `func[<index>]` without a name section.
    pub function: String,
    /// Byte offset of the trapping instruction in the core module.
    pub offset: Option<usize>,
    pub file: Option<String>,
    pub line: Option<u32>,
}

/// A guest trap as recorded: which module revision, when, the trap, and its frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GuestTrap {
    pub seq: u64,
    pub module_id: String,
    pub revision: u64,
    pub epoch_millis: u64,
    pub trap: String,
    pub frames: Vec<GuestFrame>,
}

/// The guest traps recorded last, newest kept, at most `capacity` of them.
pub struct TrapStore {
    capacity: usize,
    state: Mutex<(u64, VecDeque<GuestTrap>)>,
}

/// How many traps a host keeps across its modules.
pub const TRAP_CAPACITY: usize = 256;

impl TrapStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Mutex::new((0, VecDeque::new())),
        }
    }

    /// Records a trap, giving it the next sequence number; returns that number.
    pub fn record(&self, mut trap: GuestTrap) -> u64 {
        let mut state = self.state.lock().expect("trap store lock is not poisoned");
        state.0 += 1;
        trap.seq = state.0;
        state.1.push_back(trap);
        while state.1.len() > self.capacity {
            state.1.pop_front();
        }
        state.0
    }

    /// The sequence number of the last trap recorded, 0 before any.
    pub fn last_seq(&self) -> u64 {
        self.state.lock().expect("trap store lock is not poisoned").0
    }

    /// Kept traps, newest first, of `module_id` (or every module), after sequence `after`, at
    /// most `limit`.
    pub fn recent(&self, module_id: Option<&str>, after: u64, limit: usize) -> Vec<GuestTrap> {
        let state = self.state.lock().expect("trap store lock is not poisoned");
        state
            .1
            .iter()
            .rev()
            .filter(|trap| trap.seq > after)
            .filter(|trap| module_id.is_none_or(|id| trap.module_id == id))
            .take(limit)
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModuleMetricsSnapshot {
    pub module_id: String,
    pub count: u64,
    pub error_count: u64,
    pub error_rate: f64,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub max_latency_ms: u64,
    pub last_seen_epoch_millis: u64,
}

struct ModuleMetrics {
    count: u64,
    error_count: u64,
    max_latency_ms: u64,
    last_seen_epoch_millis: u64,
    histogram: LatencyHistogram,
}

impl ModuleMetrics {
    fn new(bucket_count: usize) -> Self {
        Self {
            count: 0,
            error_count: 0,
            max_latency_ms: 0,
            last_seen_epoch_millis: 0,
            histogram: LatencyHistogram::new(bucket_count),
        }
    }
    fn observe(&mut self, status: u16, latency_ms: u64, error: Option<&str>, epoch_millis: u64) {
        self.count += 1;
        if error.is_some() || status >= 500 {
            self.error_count += 1;
        }
        self.max_latency_ms = self.max_latency_ms.max(latency_ms);
        self.last_seen_epoch_millis = epoch_millis;
        self.histogram.record(latency_ms);
    }
    fn snapshot(&self, module_id: String) -> ModuleMetricsSnapshot {
        ModuleMetricsSnapshot {
            module_id,
            count: self.count,
            error_count: self.error_count,
            error_rate: if self.count == 0 {
                0.0
            } else {
                self.error_count as f64 / self.count as f64
            },
            p50_latency_ms: self.histogram.percentile(50),
            p95_latency_ms: self.histogram.percentile(95),
            p99_latency_ms: self.histogram.percentile(99),
            max_latency_ms: self.max_latency_ms,
            last_seen_epoch_millis: self.last_seen_epoch_millis,
        }
    }
}

struct LatencyHistogram {
    buckets: Vec<u64>,
}
impl LatencyHistogram {
    fn new(bucket_count: usize) -> Self {
        Self {
            buckets: vec![0; bucket_count.max(2)],
        }
    }
    fn index_of(&self, latency_ms: u64) -> usize {
        if latency_ms < 1 {
            return 0;
        }
        let index = (u64::BITS - latency_ms.leading_zeros()) as usize;
        index.min(self.buckets.len() - 1)
    }
    fn record(&mut self, latency_ms: u64) {
        let index = self.index_of(latency_ms);
        self.buckets[index] += 1;
    }
    fn percentile(&self, percentile: u64) -> u64 {
        let total: u64 = self.buckets.iter().sum();
        if total == 0 {
            return 0;
        }
        let target = (percentile * total).div_ceil(100);
        let mut cumulative = 0;
        for (index, count) in self.buckets.iter().enumerate() {
            cumulative += count;
            if cumulative >= target {
                return if index == 0 {
                    0
                } else if index == self.buckets.len() - 1 {
                    1_u64 << (index - 1)
                } else {
                    1_u64 << index
                };
            }
        }
        1_u64 << (self.buckets.len() - 2)
    }
}

pub struct TraceMetrics {
    /// Live `trace.metrics.enabled` (off by default, as in Protean): gates `observe` only, so rows
    /// aggregated before it was turned off keep being returned.
    enabled: AtomicBool,
    /// `trace.metrics.max-modules` and `trace.metrics.latency-buckets` are FUTURE settings: they
    /// apply to the next module tracked, not to holders that already exist.
    max_modules: AtomicUsize,
    latency_buckets: AtomicUsize,
    by_module: Mutex<BTreeMap<String, ModuleMetrics>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceSummary {
    pub window_ms: u64,
    pub count: u64,
    pub error_count: u64,
    pub error_rate: f64,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub max_latency_ms: u64,
    pub requests_delta_pct: Option<f64>,
    pub error_rate_delta_pp: Option<f64>,
    pub p95_delta_ms: Option<i64>,
    pub active_modules: u64,
    pub modules_by_mode: BTreeMap<String, u64>,
}

struct TraceWindow {
    count: u64,
    error_count: u64,
    error_rate: f64,
    p50: u64,
    p95: u64,
    p99: u64,
    max: u64,
}
impl TraceWindow {
    fn from_traces(traces: impl IntoIterator<Item = RequestTrace>) -> Self {
        let traces: Vec<_> = traces.into_iter().collect();
        if traces.is_empty() {
            return Self {
                count: 0,
                error_count: 0,
                error_rate: 0.0,
                p50: 0,
                p95: 0,
                p99: 0,
                max: 0,
            };
        }
        let error_count = traces
            .iter()
            .filter(|trace| trace.error.is_some() || trace.status >= 500)
            .count() as u64;
        let mut latencies: Vec<_> = traces.iter().map(|trace| trace.latency_ms).collect();
        latencies.sort_unstable();
        let percentile =
            |percent: usize| latencies[(latencies.len() * percent / 100).min(latencies.len() - 1)];
        let count = traces.len() as u64;
        Self {
            count,
            error_count,
            error_rate: error_count as f64 / count as f64,
            p50: percentile(50),
            p95: percentile(95),
            p99: percentile(99),
            max: *latencies.last().unwrap(),
        }
    }
}

impl TraceSummary {
    pub fn from_traces(
        traces: impl IntoIterator<Item = RequestTrace>,
        now_millis: u64,
        window_ms: u64,
        active_modules: u64,
        modules_by_mode: BTreeMap<String, u64>,
    ) -> Self {
        let window_ms = window_ms.max(1_000);
        let current_after = now_millis.saturating_sub(window_ms);
        let previous_after = now_millis.saturating_sub(window_ms.saturating_mul(2));
        let mut current = Vec::new();
        let mut previous = Vec::new();
        for trace in traces {
            if trace.epoch_millis > current_after {
                current.push(trace);
            } else if trace.epoch_millis > previous_after {
                previous.push(trace);
            }
        }
        let current = TraceWindow::from_traces(current);
        let previous = TraceWindow::from_traces(previous);
        let has_previous = previous.count != 0;
        Self {
            window_ms,
            count: current.count,
            error_count: current.error_count,
            error_rate: current.error_rate,
            p50_latency_ms: current.p50,
            p95_latency_ms: current.p95,
            p99_latency_ms: current.p99,
            max_latency_ms: current.max,
            requests_delta_pct: has_previous
                .then(|| (current.count as f64 - previous.count as f64) / previous.count as f64),
            error_rate_delta_pp: has_previous
                .then_some((current.error_rate - previous.error_rate) * 100.0),
            p95_delta_ms: has_previous.then(|| current.p95 as i64 - previous.p95 as i64),
            active_modules,
            modules_by_mode,
        }
    }
}
impl TraceMetrics {
    pub fn new(max_modules: usize, latency_buckets: usize) -> Self {
        Self {
            enabled: AtomicBool::new(false),
            max_modules: AtomicUsize::new(max_modules.max(1)),
            latency_buckets: AtomicUsize::new(latency_buckets.max(2)),
            by_module: Mutex::new(BTreeMap::new()),
        }
    }
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }
    pub fn max_modules(&self) -> usize {
        self.max_modules.load(Ordering::Relaxed)
    }
    pub fn set_max_modules(&self, max_modules: usize) {
        self.max_modules
            .store(max_modules.max(1), Ordering::Relaxed);
    }
    pub fn latency_buckets(&self) -> usize {
        self.latency_buckets.load(Ordering::Relaxed)
    }
    pub fn set_latency_buckets(&self, latency_buckets: usize) {
        self.latency_buckets
            .store(latency_buckets.max(2), Ordering::Relaxed);
    }
    /// Folds one request into its module's aggregates. No-op while metrics are disabled.
    pub fn observe(
        &self,
        module_id: Option<&str>,
        status: u16,
        latency_ms: u64,
        error: Option<&str>,
        epoch_millis: u64,
    ) {
        if !self.enabled() {
            return;
        }
        let key = module_id.unwrap_or(PLATFORM_METRICS_KEY).to_owned();
        let mut metrics = self
            .by_module
            .lock()
            .expect("trace metrics lock is not poisoned");
        if !metrics.contains_key(&key)
            && metrics.len() >= self.max_modules()
            && let Some(oldest) = metrics
                .iter()
                .min_by_key(|(_, value)| value.last_seen_epoch_millis)
                .map(|(key, _)| key.clone())
        {
            metrics.remove(&oldest);
        }
        metrics
            .entry(key)
            .or_insert_with(|| ModuleMetrics::new(self.latency_buckets()))
            .observe(status, latency_ms, error, epoch_millis);
    }
    pub fn snapshot(&self, module_id: Option<&str>) -> Option<ModuleMetricsSnapshot> {
        let key = module_id.unwrap_or(PLATFORM_METRICS_KEY);
        self.by_module
            .lock()
            .expect("trace metrics lock is not poisoned")
            .get(key)
            .map(|metrics| metrics.snapshot(key.to_owned()))
    }
    pub fn snapshots(&self) -> Vec<ModuleMetricsSnapshot> {
        self.by_module
            .lock()
            .expect("trace metrics lock is not poisoned")
            .iter()
            .map(|(key, metrics)| metrics.snapshot(key.clone()))
            .collect()
    }
}

impl TraceStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            enabled: AtomicBool::new(true),
            capacity: AtomicUsize::new(capacity.max(1)),
            state: Mutex::new(TraceState {
                next_seq: 0,
                buffer: VecDeque::new(),
            }),
            traps: std::sync::Arc::new(TrapStore::new(TRAP_CAPACITY)),
        }
    }

    /// The guest traps of the modules recorded here; the debug surface reads them.
    pub fn traps(&self) -> &std::sync::Arc<TrapStore> {
        &self.traps
    }

    pub fn record(&self, input: TraceInput) -> RequestTrace {
        let mut state = self.state.lock().expect("trace store lock is not poisoned");
        state.next_seq += 1;
        let trace = RequestTrace {
            seq: state.next_seq,
            epoch_millis: input.epoch_millis,
            method: input.method,
            uri: input.uri,
            pattern: input.pattern,
            module_id: input.module_id,
            status: input.status,
            latency_ms: input.latency_ms,
            error: input.error,
            trace_id: input.trace_id,
        };
        state.buffer.push_back(trace.clone());
        while state.buffer.len() > self.capacity.load(Ordering::Relaxed) {
            state.buffer.pop_front();
        }
        trace
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    /// Applies the live `trace.capacity` setting and immediately evicts oldest entries.
    pub fn set_capacity(&self, capacity: usize) {
        self.capacity.store(capacity.max(1), Ordering::Relaxed);
        let mut state = self.state.lock().expect("trace store lock is not poisoned");
        while state.buffer.len() > capacity.max(1) {
            state.buffer.pop_front();
        }
    }
    pub fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Returns trace entries after a forward cursor in oldest-first order for SSE deltas.
    pub fn after(&self, after_seq: u64) -> Vec<RequestTrace> {
        self.state
            .lock()
            .expect("trace store lock is not poisoned")
            .buffer
            .iter()
            .filter(|trace| trace.seq > after_seq)
            .cloned()
            .collect()
    }

    /// Returns a bounded point-in-time query in newest-first order.
    pub fn recent(&self, query: TraceQuery) -> Vec<RequestTrace> {
        let limit = query.limit.max(1);
        self.state
            .lock()
            .expect("trace store lock is not poisoned")
            .buffer
            .iter()
            .rev()
            .filter(|trace| query.matches(trace))
            .take(limit)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace(status: u16, module_id: Option<&str>) -> TraceInput {
        TraceInput {
            epoch_millis: 100,
            method: "GET".into(),
            uri: "/notes".into(),
            pattern: Some("/notes".into()),
            module_id: module_id.map(str::to_owned),
            status,
            latency_ms: 3,
            error: (status >= 500).then(|| "failure".into()),
            trace_id: Some("trace".into()),
        }
    }

    #[test]
    fn bounded_store_queries_newest_first_and_deltas_oldest_first() {
        let store = TraceStore::new(2);
        store.record(trace(200, Some("one")));
        store.record(trace(500, Some("two")));
        store.record(trace(200, Some("two")));
        assert_eq!(
            store
                .after(0)
                .iter()
                .map(|trace| trace.seq)
                .collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(
            store
                .recent(TraceQuery {
                    limit: 10,
                    ..Default::default()
                })
                .iter()
                .map(|trace| trace.seq)
                .collect::<Vec<_>>(),
            [3, 2]
        );
        assert_eq!(
            store
                .recent(TraceQuery {
                    limit: 10,
                    errors_only: true,
                    ..Default::default()
                })
                .iter()
                .map(|trace| trace.seq)
                .collect::<Vec<_>>(),
            [2]
        );
    }

    #[test]
    fn live_capacity_change_immediately_trims_oldest_traces() {
        let store = TraceStore::new(3);
        store.record(trace(200, None));
        store.record(trace(200, None));
        store.record(trace(200, None));
        store.set_capacity(1);
        assert_eq!(store.capacity(), 1);
        assert_eq!(
            store
                .after(0)
                .iter()
                .map(|trace| trace.seq)
                .collect::<Vec<_>>(),
            [3]
        );
    }

    #[test]
    fn serializes_console_compatible_field_names_and_nulls() {
        let store = TraceStore::new(1);
        let mut input = trace(200, None);
        input.pattern = None;
        input.trace_id = None;
        let json = serde_json::to_value(store.record(input)).unwrap();
        assert_eq!(json["epochMillis"], 100);
        assert!(json["moduleId"].is_null());
        assert!(json["traceId"].is_null());
    }

    #[test]
    fn module_metrics_use_bounded_power_of_two_percentiles() {
        let metrics = TraceMetrics::new(2, 5);
        metrics.set_enabled(true);
        metrics.observe(Some("hello"), 200, 1, None, 100);
        metrics.observe(Some("hello"), 500, 5, Some("failure"), 101);
        let snapshot = metrics.snapshot(Some("hello")).unwrap();
        assert_eq!(snapshot.count, 2);
        assert_eq!(snapshot.error_count, 1);
        assert_eq!(snapshot.error_rate, 0.5);
        assert_eq!(snapshot.p50_latency_ms, 2);
        assert_eq!(snapshot.p95_latency_ms, 8);
        assert_eq!(snapshot.max_latency_ms, 5);
        assert_eq!(snapshot.last_seen_epoch_millis, 101);
    }

    #[test]
    fn metrics_aggregate_only_while_enabled_and_keep_earlier_rows() {
        let metrics = TraceMetrics::new(4, 8);
        metrics.observe(Some("hello"), 200, 1, None, 100);
        assert!(
            metrics.snapshots().is_empty(),
            "off by default, as in Protean"
        );
        metrics.set_enabled(true);
        metrics.observe(Some("hello"), 200, 1, None, 101);
        metrics.set_enabled(false);
        metrics.observe(Some("hello"), 200, 1, None, 102);
        assert_eq!(metrics.snapshot(Some("hello")).unwrap().count, 1);
    }

    #[test]
    fn metric_bounds_apply_to_modules_tracked_afterward() {
        let metrics = TraceMetrics::new(4, 8);
        metrics.set_enabled(true);
        metrics.observe(Some("a"), 200, 1, None, 100);
        metrics.observe(Some("b"), 200, 1, None, 101);
        metrics.set_max_modules(1);
        assert_eq!(metrics.snapshots().len(), 2, "existing holders are kept");
        metrics.observe(Some("c"), 200, 1, None, 102);
        let tracked: Vec<_> = metrics
            .snapshots()
            .into_iter()
            .map(|row| row.module_id)
            .collect();
        assert_eq!(tracked, ["b", "c"], "one eviction per newly tracked module");
    }

    #[test]
    fn summary_uses_windows_and_leaves_trends_null_without_a_baseline() {
        let traces = vec![
            RequestTrace {
                seq: 1,
                epoch_millis: 9_500,
                method: "GET".into(),
                uri: "/a".into(),
                pattern: None,
                module_id: None,
                status: 200,
                latency_ms: 10,
                error: None,
                trace_id: None,
            },
            RequestTrace {
                seq: 2,
                epoch_millis: 8_500,
                method: "GET".into(),
                uri: "/b".into(),
                pattern: None,
                module_id: None,
                status: 500,
                latency_ms: 20,
                error: Some("failure".into()),
                trace_id: None,
            },
        ];
        let summary = TraceSummary::from_traces(
            traces,
            10_000,
            1_000,
            2,
            BTreeMap::from([("worker".into(), 2)]),
        );
        assert_eq!(summary.count, 1);
        assert_eq!(summary.error_count, 0);
        assert_eq!(summary.requests_delta_pct, Some(0.0));
        assert_eq!(summary.error_rate_delta_pp, Some(-100.0));
        assert_eq!(summary.p95_delta_ms, Some(-10));
        let empty = TraceSummary::from_traces(Vec::new(), 10_000, 1_000, 0, BTreeMap::new());
        assert_eq!(empty.requests_delta_pct, None);
        assert_eq!(empty.error_rate_delta_pp, None);
        assert_eq!(empty.p95_delta_ms, None);
    }
}
