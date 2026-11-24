//! Host side of the Protean config registry (design 30): the bootstrap `config` map seeds the
//! registry, and each topology binds the consumers it has so their keys apply live.

use crate::LiveAutoRestart;
use protrus_config::{ConfigCell, ConfigRegistry, ConfigService, FnCell};
use protrus_core::{ModuleStore, RuntimeBackend};
use protrus_gate::DeploymentService;
use protrus_observe::{TraceMetrics, TraceStore};
use protrus_web::{ConsoleStreamHub, ConsoleStreamSettings, ControlPlaneSource};
use serde_json::{Map, Value, json};
use std::sync::Arc;

/// Seeds the Protean registry from the bootstrap's `config` map (design 30 D3). An unknown key,
/// a JVM-only key, or a value of the wrong type fails startup, as a bad Spring property does.
pub fn config_registry(initial: &Map<String, Value>) -> Result<ConfigRegistry, String> {
    let registry = ConfigRegistry::protean();
    for (key, value) in initial {
        registry
            .initialize(key, value)
            .map_err(|error| format!("bootstrap config: {error}"))?;
    }
    Ok(registry)
}

/// Bootstrap fields that became Protean config keys (design 30 D3), with their replacements.
const LEGACY_SETTING_FIELDS: [(&str, &str); 4] = [
    ("gate_approval_required", "gate.approval.required"),
    ("mcp_enabled", "mcp.enabled"),
    ("mcp_stdio", "mcp.stdio"),
    ("container_auto_restart", "worker.container.auto-restart"),
];

/// Fails startup on a removed setting field instead of silently ignoring it, which would
/// otherwise turn, say, an approval requirement off without notice.
pub fn reject_legacy_setting_fields(bootstrap: &Value) -> Result<(), String> {
    for (field, key) in LEGACY_SETTING_FIELDS {
        if bootstrap.get(field).is_some() {
            return Err(format!(
                "bootstrap field {field} was replaced by the config key {key}: \
                 move it to \"config\": {{\"{key}\": ...}}"
            ));
        }
    }
    if bootstrap
        .get("database_provisioning")
        .is_some_and(|database| database.get("allowed_scopes").is_some())
    {
        return Err(
            "bootstrap field database_provisioning.allowed_scopes was replaced by the config key \
             worker.db.scopes: move it to \"config\": {\"worker.db.scopes\": [...]}"
                .into(),
        );
    }
    Ok(())
}

/// Reads a boolean key, typically a restart-tier switch read once at startup.
pub fn config_flag(registry: &ConfigRegistry, key: &str) -> bool {
    registry
        .get(key)
        .and_then(|entry| entry.value().as_bool())
        .unwrap_or(false)
}

/// `gate.approval.required` reads and writes the deployment service's live flag.
pub fn approval_cell<S, B>(service: Arc<DeploymentService<S, B>>) -> Arc<dyn ConfigCell>
where
    S: ModuleStore + Send + Sync + 'static,
    B: RuntimeBackend + Send + Sync + 'static,
{
    let reader = service.clone();
    Arc::new(FnCell {
        get: move || json!(reader.approval_required()),
        set: move |value: &Value| service.set_approval_required(value.as_bool().unwrap_or(false)),
    })
}

/// Binds `gate.signature.required` and `gate.review-enabled` to the switches the promotion
/// gates and the launch resolvers read (design 30 D1/D4).
pub fn bind_gate_switches(
    switches: &Arc<protrus_gate::GateSwitches>,
    registry: &mut ConfigRegistry,
) -> Result<(), String> {
    let (get, set) = (switches.clone(), switches.clone());
    registry.bind(
        "gate.signature.required",
        Arc::new(FnCell {
            get: move || json!(get.signature_required()),
            set: move |value: &Value| set.set_signature_required(value.as_bool().unwrap_or(true)),
        }),
    )?;
    let (get, set) = (switches.clone(), switches.clone());
    registry.bind(
        "gate.review-enabled",
        Arc::new(FnCell {
            get: move || json!(get.review_enabled()),
            set: move |value: &Value| set.set_review_enabled(value.as_bool().unwrap_or(true)),
        }),
    )?;
    let (get, set) = (switches.clone(), switches.clone());
    registry.bind(
        "gate.tests-enabled",
        Arc::new(FnCell {
            get: move || json!(get.tests_enabled()),
            set: move |value: &Value| set.set_tests_enabled(value.as_bool().unwrap_or(false)),
        }),
    )?;
    let (get, set) = (switches.clone(), switches.clone());
    registry.bind(
        "mcp.capture-test-output",
        Arc::new(FnCell {
            get: move || json!(get.capture_test_output()),
            set: move |value: &Value| set.set_capture_test_output(value.as_bool().unwrap_or(false)),
        }),
    )
}

/// Binds `gate.signature.keys` (Java's Base64 X.509 Ed25519 keys, validated by the registry) to
/// the trust stores the signature gates, launch resolvers and shared-lib gate read (design 30 D8).
/// Each store keeps its own bootstrap signers; the configured keys are added to every one.
pub fn bind_signer_keys(
    trust_stores: &[Arc<protrus_gate::TrustStore>],
    registry: &mut ConfigRegistry,
) -> Result<(), String> {
    let current = Arc::new(std::sync::Mutex::new(json!({})));
    let (get, set, trust_stores) = (current.clone(), current, trust_stores.to_vec());
    registry.bind(
        "gate.signature.keys",
        Arc::new(FnCell {
            get: move || get.lock().expect("signer keys lock is not poisoned").clone(),
            set: move |value: &Value| {
                let keys = value
                    .as_object()
                    .into_iter()
                    .flatten()
                    .filter_map(|(key_id, encoded)| {
                        let key = protrus_config::ed25519_key_from_x509_base64(encoded.as_str()?).ok()?;
                        Some((key_id.clone(), key))
                    })
                    .collect::<std::collections::BTreeMap<_, _>>();
                for trust in &trust_stores {
                    trust.set_configured(keys.clone());
                }
                *set.lock().expect("signer keys lock is not poisoned") = value.clone();
            },
        }),
    )
}

/// `module.request-timeout-ms` for worker and container topologies: the watchdog the proxy
/// applies on the host leg, as Protean's `ModuleTimeoutFilter` wraps its reverse proxy.
pub fn worker_request_timeout_cell(
    proxy: Arc<protrus_runtime_worker::WorkerHttpProxy>,
) -> Arc<dyn ConfigCell> {
    let reader = proxy.clone();
    Arc::new(FnCell {
        get: move || json!(reader.request_timeout_millis()),
        set: move |value: &Value| proxy.set_request_timeout_millis(value.as_u64().unwrap_or(0)),
    })
}

/// `worker.container.auto-restart` is the pair watcher's live policy.
impl ConfigCell for LiveAutoRestart {
    fn get(&self) -> Value {
        json!(self.enabled())
    }
    fn set(&self, value: &Value) {
        self.set_enabled(value.as_bool().unwrap_or(false));
    }
}

/// Starts the Console stream hub over the host's trace store and binds the `trace.*` keys to it,
/// so `/platform/traces*` and the recording layer follow the registry. Binding seeds the store
/// and metrics with the registry's values (Protean defaults unless the bootstrap set them).
pub fn trace_surface(
    registry: &mut ConfigRegistry,
    traces: Arc<TraceStore>,
    source: Arc<dyn ControlPlaneSource>,
) -> Result<Arc<ConsoleStreamHub>, String> {
    let metrics = Arc::new(TraceMetrics::new(512, 20));
    let hub = Arc::new(ConsoleStreamHub::start(
        traces.clone(),
        metrics.clone(),
        source,
        || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64
        },
        ConsoleStreamSettings::default(),
    ));
    let count = |value: &Value| value.as_u64().unwrap_or(1);
    let (get, set) = (traces.clone(), traces.clone());
    registry.bind(
        "trace.enabled",
        Arc::new(FnCell {
            get: move || json!(get.enabled()),
            set: move |value: &Value| set.set_enabled(value.as_bool().unwrap_or(true)),
        }),
    )?;
    let (get, set) = (traces.clone(), traces);
    registry.bind(
        "trace.capacity",
        Arc::new(FnCell {
            get: move || json!(get.capacity()),
            set: move |value: &Value| set.set_capacity(count(value) as usize),
        }),
    )?;
    let (get, set) = (hub.clone(), hub.clone());
    registry.bind(
        "trace.summary-window-ms",
        Arc::new(FnCell {
            get: move || json!(get.summary_window_ms()),
            set: move |value: &Value| set.set_summary_window_ms(count(value)),
        }),
    )?;
    let (get, set) = (metrics.clone(), metrics.clone());
    registry.bind(
        "trace.metrics.enabled",
        Arc::new(FnCell {
            get: move || json!(get.enabled()),
            set: move |value: &Value| set.set_enabled(value.as_bool().unwrap_or(false)),
        }),
    )?;
    let (get, set) = (metrics.clone(), metrics.clone());
    registry.bind(
        "trace.metrics.latency-buckets",
        Arc::new(FnCell {
            get: move || json!(get.latency_buckets()),
            set: move |value: &Value| set.set_latency_buckets(count(value) as usize),
        }),
    )?;
    let (get, set) = (metrics.clone(), metrics);
    registry.bind(
        "trace.metrics.max-modules",
        Arc::new(FnCell {
            get: move || json!(get.max_modules()),
            set: move |value: &Value| set.set_max_modules(count(value) as usize),
        }),
    )?;
    Ok(hub)
}

/// Wraps the bound registry in the service behind `/platform/config` and the `config.*` tools.
/// A committed change is audited on stderr like Java's `config changed by {actor}: {keys}` log.
pub fn config_service(registry: ConfigRegistry) -> Arc<ConfigService> {
    Arc::new(
        ConfigService::new(registry).with_applied_hook(|actor, keys| {
            eprintln!(
                "{}",
                json!({"event": "protrus_config_changed", "actor": actor, "keys": keys})
            );
        }),
    )
}

/// Protean mounts `/.well-known/oauth-protected-resource` only when `mcp.authorization.resource`
/// is set (`@ConditionalOnProperty`: any value but `false`), and reads the three lists live; this
/// binds them to the metadata it returns.
pub fn protected_resource_metadata(
    registry: &mut ConfigRegistry,
) -> Result<Option<Arc<protrus_web::ProtectedResourceMetadata>>, String> {
    use protrus_web::ProtectedResourceList::*;
    let Some(resource) = registry
        .get("mcp.authorization.resource")
        .and_then(|entry| entry.value().as_str().map(str::to_owned))
        .filter(|resource| !resource.eq_ignore_ascii_case("false"))
    else {
        return Ok(None);
    };
    let metadata = Arc::new(protrus_web::ProtectedResourceMetadata::new(resource));
    for (key, list) in [
        ("mcp.authorization.authorization-servers", AuthorizationServers),
        ("mcp.authorization.scopes-supported", ScopesSupported),
        ("mcp.authorization.bearer-methods-supported", BearerMethodsSupported),
    ] {
        let (get, set) = (metadata.clone(), metadata.clone());
        registry.bind(
            key,
            Arc::new(FnCell {
                get: move || json!(get.get(list)),
                set: move |value: &Value| {
                    let values = value
                        .as_array()
                        .map(|values| {
                            values
                                .iter()
                                .filter_map(|value| value.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    set.set(list, values)
                },
            }),
        )?;
    }
    Ok(Some(metadata))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_map_seeds_typed_values_and_rejects_bad_entries() {
        let registry = config_registry(
            json!({"protean.mcp.enabled": true, "trace.capacity": 50})
                .as_object()
                .unwrap(),
        )
        .unwrap();
        assert!(config_flag(&registry, "mcp.enabled"));
        assert!(!config_flag(&registry, "mcp.stdio"));
        assert_eq!(registry.get("trace.capacity").unwrap().value(), json!(50));

        for (bad, reason) in [
            (json!({"mcp.enabled": "yes"}), "expected a boolean"),
            (json!({"trace.capacity": 0}), "must be >= 1"),
            (json!({"no.such.key": 1}), "unknown config key"),
            (json!({"worker.jvm-args": []}), "JVM-only"),
        ] {
            let error = config_registry(bad.as_object().unwrap()).err().unwrap();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[test]
    fn removed_setting_fields_fail_with_their_config_key() {
        assert!(reject_legacy_setting_fields(&json!({"config": {"mcp.enabled": true}})).is_ok());
        let error = reject_legacy_setting_fields(&json!({"mcp_enabled": true})).unwrap_err();
        assert!(error.contains("mcp.enabled"), "{error}");
        let error = reject_legacy_setting_fields(
            &json!({"database_provisioning": {"allowed_scopes": ["orders"]}}),
        )
        .unwrap_err();
        assert!(error.contains("worker.db.scopes"), "{error}");
    }

    fn module_source() -> Arc<dyn ControlPlaneSource> {
        Arc::new(DeploymentService::new(
            crate::FsModuleStore::new(std::env::temp_dir().join("protrus-trace-surface-test")),
            crate::AsyncWasmRuntimeBackend,
            Arc::new(protrus_router::RouteRegistry::default()),
            protrus_gate::GatePipeline::default(),
        ))
    }

    #[tokio::test]
    async fn trace_keys_drive_the_trace_surface() {
        let mut registry = config_registry(
            json!({"trace.capacity": 3, "trace.metrics.enabled": true})
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let traces = Arc::new(TraceStore::new(10_000));
        let hub = trace_surface(&mut registry, traces.clone(), module_source()).unwrap();
        assert_eq!(traces.capacity(), 3, "binding seeds the bootstrap value");
        assert!(hub.metrics().enabled());
        assert_eq!(hub.metrics().max_modules(), 512);

        let service = config_service(registry);
        let result = service.apply(
            json!({
                "trace.enabled": false,
                "trace.capacity": 2,
                "trace.summary-window-ms": 5000,
                "trace.metrics.enabled": false,
                "trace.metrics.latency-buckets": 8,
                "trace.metrics.max-modules": 4
            })
            .as_object()
            .unwrap(),
            "rest",
        );
        assert!(result.applied);
        let outcomes: Vec<_> = result
            .outcomes
            .iter()
            .map(|outcome| serde_json::to_value(outcome.outcome).unwrap())
            .collect();
        assert_eq!(
            outcomes,
            [
                "APPLIED_LIVE",
                "APPLIED_LIVE",
                "APPLIED_LIVE",
                "APPLIED_LIVE",
                "APPLIED_FUTURE",
                "APPLIED_FUTURE"
            ]
        );
        assert!(!traces.enabled());
        assert_eq!(traces.capacity(), 2);
        assert_eq!(hub.summary_window_ms(), 5000);
        assert!(!hub.metrics().enabled());
        assert_eq!(hub.metrics().latency_buckets(), 8);
        assert_eq!(hub.metrics().max_modules(), 4);
        assert_eq!(service.get("trace.capacity").unwrap().value, json!(2));
    }

    #[test]
    fn auto_restart_policy_is_a_live_config_cell() {
        let mut registry = config_registry(
            json!({"worker.container.auto-restart": true})
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let policy = Arc::new(LiveAutoRestart::new(false));
        registry
            .bind("worker.container.auto-restart", policy.clone())
            .unwrap();
        assert!(policy.enabled(), "binding seeds the bootstrap value");
        let service = config_service(registry);
        let result = service.apply(
            json!({"worker.container.auto-restart": false})
                .as_object()
                .unwrap(),
            "rest",
        );
        assert!(result.applied);
        assert!(!policy.enabled());
    }
}

