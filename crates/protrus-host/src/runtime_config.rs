//! Host side of the Protean config registry (design 30): the bootstrap `config` map seeds the
//! registry, and each topology binds the consumers it has so their keys apply live.

use crate::LiveAutoRestart;
use protrus_config::{ConfigCell, ConfigRegistry, ConfigService, FnCell};
use protrus_core::{ModuleStore, RuntimeBackend};
use protrus_gate::DeploymentService;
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

/// `worker.container.auto-restart` is the pair watcher's live policy.
impl ConfigCell for LiveAutoRestart {
    fn get(&self) -> Value {
        json!(self.enabled())
    }
    fn set(&self, value: &Value) {
        self.set_enabled(value.as_bool().unwrap_or(false));
    }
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
