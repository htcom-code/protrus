//! Runtime configuration registry ported from Protean's `config` package (design 30).
//!
//! Key names, tiers, value types, defaults, the two-phase atomic apply, and the per-key outcome
//! vocabulary follow `ConfigRegistry`, `ConfigKey`, `ConfigTier`, and `ProteanConfigService`. A key
//! is live-applicable only when a Protrus consumer reads it live; until a host binds one, the key is
//! listed but reports that a restart is required, so a change never silently does nothing.
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// When a change to a key takes effect (`ConfigTier`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConfigTier {
    /// Read at operation time; a change applies immediately.
    Live,
    /// Applies only to instances created afterward.
    Future,
    /// Decides which components exist at startup.
    RestartConditional,
    /// Built into an initialization artifact that cannot be rebound live.
    RestartArtifact,
}

impl ConfigTier {
    pub fn applicable(self) -> bool {
        matches!(self, Self::Live | Self::Future)
    }
}

/// Value type and validation, matching the Java typed builders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigKind {
    Bool,
    Int { min: i64 },
    Long { min: i64 },
    Str,
    Enum(&'static [&'static str]),
    StringList,
    StringMap,
    /// `gate.signature.keys`: key id -> Base64 X.509 Ed25519 public key, as Java's
    /// `ModuleSigning.publicKeyFromBase64` reads it.
    SignerKeys,
    /// A pinned image, `sha256:<digest>` (Protrus pins worker images; design 30).
    Digest,
    /// Docker's memory size: digits with an optional `b`, `k`, `m` or `g` unit.
    MemorySize,
    /// A Docker network name. Protrus workers always sit on an internal network behind their
    /// gateway, so Protean's empty "default network" is not a value (design 30 D6).
    NetworkName,
}

/// The DER prefix of an Ed25519 `SubjectPublicKeyInfo` (RFC 8410): what Java's
/// `PublicKey.getEncoded()` writes before the 32 key bytes.
const ED25519_SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

/// Java `ModuleSigning.publicKeyFromBase64`: a Base64 (standard alphabet) X.509 Ed25519 public
/// key, the form `gate.signature.keys` holds.
pub fn ed25519_key_from_x509_base64(encoded: &str) -> Result<ed25519_dalek::VerifyingKey, String> {
    use base64::Engine as _;
    let der = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| "Ed25519 public key parsing failed".to_owned())?;
    let key = der
        .strip_prefix(&ED25519_SPKI_PREFIX)
        .and_then(|key| <[u8; 32]>::try_from(key).ok())
        .ok_or("Ed25519 public key parsing failed")?;
    ed25519_dalek::VerifyingKey::from_bytes(&key)
        .map_err(|_| "Ed25519 public key parsing failed".to_owned())
}

impl ConfigKind {
    fn parse(self, value: &Value) -> Result<Value, String> {
        match self {
            Self::Bool => value
                .as_bool()
                .map(Value::Bool)
                .ok_or_else(|| "expected a boolean".into()),
            Self::Int { min } | Self::Long { min } => {
                // Java requires an integral JSON number that fits the field (`canConvertToInt`).
                let number = value
                    .as_i64()
                    .filter(|number| {
                        matches!(self, Self::Long { .. }) || i32::try_from(*number).is_ok()
                    })
                    .ok_or_else(|| "expected an integer".to_owned())?;
                if number < min {
                    return Err(format!("must be >= {min}"));
                }
                Ok(json!(number))
            }
            Self::Str => match value {
                Value::Null => Ok(json!("")),
                Value::String(text) => Ok(json!(text)),
                _ => Err("expected a string".into()),
            },
            Self::Enum(allowed) => {
                let text = value.as_str().ok_or("expected a string")?;
                if allowed.contains(&text) {
                    Ok(json!(text))
                } else {
                    Err(format!("must be one of {allowed:?}"))
                }
            }
            Self::StringList => value
                .as_array()
                .filter(|items| items.iter().all(Value::is_string))
                .map(|items| Value::Array(items.clone()))
                .ok_or_else(|| "expected an array of strings".into()),
            Self::StringMap => value
                .as_object()
                .filter(|entries| entries.values().all(Value::is_string))
                .map(|entries| Value::Object(entries.clone()))
                .ok_or_else(|| "expected an object of string->string".into()),
            Self::SignerKeys => {
                let entries = value
                    .as_object()
                    .filter(|entries| entries.values().all(Value::is_string))
                    .ok_or("expected an object of string->string")?;
                for (key_id, encoded) in entries {
                    ed25519_key_from_x509_base64(encoded.as_str().unwrap_or_default())
                        .map_err(|error| format!("key {key_id}: {error}"))?;
                }
                Ok(Value::Object(entries.clone()))
            }
            Self::Digest => value
                .as_str()
                .filter(|text| text.strip_prefix("sha256:").is_some_and(|digest| !digest.is_empty()))
                .map(|text| json!(text))
                .ok_or_else(|| "expected a pinned image digest (sha256:...)".into()),
            Self::MemorySize => value
                .as_str()
                .filter(|text| {
                    let digits = text.trim_end_matches(['b', 'k', 'm', 'g', 'B', 'K', 'M', 'G']);
                    !digits.is_empty()
                        && text.len() - digits.len() <= 1
                        && digits.bytes().all(|byte| byte.is_ascii_digit())
                })
                .map(|text| json!(text))
                .ok_or_else(|| "expected a memory size such as 512m".into()),
            Self::NetworkName => value
                .as_str()
                .filter(|text| {
                    text.bytes().next().is_some_and(|byte| byte.is_ascii_alphanumeric())
                        && text
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                })
                .map(|text| json!(text))
                .ok_or_else(|| "expected a Docker network name".into()),
        }
    }
}

/// Live storage a consumer reads. `set` receives a value already validated by the key's kind.
pub trait ConfigCell: Send + Sync {
    fn get(&self) -> Value;
    fn set(&self, value: &Value);
}

/// A cell that only holds the value; used for keys no consumer reads yet.
struct StoredCell(Mutex<Value>);

impl ConfigCell for StoredCell {
    fn get(&self) -> Value {
        self.0
            .lock()
            .expect("config cell lock is not poisoned")
            .clone()
    }
    fn set(&self, value: &Value) {
        *self.0.lock().expect("config cell lock is not poisoned") = value.clone();
    }
}

/// Adapts a consumer's getter and setter into a cell.
pub struct FnCell<G, S> {
    pub get: G,
    pub set: S,
}

impl<G, S> ConfigCell for FnCell<G, S>
where
    G: Fn() -> Value + Send + Sync,
    S: Fn(&Value) + Send + Sync,
{
    fn get(&self) -> Value {
        (self.get)()
    }
    fn set(&self, value: &Value) {
        (self.set)(value)
    }
}

/// Whether Protrus can honor a change to the key today.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    /// A consumer is bound and reads the value live.
    Bound,
    /// Supported, but no consumer reads it live yet (Java `liveReadPending`).
    ReadPending,
    /// JVM-only in Protean; Rust has no equivalent (design 30, class X).
    Unsupported(&'static str),
}

pub struct ConfigKey {
    key: &'static str,
    tier: ConfigTier,
    kind: ConfigKind,
    secret: bool,
    support: Support,
    cell: Arc<dyn ConfigCell>,
}

impl ConfigKey {
    pub fn key(&self) -> &'static str {
        self.key
    }
    pub fn tier(&self) -> ConfigTier {
        self.tier
    }
    pub fn support(&self) -> Support {
        self.support
    }
    /// A change can take effect at runtime now (Java `ConfigKey.liveApplicable`).
    pub fn live_applicable(&self) -> bool {
        self.tier.applicable() && self.support == Support::Bound
    }
    /// Current value, with secrets reduced to whether they are set (Java `mask`).
    pub fn display_value(&self) -> Value {
        let value = self.cell.get();
        if !self.secret {
            return value;
        }
        match value.as_str() {
            Some(text) if !text.trim().is_empty() => json!("***"),
            _ => json!(""),
        }
    }
    /// The unmasked value, for the consumer that needs it.
    pub fn value(&self) -> Value {
        self.cell.get()
    }
}

/// Every Protean key in declaration order (LIVE, FUTURE, RESTART_CONDITIONAL, RESTART_ARTIFACT).
pub struct ConfigRegistry {
    keys: Vec<ConfigKey>,
    index: HashMap<&'static str, usize>,
}

const JVM_ONLY: &str = "JVM-only in Protean; Protrus has no equivalent (design 30)";
const NO_MODULE_EXECUTOR: &str = "Protean sizes the background-task executor a module can inject; a Protrus component has no background-task API (design 30)";
const SCOPED_DATABASE: &str =
    "Protrus workers reach a database only through a signed, provisioned scope (design 30, design 29)";
const SOCKET_BRIDGE: &str =
    "Protrus bridges over a private socket, which meets this key's purpose (design 30 D5)";

impl Default for ConfigRegistry {
    fn default() -> Self {
        Self::protean()
    }
}

impl ConfigRegistry {
    /// The Protean key set with Protean defaults, except `gate.signature.required` (design 30 D1)
    /// and `gate.tests-enabled` (design 30 D9).
    pub fn protean() -> Self {
        use ConfigKind::*;
        use ConfigTier::*;
        let pending = Support::ReadPending;
        let jvm = Support::Unsupported(JVM_ONLY);
        let bridge = Support::Unsupported(SOCKET_BRIDGE);
        #[rustfmt::skip]
        let table: Vec<(&'static str, ConfigTier, ConfigKind, Value, bool, Support)> = vec![
            ("gate.tests-enabled", Live, Bool, json!(false), false, pending),
            ("gate.review-enabled", Live, Bool, json!(true), false, pending),
            ("module.shared-lib.eager-invalidation", Live, Bool, json!(true), false, pending),
            ("gate.signature.required", Live, Bool, json!(true), false, pending),
            ("gate.signature.shared-lib-required", Live, Bool, json!(false), false, pending),
            ("gate.signature.keys", Live, SignerKeys, json!({}), false, pending),
            ("gate.approval.required", Live, Bool, json!(false), false, pending),
            ("mcp.capture-test-output", Live, Bool, json!(false), false, pending),
            ("mcp.strict-schema", Live, Bool, json!(false), false, pending),
            ("module.request-timeout-ms", Live, Long { min: 0 }, json!(0), false, pending),
            ("trace.enabled", Live, Bool, json!(true), false, pending),
            ("trace.capacity", Live, Int { min: 1 }, json!(200), false, pending),
            ("trace.summary-window-ms", Live, Long { min: 1000 }, json!(60_000), false, pending),
            ("trace.metrics.enabled", Live, Bool, json!(false), false, pending),
            ("worker.auto-restart", Live, Bool, json!(false), false, pending),
            ("worker.shutdown-grace-ms", Live, Long { min: 0 }, json!(5000), false, pending),
            ("worker.container.auto-restart", Live, Bool, json!(false), false, pending),
            ("worker.db.allow-destroy", Live, Bool, json!(false), false, pending),
            ("bridge.hmac-window-ms", Live, Long { min: 1 }, json!(30_000), false, bridge),
            ("mcp.authorization.scopes-supported", Live, StringList, json!([]), false, pending),
            ("mcp.authorization.authorization-servers", Live, StringList, json!([]), false, pending),
            ("mcp.authorization.bearer-methods-supported", Live, StringList, json!(["header"]), false, pending),
            ("isolation.mode", Future, Enum(&["in-process", "worker", "container"]), json!("in-process"), false, pending),
            ("module.executor.pool-size", Future, Int { min: 1 }, json!(2), false, Support::Unsupported(NO_MODULE_EXECUTOR)),
            ("worker.modules-per-worker", Future, Int { min: 1 }, json!(128), false, pending),
            ("worker.min-warm", Future, Int { min: 0 }, json!(0), false, pending),
            ("worker.jvm-args", Future, StringList, json!([]), false, jvm),
            ("worker.datasource.url", Future, Str, json!(""), false, Support::Unsupported(SCOPED_DATABASE)),
            ("worker.container.image", Future, Digest, json!(""), false, pending),
            ("worker.container.jar", Future, Str, json!(""), false, jvm),
            ("worker.container.memory", Future, MemorySize, json!("512m"), false, pending),
            ("worker.container.pids-limit", Future, Long { min: 1 }, json!(1024), false, pending),
            ("worker.container.network", Future, NetworkName, json!(""), false, pending),
            ("worker.container.seccomp", Future, Str, json!(""), false, pending),
            ("worker.container.db-host", Future, Str, json!("host.docker.internal"), false, pending),
            ("worker.db.dialect", Future, Str, json!(""), false, pending),
            ("worker.db.scopes", Live, StringList, json!([]), false, pending),
            ("worker.db.admin-url", Future, Str, json!(""), false, pending),
            ("worker.db.admin-username", Future, Str, json!(""), false, pending),
            ("worker.db.admin-password", Future, Str, json!(""), true, pending),
            ("worker.sidecar.jar", Future, Str, json!(""), false, jvm),
            ("worker.sidecar.image", Future, Str, json!(""), false, jvm),
            ("worker.sidecar.shared-api", Future, Str, json!(""), false, jvm),
            ("trace.metrics.latency-buckets", Future, Int { min: 2 }, json!(20), false, pending),
            ("trace.metrics.max-modules", Future, Int { min: 1 }, json!(512), false, pending),
            ("admin.enabled", RestartConditional, Bool, json!(true), false, pending),
            ("mcp.enabled", RestartConditional, Bool, json!(false), false, pending),
            ("mcp.stdio", RestartConditional, Bool, json!(false), false, pending),
            ("mcp.session.enabled", RestartConditional, Bool, json!(true), false, pending),
            ("mcp.debug.enabled", RestartConditional, Bool, json!(false), false, pending),
            ("mcp.authorization.resource", RestartConditional, Str, Value::Null, false, pending),
            ("bridge.auth-enabled", RestartConditional, Bool, json!(false), false, bridge),
            ("worker.rpc-bridge", RestartConditional, Bool, json!(false), false, pending),
            ("worker.runtime", RestartConditional, Enum(&["embed", "sidecar"]), json!("embed"), false, jvm),
            ("module-store.backend", RestartConditional, Enum(&["filesystem", "jdbc"]), json!("filesystem"), false, pending),
            ("worker.db.auto-provision", RestartConditional, Bool, json!(false), false, pending),
            ("module.shared-lib-dir", RestartArtifact, Str, json!(""), false, jvm),
            ("module.shared-lib-store-dir", RestartArtifact, Str, json!(""), false, pending),
            ("module-store.dir", RestartArtifact, Str, json!(""), false, pending),
            ("module-store.dialect", RestartArtifact, Str, json!(""), false, pending),
            ("bridge.secret", RestartArtifact, Str, json!(""), true, bridge),
            ("bridge.url", RestartArtifact, Str, json!(""), false, bridge),
            ("bridge.auth-mode", RestartArtifact, Str, json!("token"), false, bridge),
            ("mcp.debug.session-idle-timeout", RestartArtifact, Str, json!("PT30M"), false, pending),
        ];
        let mut registry = Self {
            keys: Vec::with_capacity(table.len()),
            index: HashMap::new(),
        };
        for (key, tier, kind, default, secret, support) in table {
            registry.index.insert(key, registry.keys.len());
            registry.keys.push(ConfigKey {
                key,
                tier,
                kind,
                secret,
                support,
                cell: Arc::new(StoredCell(Mutex::new(default))),
            });
        }
        registry
    }

    /// Resolves a key, accepting the optional `protean.` prefix as Java does.
    pub fn get(&self, key: &str) -> Option<&ConfigKey> {
        let key = key.strip_prefix("protean.").unwrap_or(key);
        self.index.get(key).map(|index| &self.keys[*index])
    }

    pub fn all(&self) -> &[ConfigKey] {
        &self.keys
    }

    /// Hands a key to the consumer that reads it, seeding the consumer with the current value.
    /// After this, a live or future change to the key takes effect.
    pub fn bind(&mut self, key: &str, cell: Arc<dyn ConfigCell>) -> Result<(), String> {
        let index = *self
            .index
            .get(key.strip_prefix("protean.").unwrap_or(key))
            .ok_or_else(|| format!("unknown config key: {key}"))?;
        let entry = &mut self.keys[index];
        if let Support::Unsupported(reason) = entry.support {
            return Err(format!("{key}: {reason}"));
        }
        cell.set(&entry.cell.get());
        entry.cell = cell;
        entry.support = Support::Bound;
        Ok(())
    }

    /// Sets an initial value before startup, e.g. from the host bootstrap's `config` map.
    /// Restart-tier keys are accepted here because nothing has been built from them yet.
    pub fn initialize(&self, key: &str, value: &Value) -> Result<(), String> {
        let entry = self
            .get(key)
            .ok_or_else(|| format!("unknown config key: {key}"))?;
        if let Support::Unsupported(reason) = entry.support {
            return Err(format!("{key}: {reason}"));
        }
        let parsed = entry
            .kind
            .parse(value)
            .map_err(|error| format!("{key}: {error}"))?;
        entry.cell.set(&parsed);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigEntry {
    pub key: String,
    pub value: Value,
    pub tier: ConfigTier,
    pub live_applicable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Outcome {
    AppliedLive,
    AppliedFuture,
    RequiresRestart,
    RejectedUnknown,
    RejectedInvalid,
    NotAppliedBatchAborted,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct KeyOutcome {
    pub key: String,
    pub tier: Option<ConfigTier>,
    pub outcome: Outcome,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ApplyResult {
    pub applied: bool,
    pub outcomes: Vec<KeyOutcome>,
}

type AppliedHook = Box<dyn Fn(&str, &[String]) + Send + Sync>;

/// `ProteanConfigService`: list, get, and atomic batch apply over a registry.
pub struct ConfigService {
    registry: ConfigRegistry,
    apply_lock: Mutex<()>,
    on_applied: AppliedHook,
}

impl ConfigService {
    pub fn new(registry: ConfigRegistry) -> Self {
        Self {
            registry,
            apply_lock: Mutex::new(()),
            on_applied: Box::new(|_, _| {}),
        }
    }

    /// Called with the actor and changed keys after a committed batch (Java's audit log line
    /// and `ConfigChangedEvent`).
    pub fn with_applied_hook(
        mut self,
        hook: impl Fn(&str, &[String]) + Send + Sync + 'static,
    ) -> Self {
        self.on_applied = Box::new(hook);
        self
    }

    pub fn registry(&self) -> &ConfigRegistry {
        &self.registry
    }

    pub fn list(&self) -> Vec<ConfigEntry> {
        self.registry.all().iter().map(Self::entry).collect()
    }

    pub fn get(&self, key: &str) -> Option<ConfigEntry> {
        self.registry.get(key).map(Self::entry)
    }

    fn entry(key: &ConfigKey) -> ConfigEntry {
        ConfigEntry {
            key: key.key.into(),
            value: key.display_value(),
            tier: key.tier,
            live_applicable: key.live_applicable(),
        }
    }

    /// Validates every key first; any unknown or invalid key aborts the whole batch.
    pub fn apply(&self, patch: &Map<String, Value>, actor: &str) -> ApplyResult {
        let _serialized = self
            .apply_lock
            .lock()
            .expect("config apply lock is not poisoned");
        let mut outcomes = Vec::with_capacity(patch.len());
        let mut pending = Vec::new();
        let mut abort = false;
        for (raw_key, raw_value) in patch {
            let Some(key) = self.registry.get(raw_key) else {
                outcomes.push(KeyOutcome {
                    key: raw_key.clone(),
                    tier: None,
                    outcome: Outcome::RejectedUnknown,
                    reason: Some("unknown config key".into()),
                });
                abort = true;
                continue;
            };
            if let (true, Support::Unsupported(reason)) = (key.tier.applicable(), key.support) {
                outcomes.push(KeyOutcome {
                    key: key.key.into(),
                    tier: Some(key.tier),
                    outcome: Outcome::RejectedInvalid,
                    reason: Some(reason.into()),
                });
                abort = true;
                continue;
            }
            if !key.live_applicable() {
                outcomes.push(KeyOutcome {
                    key: key.key.into(),
                    tier: Some(key.tier),
                    outcome: Outcome::RequiresRestart,
                    reason: Some(restart_reason(key)),
                });
                continue;
            }
            match key.kind.parse(raw_value) {
                Ok(value) => {
                    pending.push((key, value));
                    outcomes.push(KeyOutcome {
                        key: key.key.into(),
                        tier: Some(key.tier),
                        outcome: if key.tier == ConfigTier::Live {
                            Outcome::AppliedLive
                        } else {
                            Outcome::AppliedFuture
                        },
                        reason: None,
                    });
                }
                Err(reason) => {
                    outcomes.push(KeyOutcome {
                        key: key.key.into(),
                        tier: Some(key.tier),
                        outcome: Outcome::RejectedInvalid,
                        reason: Some(reason),
                    });
                    abort = true;
                }
            }
        }
        if abort {
            for outcome in &mut outcomes {
                if matches!(
                    outcome.outcome,
                    Outcome::AppliedLive | Outcome::AppliedFuture
                ) {
                    outcome.outcome = Outcome::NotAppliedBatchAborted;
                    outcome.reason =
                        Some("batch aborted due to another invalid/unknown key".into());
                }
            }
            return ApplyResult {
                applied: false,
                outcomes,
            };
        }
        let changed: Vec<String> = pending
            .into_iter()
            .map(|(key, value)| {
                key.cell.set(&value);
                key.key.to_owned()
            })
            .collect();
        if !changed.is_empty() {
            (self.on_applied)(actor, &changed);
        }
        ApplyResult {
            applied: true,
            outcomes,
        }
    }
}

fn restart_reason(key: &ConfigKey) -> String {
    match (key.support, key.tier) {
        (Support::Unsupported(reason), _) => format!("requires restart: {reason}"),
        (Support::ReadPending, tier) if tier.applicable() => format!(
            "requires restart: tier {tier:?} but its runtime live-read is not yet wired — set it in the bootstrap config and restart"
        ),
        (_, ConfigTier::RestartConditional) => {
            "requires restart: decides which components the host builds at startup".into()
        }
        _ => "requires restart: an initialization artifact was built from this value and cannot be rebound live".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn patch(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn bound_flag(registry: &mut ConfigRegistry, key: &str) -> Arc<AtomicBool> {
        let flag = Arc::new(AtomicBool::new(false));
        let (get, set) = (flag.clone(), flag.clone());
        registry
            .bind(
                key,
                Arc::new(FnCell {
                    get: move || json!(get.load(Ordering::SeqCst)),
                    set: move |value: &Value| set.store(value.as_bool().unwrap(), Ordering::SeqCst),
                }),
            )
            .unwrap();
        flag
    }

    #[test]
    fn container_image_and_memory_are_validated_like_a_spawn_needs_them() {
        let registry = ConfigRegistry::protean();
        assert!(registry.initialize("worker.container.image", &json!("sha256:abc")).is_ok());
        assert!(registry.initialize("worker.container.image", &json!("eclipse-temurin:21-jdk")).is_err());
        assert!(registry.initialize("worker.container.image", &json!("sha256:")).is_err());
        for valid in ["512m", "1g", "1024", "64K"] {
            assert!(registry.initialize("worker.container.memory", &json!(valid)).is_ok(), "{valid}");
        }
        for invalid in ["", "m", "1.5g", "512mb", "lots"] {
            assert!(registry.initialize("worker.container.memory", &json!(invalid)).is_err(), "{invalid}");
        }
        for valid in ["protrus-internal", "tenant_a.net", "n1"] {
            assert!(registry.initialize("worker.container.network", &json!(valid)).is_ok(), "{valid}");
        }
        for invalid in ["", "-net", "a b", "net/1"] {
            assert!(registry.initialize("worker.container.network", &json!(invalid)).is_err(), "{invalid}");
        }
    }

    #[test]
    fn registry_mirrors_the_protean_key_set_and_order() {
        let registry = ConfigRegistry::protean();
        assert_eq!(registry.all().len(), 64);
        assert_eq!(registry.all()[0].key(), "gate.tests-enabled");
        assert_eq!(
            registry.all().last().unwrap().key(),
            "mcp.debug.session-idle-timeout"
        );
        let tier_count = |tier| {
            registry
                .all()
                .iter()
                .filter(|key| key.tier() == tier)
                .count()
        };
        assert_eq!(tier_count(ConfigTier::Live), 23);
        assert_eq!(tier_count(ConfigTier::Future), 22);
        assert_eq!(tier_count(ConfigTier::RestartConditional), 11);
        assert_eq!(tier_count(ConfigTier::RestartArtifact), 8);
        assert!(registry.get("protean.trace.capacity").is_some());
    }

    #[test]
    fn unbound_keys_are_listed_but_require_a_restart() {
        let service = ConfigService::new(ConfigRegistry::protean());
        let entry = service.get("trace.capacity").unwrap();
        assert_eq!(entry.value, json!(200));
        assert!(!entry.live_applicable);
        let result = service.apply(&patch(json!({"trace.capacity": 50})), "test");
        assert!(result.applied);
        assert_eq!(result.outcomes[0].outcome, Outcome::RequiresRestart);
        assert_eq!(service.get("trace.capacity").unwrap().value, json!(200));
    }

    #[test]
    fn a_bound_live_key_applies_and_notifies_the_actor() {
        let mut registry = ConfigRegistry::protean();
        let flag = bound_flag(&mut registry, "gate.approval.required");
        let applied = Arc::new(Mutex::new(Vec::new()));
        let seen = applied.clone();
        let service = ConfigService::new(registry).with_applied_hook(move |actor, keys| {
            seen.lock().unwrap().push((actor.to_owned(), keys.to_vec()));
        });
        assert!(
            service
                .get("gate.approval.required")
                .unwrap()
                .live_applicable
        );
        let result = service.apply(
            &patch(json!({"protean.gate.approval.required": true})),
            "rest",
        );
        assert!(result.applied);
        assert_eq!(result.outcomes[0].outcome, Outcome::AppliedLive);
        assert!(flag.load(Ordering::SeqCst));
        assert_eq!(
            *applied.lock().unwrap(),
            vec![("rest".to_owned(), vec!["gate.approval.required".to_owned()])]
        );
    }

    #[test]
    fn an_invalid_or_unknown_key_aborts_the_whole_batch() {
        let mut registry = ConfigRegistry::protean();
        let flag = bound_flag(&mut registry, "gate.approval.required");
        let service = ConfigService::new(registry);
        let result = service.apply(
            &patch(json!({"gate.approval.required": true, "trace.nope": 1})),
            "rest",
        );
        assert!(!result.applied);
        assert!(!flag.load(Ordering::SeqCst));
        assert_eq!(result.outcomes[0].outcome, Outcome::NotAppliedBatchAborted);
        assert_eq!(result.outcomes[1].outcome, Outcome::RejectedUnknown);

        let result = service.apply(&patch(json!({"gate.approval.required": "yes"})), "rest");
        assert!(!result.applied);
        assert_eq!(
            result.outcomes[0].reason.as_deref(),
            Some("expected a boolean")
        );
    }

    #[test]
    fn values_are_validated_like_the_java_builders() {
        assert_eq!(
            ConfigKind::Int { min: 1 }.parse(&json!(0)),
            Err("must be >= 1".into())
        );
        assert_eq!(
            ConfigKind::Int { min: 1 }.parse(&json!(1.5)),
            Err("expected an integer".into())
        );
        assert!(
            ConfigKind::Int { min: 1 }
                .parse(&json!(3_000_000_000_i64))
                .is_err()
        );
        assert_eq!(
            ConfigKind::Long { min: 0 }.parse(&json!(3_000_000_000_i64)),
            Ok(json!(3_000_000_000_i64))
        );
        assert_eq!(ConfigKind::Str.parse(&Value::Null), Ok(json!("")));
        assert!(
            ConfigKind::Enum(&["worker"])
                .parse(&json!("container"))
                .is_err()
        );
        assert!(ConfigKind::StringList.parse(&json!(["a", 1])).is_err());
        assert!(ConfigKind::StringMap.parse(&json!({"k": 1})).is_err());
    }

    #[test]
    fn secrets_are_masked_and_jvm_only_keys_are_rejected() {
        let registry = ConfigRegistry::protean();
        registry
            .initialize("worker.db.admin-password", &json!("hunter2"))
            .unwrap();
        let service = ConfigService::new(registry);
        assert_eq!(
            service.get("worker.db.admin-password").unwrap().value,
            json!("***")
        );
        assert_eq!(service.get("bridge.secret").unwrap().value, json!(""));

        let result = service.apply(&patch(json!({"worker.jvm-args": ["-Xmx1g"]})), "rest");
        assert!(!result.applied);
        assert_eq!(result.outcomes[0].outcome, Outcome::RejectedInvalid);
        // Restart-tier JVM keys answer as Java does.
        let result = service.apply(&patch(json!({"worker.runtime": "sidecar"})), "rest");
        assert!(result.applied);
        assert_eq!(result.outcomes[0].outcome, Outcome::RequiresRestart);
        assert!(
            service
                .registry()
                .initialize("worker.jvm-args", &json!([]))
                .is_err()
        );
    }

    #[test]
    fn the_module_executor_pool_has_no_counterpart() {
        let service = ConfigService::new(ConfigRegistry::protean());
        let key = service.get("module.executor.pool-size").unwrap();
        assert_eq!((key.value, key.live_applicable), (json!(2), false));
        let result = service.apply(&patch(json!({"module.executor.pool-size": 4})), "rest");
        assert!(!result.applied);
        assert_eq!(result.outcomes[0].outcome, Outcome::RejectedInvalid);
        assert!(result.outcomes[0]
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("background-task")));
        assert!(service
            .registry()
            .initialize("module.executor.pool-size", &json!(4))
            .is_err());
    }

    #[test]
    fn signer_keys_take_java_base64_x509_ed25519_keys() {
        use base64::Engine as _;
        let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]).verifying_key();
        let mut der = ED25519_SPKI_PREFIX.to_vec();
        der.extend_from_slice(key.as_bytes());
        let encoded = base64::engine::general_purpose::STANDARD.encode(&der);
        assert_eq!(ed25519_key_from_x509_base64(&encoded), Ok(key));
        assert!(ConfigKind::SignerKeys.parse(&json!({"release": encoded})).is_ok());
        for bad in [json!({"release": "not base64"}), json!({"release": "AAAA"}), json!({"release": 1}), json!([])] {
            assert!(ConfigKind::SignerKeys.parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn signature_is_required_by_default_unlike_protean() {
        let service = ConfigService::new(ConfigRegistry::protean());
        assert_eq!(
            service.get("gate.signature.required").unwrap().value,
            json!(true)
        );
    }

    #[test]
    fn entries_serialize_with_the_java_field_names() {
        let service = ConfigService::new(ConfigRegistry::protean());
        assert_eq!(
            serde_json::to_value(service.get("trace.enabled").unwrap()).unwrap(),
            json!({"key": "trace.enabled", "value": true, "tier": "LIVE", "liveApplicable": false})
        );
        let result = service.apply(&patch(json!({"nope": 1})), "rest");
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({"applied": false, "outcomes": [
                {"key": "nope", "tier": null, "outcome": "REJECTED_UNKNOWN", "reason": "unknown config key"}
            ]})
        );
    }
}
