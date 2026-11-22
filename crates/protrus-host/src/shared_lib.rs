//! Protean's `SharedLibStore` and `SharedLibSignatureGate` (design 17 §4.4): the live shared-lib
//! store behind `/platform/shared-libs` and the shared-lib MCP tools.
//!
//! A lib is keyed by name, one active version per name. Each store-changing deploy or remove
//! publishes the next generation id; a deploy whose every lib already matches the store publishes
//! none. A module that declares a lib binds, at deploy, to the lib's current bytes as
//! `shared-lib:<name>@<sha256>` ([`SharedLibCatalog`]); the bytes are also kept under
//! `blobs/<sha256>`, so a module bound to an earlier version still links it after a replacement.

use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use protrus_core::GenerationId;
use protrus_gate::SharedLibCatalog;
use protrus_runtime_wasm::shared_lib::LinkedSharedLib;
use protrus_web::{IncomingLib, SharedLibError, SharedLibSource, SharedLibsView, StoredLib};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};

/// `SharedLibStore.SAFE`: the name and version charset, also the guard against path traversal
/// in the on-disk file names.
fn is_safe(text: &str) -> bool {
    let mut characters = text.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphanumeric())
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
        })
}

const SAFE_PATTERN: &str = "[A-Za-z0-9][A-Za-z0-9._-]*";

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct StoreState {
    /// Live libs in Java's `LinkedHashMap` order: first stored first, a replacement in place.
    live: Vec<StoredLib>,
    generation: u64,
}

/// Told the generations a store change left behind: each replaced or removed lib's previous
/// `shared-lib:<name>@<sha256>`. An added lib changes no module and is not reported, as in
/// Protean's `SharedLibInvalidator`.
pub type SharedLibChangeListener = Arc<dyn Fn(&[GenerationId]) + Send + Sync>;

pub struct SharedLibStore {
    directory: PathBuf,
    /// The host's signers plus `gate.signature.keys`, shared with module deploys.
    trust: std::sync::Arc<protrus_gate::TrustStore>,
    signature_required: AtomicBool,
    /// Protean `module.shared-lib.eager-invalidation` (LIVE, default true).
    eager_invalidation: AtomicBool,
    state: Mutex<StoreState>,
    listeners: Mutex<Vec<SharedLibChangeListener>>,
}

impl SharedLibStore {
    /// Reloads the persisted libs, as Java's `load` does at boot: metadata files in name order,
    /// skipping one whose bytes are missing. A non-empty store is published as generation 1.
    /// `trusted_keys` is the host's signer trust store, the same one module deploys verify against.
    pub fn open(
        directory: impl Into<PathBuf>,
        trusted_keys: BTreeMap<String, VerifyingKey>,
    ) -> Result<Self, String> {
        let directory = directory.into();
        let mut metadata = match fs::read_dir(&directory) {
            Ok(entries) => entries
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| format!("failed to scan shared-lib store: {error}"))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(format!("failed to scan shared-lib store: {error}")),
        };
        metadata.retain(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        });
        metadata.sort();
        let mut live = Vec::new();
        for path in metadata {
            let lib: StoredLib =
                serde_json::from_slice(&fs::read(&path).map_err(|error| error.to_string())?)
                    .map_err(|error| {
                        format!(
                            "failed to parse shared-lib metadata: {}: {error}",
                            path.display()
                        )
                    })?;
            if is_safe(&lib.name) && lib_file(&directory, &lib.name).is_file() {
                ensure_blob(&directory, &lib)?;
                live.push(lib);
            } else {
                eprintln!(
                    "{}",
                    serde_json::json!({
                        "event": "protrus_shared_lib_skipped",
                        "metadata": path.display().to_string(),
                        "reason": "metadata has no lib file"
                    })
                );
            }
        }
        let generation = u64::from(!live.is_empty());
        Ok(Self {
            directory,
            trust: std::sync::Arc::new(protrus_gate::TrustStore::new(trusted_keys)),
            signature_required: AtomicBool::new(false),
            eager_invalidation: AtomicBool::new(true),
            state: Mutex::new(StoreState { live, generation }),
            listeners: Mutex::new(Vec::new()),
        })
    }

    /// The store at `module.shared-lib-store-dir`, or `<state_root>/shared-libs` when that key
    /// is empty (Java's empty default is a temp directory; a host keeps its state under its root).
    pub fn from_registry(
        registry: &protrus_config::ConfigRegistry,
        state_root: &Path,
        trusted_keys: BTreeMap<String, VerifyingKey>,
    ) -> Result<std::sync::Arc<Self>, String> {
        let configured = registry
            .get("module.shared-lib-store-dir")
            .and_then(|entry| entry.value().as_str().map(str::to_owned))
            .filter(|directory| !directory.trim().is_empty());
        let directory = configured.map_or_else(|| state_root.join("shared-libs"), PathBuf::from);
        Self::open(directory, trusted_keys).map(std::sync::Arc::new)
    }

    /// The trust store this lib store verifies against. A deployment that uses this store binds
    /// `gate.signature.keys` to it as well as to its own, so modules and libs trust the same
    /// configured keys (Java's `SharedLibSignatureGate` and `SignatureGate` read the same map).
    pub fn trust(&self) -> std::sync::Arc<protrus_gate::TrustStore> {
        self.trust.clone()
    }

    /// Binds `gate.signature.shared-lib-required` (LIVE), the signature gate's switch, and
    /// `module.shared-lib.eager-invalidation` (LIVE), whether a change rebinds the modules bound
    /// to the previous bytes.
    pub fn bind_config(
        self: &std::sync::Arc<Self>,
        registry: &mut protrus_config::ConfigRegistry,
    ) -> Result<(), String> {
        for (key, flag) in [
            ("gate.signature.shared-lib-required", Self::signature_flag as fn(&Self) -> &AtomicBool),
            ("module.shared-lib.eager-invalidation", Self::eager_flag),
        ] {
            let (reader, writer) = (self.clone(), self.clone());
            registry.bind(
                key,
                std::sync::Arc::new(protrus_config::FnCell {
                    get: move || serde_json::json!(flag(&reader).load(Ordering::SeqCst)),
                    set: move |value: &serde_json::Value| {
                        flag(&writer).store(value.as_bool().unwrap_or(false), Ordering::SeqCst)
                    },
                }),
            )?;
        }
        Ok(())
    }

    fn signature_flag(&self) -> &AtomicBool {
        &self.signature_required
    }

    fn eager_flag(&self) -> &AtomicBool {
        &self.eager_invalidation
    }

    pub fn eager_invalidation(&self) -> bool {
        self.eager_invalidation.load(Ordering::SeqCst)
    }

    pub fn set_eager_invalidation(&self, eager: bool) {
        self.eager_invalidation.store(eager, Ordering::SeqCst);
    }

    /// Adds a listener told, after each store change and outside the store's lock, the
    /// generations it left behind.
    pub fn add_change_listener(&self, listener: SharedLibChangeListener) {
        self.listeners
            .lock()
            .expect("shared-lib listener lock is not poisoned")
            .push(listener);
    }

    fn notify(&self, previous: &[GenerationId]) {
        if previous.is_empty() {
            return;
        }
        let listeners = self
            .listeners
            .lock()
            .expect("shared-lib listener lock is not poisoned")
            .clone();
        for listener in listeners {
            listener(previous);
        }
    }

    /// Protean's `closeUnreferencedGenerations`: removes every kept blob that no live lib and
    /// no generation in `bound` uses. Returns how many were removed.
    pub fn collect_garbage(&self, bound: &BTreeSet<GenerationId>) -> usize {
        let state = self.lock();
        let mut used: BTreeSet<&str> = state.live.iter().map(|lib| lib.sha256.as_str()).collect();
        used.extend(bound.iter().filter_map(GenerationId::as_shared_lib).map(|(_, sha)| sha));
        let Ok(entries) = fs::read_dir(self.directory.join("blobs")) else {
            return 0;
        };
        let mut removed = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(sha) = name.to_str() else { continue };
            if !used.contains(sha) && fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
        }
        removed
    }

    pub fn set_signature_required(&self, required: bool) {
        self.signature_required.store(required, Ordering::SeqCst);
    }

    /// `SharedLibSignatureGate.enforce`: a no-op while the gate is off; otherwise the lib must
    /// carry an Ed25519 signature over its bytes from a trusted key.
    fn enforce_signature(&self, lib: &IncomingLib) -> Result<(), SharedLibError> {
        if !self.signature_required.load(Ordering::SeqCst) {
            return Ok(());
        }
        let rejected = |reason: String| SharedLibError::signature_rejected(&lib.name, &reason);
        let (Some(key_id), Some(signature)) = (&lib.signer_key_id, &lib.signature) else {
            return Err(rejected(
                "signature missing (signerKeyId/signature required)".into(),
            ));
        };
        let key = self
            .trust
            .key(key_id)
            .ok_or_else(|| rejected(format!("untrusted keyId={key_id}")))?;
        // `ModuleSigning.verify` answers false for an undecodable signature, too.
        let verified = protrus_web::java_base64_decode(signature)
            .and_then(|bytes| <[u8; 64]>::try_from(bytes).ok())
            .is_some_and(|bytes| {
                key.verify(&lib.bytes, &Signature::from_bytes(&bytes))
                    .is_ok()
            });
        if verified {
            Ok(())
        } else {
            Err(rejected(format!(
                "signature mismatch (tampered or wrong key) keyId={key_id}"
            )))
        }
    }

    fn validate(lib: &IncomingLib) -> Result<(), SharedLibError> {
        if !is_safe(&lib.name) {
            return Err(SharedLibError::invalid_argument(format!(
                "shared-lib name must match {SAFE_PATTERN}: {}",
                lib.name
            )));
        }
        if !is_safe(&lib.version) {
            return Err(SharedLibError::invalid_argument(format!(
                "shared-lib version must match {SAFE_PATTERN}: {}",
                lib.version
            )));
        }
        if lib.bytes.is_empty() {
            return Err(SharedLibError::invalid_argument(format!(
                "shared-lib {}: jar bytes are empty",
                lib.name
            )));
        }
        Ok(())
    }

    /// Writes the bytes, then the metadata, each through a temporary file and a rename.
    fn persist(&self, lib: &StoredLib, bytes: &[u8]) -> Result<(), SharedLibError> {
        let failed = |error: std::io::Error| {
            SharedLibError::Internal(format!(
                "failed to persist shared lib: {}: {error}",
                lib.name
            ))
        };
        fs::create_dir_all(self.directory.join("blobs")).map_err(failed)?;
        let metadata = serde_json::to_vec_pretty(lib)
            .map_err(|error| SharedLibError::Internal(error.to_string()))?;
        for (target, contents) in [
            (blob_file(&self.directory, &lib.sha256), bytes),
            (lib_file(&self.directory, &lib.name), bytes),
            (
                metadata_file(&self.directory, &lib.name),
                metadata.as_slice(),
            ),
        ] {
            let mut temporary = target.clone().into_os_string();
            temporary.push(format!(".{}.tmp", std::process::id()));
            let temporary = PathBuf::from(temporary);
            let result = (|| {
                let mut file = fs::File::create(&temporary)?;
                file.write_all(contents)?;
                file.sync_all()?;
                fs::rename(&temporary, &target)
            })();
            if result.is_err() {
                let _ = fs::remove_file(&temporary);
            }
            result.map_err(failed)?;
        }
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StoreState> {
        self.state
            .lock()
            .expect("shared-lib store lock is not poisoned")
    }
}

fn blob_file(directory: &Path, sha256: &str) -> PathBuf {
    directory.join("blobs").join(sha256)
}

/// A store written before blobs existed has only `<name>.lib`; copy it under its digest.
fn ensure_blob(directory: &Path, lib: &StoredLib) -> Result<(), String> {
    let blob = blob_file(directory, &lib.sha256);
    if blob.is_file() {
        return Ok(());
    }
    let failed = |error: std::io::Error| format!("failed to keep shared lib {}: {error}", lib.name);
    fs::create_dir_all(directory.join("blobs")).map_err(failed)?;
    fs::copy(lib_file(directory, &lib.name), blob).map_err(failed)?;
    Ok(())
}

impl SharedLibStore {
    /// Where each lib's bytes are kept as `<sha256>`; a worker or container reads its declared
    /// libs from here, read-only.
    pub fn blob_directory(&self) -> PathBuf {
        self.directory.join("blobs")
    }

    /// The bytes of each shared-lib generation in `generations`, in order, for linking; other
    /// generations are skipped. The bytes must still hash to the generation's digest.
    pub fn linked_libs(&self, generations: &[GenerationId]) -> Result<Vec<LinkedSharedLib>, String> {
        generations
            .iter()
            .filter_map(GenerationId::as_shared_lib)
            .map(|(name, sha256)| {
                let bytes = fs::read(blob_file(&self.directory, sha256))
                    .map_err(|error| format!("shared lib {name}@{sha256} is not stored: {error}"))?;
                if sha256_hex(&bytes) != sha256 {
                    return Err(format!("shared lib {name}@{sha256} does not match its digest"));
                }
                Ok(LinkedSharedLib {
                    name: name.to_owned(),
                    bytes: bytes.into(),
                })
            })
            .collect()
    }
}

impl SharedLibCatalog for SharedLibStore {
    fn current(&self, name: &str) -> Option<GenerationId> {
        self.lock()
            .live
            .iter()
            .find(|lib| lib.name == name)
            .map(|lib| GenerationId::shared_lib(&lib.name, &lib.sha256))
    }
    fn generation(&self) -> u64 {
        self.lock().generation
    }
}

fn lib_file(directory: &Path, name: &str) -> PathBuf {
    directory.join(format!("{name}.lib"))
}

fn metadata_file(directory: &Path, name: &str) -> PathBuf {
    directory.join(format!("{name}.json"))
}

impl SharedLibSource for SharedLibStore {
    fn view(&self) -> Result<SharedLibsView, SharedLibError> {
        let state = self.lock();
        Ok(SharedLibsView {
            generation: state.generation,
            libs: state.live.clone(),
        })
    }

    fn get(&self, name: &str) -> Result<Option<StoredLib>, SharedLibError> {
        Ok(self
            .lock()
            .live
            .iter()
            .find(|lib| lib.name == name)
            .cloned())
    }

    /// Java's controller and tool run the gate on every lib before the store sees the bundle.
    /// Unlike Java's store, which persists each lib as it goes, the whole bundle is checked
    /// before anything is written, so a rejected bundle leaves the store unchanged.
    fn deploy(&self, bundle: Vec<IncomingLib>) -> Result<u64, SharedLibError> {
        for lib in &bundle {
            self.enforce_signature(lib)?;
        }
        if bundle.is_empty() {
            return Err(SharedLibError::invalid_argument(
                "shared-lib deploy: bundle must contain at least one jar",
            ));
        }
        let mut state = self.lock();
        let mut staged = state.live.clone();
        let mut writes = Vec::new();
        let mut previous = Vec::new();
        for lib in bundle {
            Self::validate(&lib)?;
            let sha256 = sha256_hex(&lib.bytes);
            let existing = staged.iter().position(|stored| stored.name == lib.name);
            if let Some(index) = existing
                && staged[index].version == lib.version
            {
                if staged[index].sha256 == sha256 {
                    continue;
                }
                return Err(SharedLibError::coordinate_conflict(&lib.name, &lib.version));
            }
            let stored = StoredLib {
                name: lib.name,
                version: lib.version,
                sha256,
                size: lib.bytes.len() as u64,
                signer_key_id: lib.signer_key_id,
                signature: lib.signature,
            };
            match existing {
                Some(index) => {
                    if staged[index].sha256 != stored.sha256 {
                        previous.push(GenerationId::shared_lib(&staged[index].name, &staged[index].sha256));
                    }
                    staged[index] = stored.clone();
                }
                None => staged.push(stored.clone()),
            }
            writes.push((stored, lib.bytes));
        }
        if writes.is_empty() {
            return Ok(state.generation);
        }
        for (stored, bytes) in &writes {
            self.persist(stored, bytes)?;
        }
        state.live = staged;
        state.generation += 1;
        let generation = state.generation;
        drop(state);
        self.notify(&previous);
        Ok(generation)
    }

    /// The lib leaves the store; its blob stays for modules still bound to it.
    fn remove(&self, name: &str) -> Result<u64, SharedLibError> {
        let mut state = self.lock();
        let index = state
            .live
            .iter()
            .position(|lib| lib.name == name)
            .ok_or_else(|| SharedLibError::not_found(name))?;
        let failed = |error: std::io::Error| {
            SharedLibError::Internal(format!("failed to remove shared lib: {name}: {error}"))
        };
        for path in [
            lib_file(&self.directory, name),
            metadata_file(&self.directory, name),
        ] {
            match fs::remove_file(path) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(failed(error));
                }
                _ => {}
            }
        }
        let removed = state.live.remove(index);
        state.generation += 1;
        let generation = state.generation;
        drop(state);
        self.notify(&[GenerationId::shared_lib(&removed.name, &removed.sha256)]);
        Ok(generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use ed25519_dalek::{Signer, SigningKey};

    fn lib(name: &str, version: &str, bytes: &[u8]) -> IncomingLib {
        IncomingLib {
            name: name.into(),
            version: version.into(),
            bytes: bytes.to_vec(),
            signer_key_id: None,
            signature: None,
        }
    }

    fn directory(label: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "protrus-shared-lib-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&path);
        path
    }

    fn code(error: SharedLibError) -> &'static str {
        match error {
            SharedLibError::Problem { code, .. } => code,
            SharedLibError::Internal(_) => "INTERNAL",
        }
    }

    #[test]
    fn deploy_persists_and_advances_the_generation() {
        let dir = directory("deploy");
        let store = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        assert_eq!(
            store.view().unwrap().generation,
            0,
            "no uploads yet → still gen0"
        );
        assert_eq!(store.deploy(vec![lib("acme", "1.0.0", b"A")]).unwrap(), 1);
        assert!(dir.join("acme.lib").is_file() && dir.join("acme.json").is_file());
        assert_eq!(
            store.view().unwrap().libs,
            vec![StoredLib {
                name: "acme".into(),
                version: "1.0.0".into(),
                sha256: sha256_hex(b"A"),
                size: 1,
                signer_key_id: None,
                signature: None,
            }]
        );
        // Identical name+version+sha256 → no new generation; same coordinate, other bytes → conflict.
        assert_eq!(store.deploy(vec![lib("acme", "1.0.0", b"A")]).unwrap(), 1);
        let conflict = store.deploy(vec![lib("acme", "1.0.0", b"B")]).unwrap_err();
        assert_eq!(
            conflict,
            SharedLibError::coordinate_conflict("acme", "1.0.0"),
        );
        assert_eq!(store.view().unwrap().generation, 1);
        // A new version replaces the name in place; a bundle is one generation.
        assert_eq!(store.deploy(vec![lib("acme", "2.0.0", b"B")]).unwrap(), 2);
        assert_eq!(
            store
                .deploy(vec![lib("zeta", "1", b"Z"), lib("beta", "1", b"Y")])
                .unwrap(),
            3
        );
        let names: Vec<_> = store
            .view()
            .unwrap()
            .libs
            .into_iter()
            .map(|lib| lib.name)
            .collect();
        assert_eq!(names, ["acme", "zeta", "beta"]);
        assert_eq!(store.get("acme").unwrap().unwrap().version, "2.0.0");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn malformed_input_is_rejected_and_a_rejected_bundle_writes_nothing() {
        let dir = directory("invalid");
        let store = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        assert_eq!(code(store.deploy(vec![]).unwrap_err()), "INVALID_ARGUMENT");
        assert_eq!(
            store
                .deploy(vec![lib("../evil", "1.0.0", b"A")])
                .unwrap_err(),
            SharedLibError::invalid_argument(
                "shared-lib name must match [A-Za-z0-9][A-Za-z0-9._-]*: ../evil"
            )
        );
        assert_eq!(
            store.deploy(vec![lib("acme", "1.0.0", b"")]).unwrap_err(),
            SharedLibError::invalid_argument("shared-lib acme: jar bytes are empty")
        );
        assert_eq!(
            code(
                store
                    .deploy(vec![lib("good", "1", b"A"), lib("bad", "-1", b"B")])
                    .unwrap_err()
            ),
            "INVALID_ARGUMENT"
        );
        assert_eq!(
            store.view().unwrap(),
            SharedLibsView {
                generation: 0,
                libs: vec![]
            }
        );
        assert!(!dir.join("good.lib").exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn remove_advances_the_generation_and_restart_restores_the_store() {
        let dir = directory("remove");
        let store = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        store
            .deploy(vec![lib("acme", "1.0.0", b"A"), lib("beta", "1", b"B")])
            .unwrap();
        assert_eq!(store.remove("acme").unwrap(), 2);
        assert!(!dir.join("acme.lib").exists() && !dir.join("acme.json").exists());
        assert_eq!(
            store.remove("acme").unwrap_err(),
            SharedLibError::not_found("acme")
        );

        let reopened = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        let view = reopened.view().unwrap();
        assert_eq!(
            view.generation, 1,
            "a restored store is published as a new generation"
        );
        assert_eq!(view.libs, store.view().unwrap().libs);
        // Metadata whose bytes are gone is skipped, as Java's `loadOne` does.
        fs::remove_file(dir.join("beta.lib")).unwrap();
        let empty = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        assert_eq!(
            empty.view().unwrap(),
            SharedLibsView {
                generation: 0,
                libs: vec![]
            }
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn signature_gate_is_off_by_default_and_verifies_when_required() {
        let dir = directory("signature");
        let signer = SigningKey::from_bytes(&[7; 32]);
        let store = std::sync::Arc::new(
            SharedLibStore::open(
                &dir,
                BTreeMap::from([("k1".into(), signer.verifying_key())]),
            )
            .unwrap(),
        );
        assert_eq!(store.deploy(vec![lib("open", "1", b"A")]).unwrap(), 1);

        let mut registry = protrus_config::ConfigRegistry::protean();
        registry
            .initialize(
                "gate.signature.shared-lib-required",
                &serde_json::json!(true),
            )
            .unwrap();
        store.bind_config(&mut registry).unwrap();
        let signed = |key_id: &str, bytes: &[u8], signed_bytes: &[u8]| IncomingLib {
            signer_key_id: Some(key_id.into()),
            signature: Some(
                base64::engine::general_purpose::STANDARD
                    .encode(signer.sign(signed_bytes).to_bytes()),
            ),
            ..lib("acme", "1", bytes)
        };
        let rejected = |reason: &str| SharedLibError::signature_rejected("acme", reason);
        assert_eq!(
            store.deploy(vec![lib("acme", "1", b"A")]).unwrap_err(),
            rejected("signature missing (signerKeyId/signature required)")
        );
        assert_eq!(
            store.deploy(vec![signed("other", b"A", b"A")]).unwrap_err(),
            rejected("untrusted keyId=other")
        );
        // `gate.signature.keys` signers are trusted as soon as they are configured.
        store
            .trust()
            .set_configured(BTreeMap::from([("other".into(), signer.verifying_key())]));
        let beta = IncomingLib {
            name: "beta".into(),
            ..signed("other", b"B", b"B")
        };
        assert_eq!(store.deploy(vec![beta]).unwrap(), 2);
        store.trust().set_configured(BTreeMap::new());
        assert_eq!(
            store.deploy(vec![signed("other", b"C", b"C")]).unwrap_err(),
            rejected("untrusted keyId=other")
        );
        assert_eq!(
            store
                .deploy(vec![signed("k1", b"tampered", b"A")])
                .unwrap_err(),
            rejected("signature mismatch (tampered or wrong key) keyId=k1")
        );
        let detail = match rejected("x") {
            SharedLibError::Problem { detail, .. } => detail,
            SharedLibError::Internal(_) => unreachable!(),
        };
        assert_eq!(
            detail,
            "promotion gate shared-lib-signature failed: x — shared lib acme"
        );
        assert_eq!(store.deploy(vec![signed("k1", b"A", b"A")]).unwrap(), 3);
        assert_eq!(
            store.get("acme").unwrap().unwrap().signer_key_id.as_deref(),
            Some("k1")
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_bound_generation_keeps_its_bytes_after_a_replacement_or_removal() {
        let dir = directory("blobs");
        let store = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        store.deploy(vec![lib("acme", "1", b"A")]).unwrap();
        let first = store.current("acme").unwrap();
        assert_eq!(first, GenerationId::shared_lib("acme", &sha256_hex(b"A")));
        store.deploy(vec![lib("acme", "2", b"B")]).unwrap();
        let second = store.current("acme").unwrap();
        assert_ne!(first, second);
        store.remove("acme").unwrap();
        assert_eq!(store.current("acme"), None);
        let linked = store
            .linked_libs(&[first.clone(), GenerationId("module:other".into()), second])
            .unwrap();
        let bytes: Vec<_> = linked.iter().map(|lib| (lib.name.as_str(), &*lib.bytes)).collect();
        assert_eq!(bytes, vec![("acme", &b"A"[..]), ("acme", &b"B"[..])]);

        // A blob whose bytes no longer hash to the generation is refused.
        fs::write(blob_file(&dir, &sha256_hex(b"A")), b"tampered").unwrap();
        let error = store.linked_libs(&[first]).unwrap_err();
        assert_eq!(error, format!("shared lib acme@{} does not match its digest", sha256_hex(b"A")));

        // A store written before blobs gets one at open.
        let legacy = directory("legacy");
        let old = SharedLibStore::open(&legacy, BTreeMap::new()).unwrap();
        old.deploy(vec![lib("acme", "1", b"A")]).unwrap();
        fs::remove_dir_all(legacy.join("blobs")).unwrap();
        let reopened = SharedLibStore::open(&legacy, BTreeMap::new()).unwrap();
        let current = reopened.current("acme").unwrap();
        assert_eq!(&*reopened.linked_libs(&[current]).unwrap()[0].bytes, b"A");
        let _ = fs::remove_dir_all(dir);
        let _ = fs::remove_dir_all(legacy);
    }

    #[test]
    fn a_change_reports_replaced_and_removed_libs_but_not_additions() {
        let dir = directory("notify");
        let store = SharedLibStore::open(&dir, BTreeMap::new()).unwrap();
        let heard = Arc::new(Mutex::new(Vec::new()));
        let sink = heard.clone();
        store.add_change_listener(Arc::new(move |previous: &[GenerationId]| {
            sink.lock().unwrap().push(previous.to_vec())
        }));
        let taken = || std::mem::take(&mut *heard.lock().unwrap());
        store.deploy(vec![lib("acme", "1", b"A"), lib("beta", "1", b"B")]).unwrap();
        assert!(taken().is_empty(), "an addition changes no module");
        store.deploy(vec![lib("acme", "2", b"A")]).unwrap();
        assert!(taken().is_empty(), "a new version with the same bytes changes no module");
        store.deploy(vec![lib("acme", "3", b"C"), lib("gamma", "1", b"G")]).unwrap();
        assert_eq!(taken(), vec![vec![GenerationId::shared_lib("acme", &sha256_hex(b"A"))]]);
        store.remove("beta").unwrap();
        assert_eq!(taken(), vec![vec![GenerationId::shared_lib("beta", &sha256_hex(b"B"))]]);

        // Blobs that no live lib and no bound generation use are collected.
        let bound = BTreeSet::from([GenerationId::shared_lib("acme", &sha256_hex(b"A"))]);
        assert_eq!(store.collect_garbage(&bound), 1, "only beta's bytes go");
        assert!(blob_file(&dir, &sha256_hex(b"A")).is_file());
        assert!(!blob_file(&dir, &sha256_hex(b"B")).exists());
        let _ = fs::remove_dir_all(dir);
    }
}
