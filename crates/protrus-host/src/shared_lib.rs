//! Protean's `SharedLibStore` and `SharedLibSignatureGate` (design 17 §4.4): the live shared-lib
//! store behind `/platform/shared-libs` and the shared-lib MCP tools.
//!
//! A lib is keyed by name, one active version per name. Each store-changing deploy or remove
//! publishes the next generation id; a deploy whose every lib already matches the store publishes
//! none. Nothing links a generation into a module yet (LIBRARY linking), so the generation is the
//! store's observable version only.

use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use protrus_web::{IncomingLib, SharedLibError, SharedLibSource, SharedLibsView, StoredLib};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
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

pub struct SharedLibStore {
    directory: PathBuf,
    trusted_keys: BTreeMap<String, VerifyingKey>,
    signature_required: AtomicBool,
    state: Mutex<StoreState>,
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
            trusted_keys,
            signature_required: AtomicBool::new(false),
            state: Mutex::new(StoreState { live, generation }),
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

    /// Binds `gate.signature.shared-lib-required` (LIVE), the signature gate's switch.
    pub fn bind_config(
        self: &std::sync::Arc<Self>,
        registry: &mut protrus_config::ConfigRegistry,
    ) -> Result<(), String> {
        let (reader, writer) = (self.clone(), self.clone());
        registry.bind(
            "gate.signature.shared-lib-required",
            std::sync::Arc::new(protrus_config::FnCell {
                get: move || serde_json::json!(reader.signature_required.load(Ordering::SeqCst)),
                set: move |value: &serde_json::Value| {
                    writer
                        .signature_required
                        .store(value.as_bool().unwrap_or(false), Ordering::SeqCst)
                },
            }),
        )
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
            .trusted_keys
            .get(key_id)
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
        fs::create_dir_all(&self.directory).map_err(failed)?;
        let metadata = serde_json::to_vec_pretty(lib)
            .map_err(|error| SharedLibError::Internal(error.to_string()))?;
        for (target, contents) in [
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
                Some(index) => staged[index] = stored.clone(),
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
        Ok(state.generation)
    }

    /// Future generations only: nothing in Protrus holds an earlier generation yet.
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
        state.live.remove(index);
        state.generation += 1;
        Ok(state.generation)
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
        assert_eq!(store.deploy(vec![signed("k1", b"A", b"A")]).unwrap(), 2);
        assert_eq!(
            store.get("acme").unwrap().unwrap().signer_key_id.as_deref(),
            Some("k1")
        );
        let _ = fs::remove_dir_all(dir);
    }
}
