use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use protrus_core::ModuleId;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::{
    fs, io,
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

static ARTIFACT_WRITE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestV1 {
    pub api_version: String,
    pub kind: String,
    pub id: ModuleId,
    pub version: String,
    #[serde(
        default = "default_component_abi_version",
        skip_serializing_if = "is_default_component_abi_version"
    )]
    pub component_abi_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default)]
    pub routes: Vec<Route>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Shared libs this module links, by store name, in link order (design 17 §4.4). The server
    /// binds each name to the store's current generation at deploy time; the signature covers
    /// the names, not a digest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<ManifestDependency>,
    /// Promotion gate 3: what the server checks against the candidate before it routes to it
    /// (design 04 §3.1). Absent means no check, and keeps older artifact digests unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<VerificationPlan>,
    /// Promotion gate 1: the unit tests the module bundles, by name (Protean's descriptor
    /// `tests`). Each name is run through the component's `protrus:module/tests` export before
    /// the candidate is prepared (design 04 §3.2). Empty keeps older artifact digests unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests: Vec<String>,
    /// Protean's module `kind`: `LIBRARY` for a module that serves no routes and lends the WIT
    /// interfaces it lists in `exports` to modules naming it in `uses` (design 01 §6). Absent is
    /// `NORMAL` and keeps older artifact digests unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_kind: Option<String>,
    /// The WIT interfaces a LIBRARY lends (Protean's exported packages).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exports: Vec<String>,
    /// The LIBRARY modules this module links, by module id (Protean's `uses`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uses: Vec<String>,
    /// Protean's descriptor `isolationMode`: `in-process`, `worker` or `container`. Absent runs
    /// the module under the host's live `isolation.mode` and keeps older artifact digests
    /// unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation_mode: Option<String>,
    /// The host services this module's `bridge.call` reaches, as `service@version` (Protean's
    /// `bridgedInterfaces`; declaring any is Protean's `needsSharedBeans`). Absent keeps older
    /// artifact digests unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bridged_services: Vec<String>,
}

impl ManifestV1 {
    /// `bridged_services` as `(service, version)`; `None` when an entry is not `service@version`.
    pub fn bridged_service_keys(&self) -> Option<Vec<(String, String)>> {
        self.bridged_services
            .iter()
            .map(|entry| {
                let (service, version) = entry.rsplit_once('@')?;
                (!service.is_empty() && !version.is_empty())
                    .then(|| (service.to_owned(), version.to_owned()))
            })
            .collect()
    }
}

/// Protean `ModuleKind.LIBRARY`.
pub const LIBRARY_KIND: &str = "LIBRARY";

impl ManifestV1 {
    pub fn is_library(&self) -> bool {
        self.module_kind.as_deref() == Some(LIBRARY_KIND)
    }
}

/// Protean `VerificationPlan`, with its JSON names. Each omitted item skips that check.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerificationPlan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration: Option<Vec<VerificationProbe>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_thread: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_avg_latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_heap_growth_bytes: Option<u64>,
}

/// Protean `VerificationPlan.Probe`: one HTTP check of the candidate.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct VerificationProbe {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    pub path: String,
    pub expected_status: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_contains: Option<String>,
}

/// One shared lib a module declares in its signed manifest.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestDependency {
    pub name: String,
}

fn default_component_abi_version() -> u32 {
    1
}

fn is_default_component_abi_version(version: &u32) -> bool {
    *version == 1
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Route {
    pub method: String,
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactBundle {
    pub manifest: ManifestV1,
    pub files: BTreeMap<String, Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedArtifact {
    pub bundle: ArtifactBundle,
    pub signer_key_id: String,
    pub signature: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactDigest(pub String);

pub trait ArtifactRepository: Send + Sync {
    fn publish(&self, artifact: &SignedArtifact)
    -> Result<ArtifactDigest, ArtifactRepositoryError>;
    fn load(
        &self,
        digest: &ArtifactDigest,
    ) -> Result<Option<SignedArtifact>, ArtifactRepositoryError>;
}

#[derive(Default)]
pub struct MemoryArtifactRepository {
    artifacts: Mutex<BTreeMap<String, SignedArtifact>>,
}

impl ArtifactRepository for MemoryArtifactRepository {
    fn publish(
        &self,
        artifact: &SignedArtifact,
    ) -> Result<ArtifactDigest, ArtifactRepositoryError> {
        let digest = artifact.bundle.digest()?;
        self.artifacts
            .lock()
            .expect("artifact repository lock is not poisoned")
            .insert(digest.0.clone(), artifact.clone());
        Ok(digest)
    }
    fn load(
        &self,
        digest: &ArtifactDigest,
    ) -> Result<Option<SignedArtifact>, ArtifactRepositoryError> {
        Ok(self
            .artifacts
            .lock()
            .expect("artifact repository lock is not poisoned")
            .get(&digest.0)
            .cloned())
    }
}

pub struct FsArtifactRepository {
    root: PathBuf,
}

impl FsArtifactRepository {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
    fn path(&self, digest: &ArtifactDigest) -> PathBuf {
        self.root
            .join("artifacts")
            .join(format!("{}.json", digest.0))
    }
}

impl ArtifactRepository for FsArtifactRepository {
    fn publish(
        &self,
        artifact: &SignedArtifact,
    ) -> Result<ArtifactDigest, ArtifactRepositoryError> {
        let digest = artifact.bundle.digest()?;
        let path = self.path(&digest);
        if path.exists() {
            return Ok(digest);
        }
        let parent = path.parent().expect("artifact paths always have a parent");
        fs::create_dir_all(parent)?;
        let sequence = ARTIFACT_WRITE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temporary = parent.join(format!(
            ".{}.{}.{}.tmp",
            digest.0,
            std::process::id(),
            sequence
        ));
        let bytes = serde_json::to_vec(artifact)?;
        let result = (|| -> Result<(), io::Error> {
            let mut file = fs::File::create(&temporary)?;
            io::Write::write_all(&mut file, &bytes)?;
            file.sync_all()?;
            match fs::rename(&temporary, &path) {
                Ok(()) => {}
                // Another writer may have made the same content-addressed
                // object visible after our initial existence check. Its
                // completed object is the idempotent result of this publish.
                Err(_error) if path.exists() => {
                    let _ = fs::remove_file(&temporary);
                }
                Err(error) => return Err(error),
            }
            fs::File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(digest)
    }
    fn load(
        &self,
        digest: &ArtifactDigest,
    ) -> Result<Option<SignedArtifact>, ArtifactRepositoryError> {
        match fs::read(self.path(digest)) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

/// Convenience input for updates. It is never itself a deployable artifact:
/// applying it creates a complete candidate that must be digested and signed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactPatch {
    pub base_digest: ArtifactDigest,
    pub add_or_replace: BTreeMap<String, Vec<u8>>,
    pub remove: Vec<String>,
    pub version: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ArtifactError {
    #[error("invalid artifact path: {0}")]
    InvalidPath(String),
    #[error("manifest serialization: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("invalid signature")]
    InvalidSignature,
    #[error("patch base digest does not match the artifact")]
    PatchBaseMismatch,
    #[error("patch removes path more than once: {0}")]
    DuplicatePatchRemoval(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ArtifactRepositoryError {
    #[error(transparent)]
    Artifact(#[from] ArtifactError),
    #[error("filesystem error: {0}")]
    Io(#[from] io::Error),
    #[error("artifact serialization: {0}")]
    Serialization(#[from] serde_json::Error),
}

impl ArtifactBundle {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ArtifactError> {
        let json = canonical_json(serde_json::to_value(&self.manifest)?);
        let mut out = serde_json::to_vec(&json)?;
        out.push(b'\n');
        for (path, bytes) in &self.files {
            validate_path(path)?;
            frame(&mut out, path.as_bytes());
            frame(&mut out, bytes);
        }
        Ok(out)
    }
    pub fn digest(&self) -> Result<ArtifactDigest, ArtifactError> {
        let hash = Sha256::digest(self.canonical_bytes()?);
        let hex: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(ArtifactDigest(format!("sha256:{hex}")))
    }
    pub fn sign(&self, key: &SigningKey) -> Result<[u8; 64], ArtifactError> {
        Ok(key.sign(&self.canonical_bytes()?).to_bytes())
    }
    pub fn verify(&self, key: &VerifyingKey, signature: &[u8; 64]) -> Result<(), ArtifactError> {
        key.verify(&self.canonical_bytes()?, &Signature::from_bytes(signature))
            .map_err(|_| ArtifactError::InvalidSignature)
    }
    pub fn apply_patch(&self, patch: &ArtifactPatch) -> Result<Self, ArtifactError> {
        if self.digest()? != patch.base_digest {
            return Err(ArtifactError::PatchBaseMismatch);
        }
        let mut next = self.clone();
        for (path, contents) in &patch.add_or_replace {
            validate_path(path)?;
            next.files.insert(path.clone(), contents.clone());
        }
        let mut removals = std::collections::BTreeSet::new();
        for path in &patch.remove {
            validate_path(path)?;
            if !removals.insert(path) {
                return Err(ArtifactError::DuplicatePatchRemoval(path.clone()));
            }
            next.files.remove(path);
        }
        if let Some(version) = &patch.version {
            next.manifest.version = version.clone();
        }
        Ok(next)
    }
}

impl SignedArtifact {
    pub fn sign(
        bundle: ArtifactBundle,
        signer_key_id: impl Into<String>,
        key: &SigningKey,
    ) -> Result<Self, ArtifactError> {
        let signature = bundle.sign(key)?.to_vec();
        Ok(Self {
            bundle,
            signer_key_id: signer_key_id.into(),
            signature,
        })
    }
    /// Names no signer and carries no signature: what `gate.signature.required=false` admits.
    /// An artifact with either one set is signed and must verify (design 03 §4).
    pub fn is_unsigned(&self) -> bool {
        self.signer_key_id.is_empty() && self.signature.is_empty()
    }
    pub fn verify(&self, key: &VerifyingKey) -> Result<(), ArtifactError> {
        let signature = self
            .signature
            .as_slice()
            .try_into()
            .map_err(|_| ArtifactError::InvalidSignature)?;
        self.bundle.verify(key, &signature)
    }
}

fn frame(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(bytes);
}
fn validate_path(path: &str) -> Result<(), ArtifactError> {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        Err(ArtifactError::InvalidPath(path.into()))
    } else {
        Ok(())
    }
}
fn canonical_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(k, v)| (k, canonical_json(v)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect::<Map<_, _>>(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(canonical_json).collect()),
        primitive => primitive,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Arc, Barrier},
        thread,
    };
    #[test]
    fn verification_plan_round_trips_and_is_absent_from_old_digests() {
        let plain = bundle();
        let manifest = serde_json::to_value(&plain.manifest).unwrap();
        assert!(manifest.get("verification").is_none(), "no plan, no field: digests stay");
        // Protean's VerificationPlan JSON names.
        let plan: VerificationPlan = serde_json::from_value(serde_json::json!({
            "integration": [{"method": "GET", "path": "/verify/ping", "expectedStatus": 200,
                             "bodyContains": "vok"}],
            "loadPath": "/verify/ping", "concurrency": 8, "requestsPerThread": 20,
            "maxAvgLatencyMs": 2000, "maxHeapGrowthBytes": 200000000u64
        }))
        .unwrap();
        assert_eq!(plan.integration.as_ref().unwrap()[0].body_contains.as_deref(), Some("vok"));
        let mut declaring = plain.clone();
        declaring.manifest.verification = Some(plan.clone());
        let json = serde_json::to_value(&declaring.manifest).unwrap();
        assert_eq!(json["verification"]["loadPath"], "/verify/ping");
        assert_eq!(json["verification"]["integration"][0]["expectedStatus"], 200);
        let back: ManifestV1 = serde_json::from_value(json).unwrap();
        assert_eq!(back.verification, Some(plan));
        assert_ne!(declaring.digest().unwrap(), plain.digest().unwrap(), "the plan is signed");
    }
    fn bundle() -> ArtifactBundle {
        ArtifactBundle {
            manifest: ManifestV1 {
                verification: None,
                tests: Vec::new(),
                module_kind: None,
                exports: Vec::new(),
                uses: Vec::new(),
                isolation_mode: None,
                bridged_services: Vec::new(),
                api_version: "protrus.io/v1alpha1".into(),
                kind: "Module".into(),
                id: ModuleId::parse("hello").unwrap(),
                version: "1.0.0".into(),
                component_abi_version: 1,
                scope: None,
                routes: vec![Route {
                    method: "GET".into(),
                    path: "/hello".into(),
                }],
                capabilities: vec![],
                dependencies: Vec::new(),
            },
            files: BTreeMap::from([("component.wasm".into(), b"wasm".to_vec())]),
        }
    }
    #[test]
    fn digest_and_signature_cover_files() {
        let b = bundle();
        let key = SigningKey::from_bytes(&[7; 32]);
        let sig = b.sign(&key).unwrap();
        b.verify(&key.verifying_key(), &sig).unwrap();
        let mut changed = b.clone();
        changed
            .files
            .insert("component.wasm".into(), b"other".to_vec());
        assert!(changed.verify(&key.verifying_key(), &sig).is_err());
        assert_ne!(b.digest().unwrap(), changed.digest().unwrap());
    }
    #[test]
    fn traversal_is_rejected() {
        let mut b = bundle();
        b.files.insert("../secret".into(), vec![]);
        assert!(matches!(b.digest(), Err(ArtifactError::InvalidPath(_))));
    }
    #[test]
    fn a_manifest_id_that_is_not_a_module_id_does_not_deserialize() {
        let mut manifest = serde_json::to_value(bundle().manifest).unwrap();
        manifest["id"] = "../../escaped".into();
        let error = serde_json::from_value::<ManifestV1>(manifest).unwrap_err();
        assert!(error.to_string().contains("invalid module id"), "{error}");
    }
    #[test]
    fn patch_preserves_unmodified_files_and_requires_a_new_signature() {
        let mut base = bundle();
        base.files
            .insert("resources/old.txt".into(), b"old".to_vec());
        base.files
            .insert("resources/keep.txt".into(), b"keep".to_vec());
        let key = SigningKey::from_bytes(&[9; 32]);
        let signature = base.sign(&key).unwrap();
        let patch = ArtifactPatch {
            base_digest: base.digest().unwrap(),
            add_or_replace: BTreeMap::from([("resources/new.txt".into(), b"new".to_vec())]),
            remove: vec!["resources/old.txt".into()],
            version: Some("1.0.1".into()),
        };
        let candidate = base.apply_patch(&patch).unwrap();
        assert_eq!(candidate.files.get("resources/keep.txt").unwrap(), b"keep");
        assert!(!candidate.files.contains_key("resources/old.txt"));
        assert!(candidate.verify(&key.verifying_key(), &signature).is_err());
        assert_ne!(candidate.digest().unwrap(), base.digest().unwrap());
    }
    #[test]
    fn signed_artifact_binds_signer_and_bundle() {
        let key = SigningKey::from_bytes(&[4; 32]);
        let signed = SignedArtifact::sign(bundle(), "release-key", &key).unwrap();
        assert_eq!(signed.signer_key_id, "release-key");
        signed.verify(&key.verifying_key()).unwrap();
    }

    #[test]
    fn scope_is_signed_and_legacy_manifests_without_scope_still_load() {
        let key = SigningKey::from_bytes(&[6; 32]);
        let mut scoped = bundle();
        scoped.manifest.scope = Some("tenant-a".into());
        let signature = scoped.sign(&key).unwrap();
        let mut changed = scoped.clone();
        changed.manifest.scope = Some("tenant-b".into());
        assert!(changed.verify(&key.verifying_key(), &signature).is_err());

        let mut legacy = serde_json::to_value(bundle()).unwrap();
        legacy["manifest"].as_object_mut().unwrap().remove("scope");
        let decoded: ArtifactBundle = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.manifest.scope, None);
        assert_eq!(
            serde_json::to_value(decoded).unwrap()["manifest"].get("scope"),
            None
        );
    }
    #[test]
    fn filesystem_repository_round_trips_a_signed_artifact() {
        let root =
            std::env::temp_dir().join(format!("protrus-artifact-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let repository = FsArtifactRepository::new(&root);
        let key = SigningKey::from_bytes(&[5; 32]);
        let signed = SignedArtifact::sign(bundle(), "release-key", &key).unwrap();
        let digest = repository.publish(&signed).unwrap();
        assert_eq!(repository.load(&digest).unwrap(), Some(signed));
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn filesystem_repository_concurrently_publishes_the_same_digest() {
        let root = std::env::temp_dir().join(format!(
            "protrus-artifact-concurrent-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let repository = Arc::new(FsArtifactRepository::new(&root));
        let signed =
            SignedArtifact::sign(bundle(), "release-key", &SigningKey::from_bytes(&[6; 32]))
                .unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let repository = repository.clone();
                let signed = signed.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    repository.publish(&signed)
                })
            })
            .collect();
        let digests: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap().unwrap())
            .collect();
        assert_eq!(digests[0], digests[1]);
        assert_eq!(repository.load(&digests[0]).unwrap(), Some(signed));
        fs::remove_dir_all(root).unwrap();
    }
}
