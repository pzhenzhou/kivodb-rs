//! Fresh producer identities, upload protection, and construction proofs.
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use super::{Pin, Protection, Registry, Root, edges, poisoned};
use crate::common::identity;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::PACK_KEY_PREFIX;
use crate::format::page::VerifiedPage;
use crate::object_store::{self, ObjectBytes, ObjectIdentity, ObjectKey};
use crate::resources::Lease;

struct EdgeProof {
    object: ObjectIdentity,
    children: Vec<ObjectIdentity>,
    _lease: Lease,
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BorrowedPage {
    pack: String,
    offset: u64,
}
#[derive(Default)]
struct Evidence {
    borrowed: BTreeMap<BorrowedPage, Arc<EdgeProof>>,
    outputs: BTreeMap<String, Arc<EdgeProof>>,
}
enum EvidenceState {
    Open(Evidence),
    Sealed,
}
impl EvidenceState {
    fn open_mut(&mut self) -> Result<&mut Evidence, EngineError> {
        match self {
            Self::Open(evidence) => Ok(evidence),
            Self::Sealed => Err(failure::corrupt("construction already sealed")),
        }
    }

    fn take(&mut self) -> Result<Evidence, EngineError> {
        match std::mem::replace(self, Self::Sealed) {
            Self::Open(evidence) => Ok(evidence),
            Self::Sealed => Err(failure::corrupt("construction already sealed")),
        }
    }
}

/// Long-lived upload namespace capability shared by transport buffers and
/// sealed constructions, independent of build-time provenance evidence.
struct OutputScope {
    publication: String,
    registry: Arc<Registry>,
    _prefix_pin: Arc<Pin>,
    // No registry lock is held with this lock. Pins are acquired first, then
    // inserted. The temporary pin protects the key during that handoff.
    packs: Mutex<BTreeMap<String, Arc<Pin>>>,
}
impl OutputScope {
    fn hold_bytes(self: &Arc<Self>, bytes: ObjectBytes) -> Result<ObjectBytes, EngineError> {
        let length = bytes.len();
        Ok(ObjectBytes::from_bytes(
            bytes::Bytes::from_owner(ProtectedBytes {
                bytes,
                _scope: self.clone(),
            }),
            length,
        )?)
    }

    fn check_key(&self, key: &ObjectKey) -> Result<(), EngineError> {
        self.registry.check_healthy()?;
        let own_prefix = key
            .as_str()
            .strip_prefix("rust-analytics-1/checkpoint/")
            .and_then(|suffix| suffix.strip_prefix(&self.publication))
            .is_some_and(|suffix| suffix.starts_with('/'));
        if own_prefix
            || self
                .packs
                .lock()
                .map_err(poisoned)?
                .contains_key(key.as_str())
        {
            Ok(())
        } else {
            Err(EngineError::Conflict {
                reason: "upload key is outside its output capability".into(),
            })
        }
    }
}

/// One producer's namespace and build-time provenance collector. Only this
/// owner can allocate its pack keys. Clones share protection; callers cannot
/// recreate it from a saved string.
#[must_use]
pub(crate) struct Output {
    compaction: bool,
    scope: Arc<OutputScope>,
    evidence: Mutex<EvidenceState>,
}

struct ProtectedBytes {
    bytes: ObjectBytes,
    _scope: Arc<OutputScope>,
}
impl AsRef<[u8]> for ProtectedBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl std::fmt::Debug for Output {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Output")
            .field("publication", &self.scope.publication)
            .finish_non_exhaustive()
    }
}

/// A verified complete manifest construction. It retains both input and output
/// capabilities until the new root is installed; identity alone cannot adopt it.
#[must_use]
pub(crate) struct Construction {
    scope: Arc<OutputScope>,
    _inputs: Vec<Arc<Root>>,
    children: Vec<ObjectIdentity>,
    digest: [u8; 32],
    length: u64,
}
impl Construction {
    pub(crate) fn adopt(&self, manifest: ObjectIdentity) -> Result<Arc<Root>, EngineError> {
        self.scope.check_key(&manifest.key)?;
        if manifest.sha256 != self.digest || manifest.length != self.length {
            return Err(failure::corrupt("constructed manifest receipt"));
        }
        self.scope
            .registry
            .constructed(manifest, self.children.clone())
    }
}

/// Sealed manifest proof together with transport-protected manifest bytes.
#[must_use]
pub(crate) struct SealedConstruction {
    pub(crate) construction: Arc<Construction>,
    pub(crate) bytes: ObjectBytes,
}

impl Output {
    pub(crate) fn open(registry: &Arc<Registry>) -> Result<Arc<Self>, EngineError> {
        Self::open_for(registry, false)
    }

    pub(crate) fn open_for(
        registry: &Arc<Registry>,
        compaction: bool,
    ) -> Result<Arc<Self>, EngineError> {
        let publication = identity::fresh_id();
        let prefix = format!("rust-analytics-1/checkpoint/{publication}/");
        let pin = registry.protect(Protection::Prefix(prefix))?;
        let scope = Arc::new(OutputScope {
            publication,
            registry: registry.clone(),
            _prefix_pin: pin,
            packs: Mutex::new(BTreeMap::new()),
        });
        Ok(Arc::new(Self {
            scope,
            compaction,
            evidence: Mutex::new(EvidenceState::Open(Evidence::default())),
        }))
    }

    #[cfg(test)]
    pub(super) fn hold_bytes(&self, bytes: ObjectBytes) -> Result<ObjectBytes, EngineError> {
        self.scope.hold_bytes(bytes)
    }

    pub(crate) fn publication(&self) -> &str {
        &self.scope.publication
    }

    /// Allocate and protect before admitting encoding or upload. Retry owners
    /// retain the returned key; they do not allocate another key on retry.
    pub(crate) fn new_pack(&self) -> Result<ObjectKey, EngineError> {
        let key = ObjectKey::new(format!("{PACK_KEY_PREFIX}{}", identity::fresh_id()))?;
        let pin = self
            .scope
            .registry
            .protect(Protection::Key(key.as_str().into()))?;
        self.scope
            .packs
            .lock()
            .map_err(poisoned)?
            .insert(key.as_str().into(), pin);
        Ok(key)
    }

    /// A saved key alone is insufficient upload authority. This check requires
    /// the original live producer and rejects keys owned by another producer.
    pub(crate) fn check_key(&self, key: &ObjectKey) -> Result<(), EngineError> {
        self.scope.check_key(key)
    }

    fn proof(
        &self,
        object: ObjectIdentity,
        children: Vec<ObjectIdentity>,
    ) -> Result<Arc<EdgeProof>, EngineError> {
        let bytes = std::iter::once(&object)
            .chain(&children)
            .map(|object| object.key.as_str().len() as u64 + object.version.0.len() as u64 + 128)
            .sum::<u64>()
            .saturating_add(256);
        let lease = self.scope.registry.reserve_proof(
            self.compaction,
            bytes,
            "construction reference proof",
        )?;
        Ok(Arc::new(EdgeProof {
            object,
            children,
            _lease: lease,
        }))
    }

    /// VerifiedPage binds its bytes to the exact requested page reference. The
    /// final proof still checks that its pack is reachable from an input root.
    pub(crate) fn borrowed_page(&self, page: &VerifiedPage) -> Result<(), EngineError> {
        let reference = page.reference();
        let key = BorrowedPage {
            pack: reference.pack().object().key().to_owned(),
            offset: reference.range().offset(),
        };
        let proof = self.proof(
            edges::identity(reference.pack().object())?,
            edges::page(page.page().map_err(failure::corrupt)?.as_ref())?,
        )?;
        let old = {
            let mut evidence = self.evidence.lock().map_err(poisoned)?;
            evidence.open_mut()?.borrowed.insert(key, proof)
        };
        drop(old);
        Ok(())
    }

    /// The complete metadata object is authenticated before its edges enter
    /// this proof. seal still requires reachability from an input root.
    pub(crate) fn borrowed_metadata(
        &self,
        object: ObjectIdentity,
        bytes: &crate::object_store::VerifiedBytes,
        caps: crate::common::config::ArtifactCaps,
    ) -> Result<(), EngineError> {
        if object.length != bytes.bytes().len() as u64 || object.sha256 != bytes.sha256() {
            return Err(failure::corrupt("borrowed metadata identity"));
        }
        let children = crate::format::zonemap::graph::children(bytes, caps)?;
        let key = BorrowedPage {
            pack: object.key.as_str().to_owned(),
            offset: 0,
        };
        let proof = self.proof(object, children)?;
        let old = {
            let mut evidence = self.evidence.lock().map_err(poisoned)?;
            evidence.open_mut()?.borrowed.insert(key, proof)
        };
        drop(old);
        Ok(())
    }

    /// Producers call this only after encoding and receipt verification. Every
    /// reference is derived from the exact encoded page or metadata descriptor.
    pub(crate) fn confirmed(
        &self,
        object: ObjectIdentity,
        children: Vec<ObjectIdentity>,
    ) -> Result<(), EngineError> {
        self.check_key(&object.key)?;
        let key = object.key.as_str().to_owned();
        let proof = self.proof(object, edges::unique(children)?)?;
        let old = {
            let mut evidence = self.evidence.lock().map_err(poisoned)?;
            let evidence = evidence.open_mut()?;
            if let Some(old) = evidence.outputs.get(&key)
                && (old.object != proof.object || old.children != proof.children)
            {
                return Err(failure::corrupt("output receipt or edges changed"));
            }
            evidence.outputs.insert(key, proof)
        };
        drop(old);
        Ok(())
    }

    /// Seal provenance and attach output-namespace protection to `bytes` so
    /// transport clones retain pins without copying or re-hashing.
    pub(crate) fn seal(
        &self,
        bytes: ObjectBytes,
        inputs: Vec<Arc<Root>>,
    ) -> Result<SealedConstruction, EngineError> {
        if inputs
            .iter()
            .any(|input| !input.belongs_to(&self.scope.registry))
        {
            return Err(failure::corrupt(
                "root capability belongs to another registry",
            ));
        }
        let evidence = self.evidence.lock().map_err(poisoned)?.take()?;
        // The proof objects remain live while traversal maps hold copied keys
        // and identities. Reserve those two transient representations as well.
        let scratch = evidence
            .borrowed
            .values()
            .chain(evidence.outputs.values())
            .map(|proof| proof._lease.amount("GC construction proof"))
            .sum::<u64>()
            .saturating_mul(2)
            .saturating_add(64 << 10);
        let _scratch = self.scope.registry.reserve_proof(
            self.compaction,
            scratch,
            "construction traversal",
        )?;
        let mut known = BTreeMap::new();
        for input in &inputs {
            for object in input.children()? {
                insert(&mut known, object.clone())?;
            }
        }
        // Authenticate borrowed pages from known input packs. Unrelated pages
        // supplied by an adapter do not grant authority to their child objects.
        let mut pages = BTreeMap::<String, Vec<Arc<EdgeProof>>>::new();
        for (key, proof) in evidence.borrowed {
            pages.entry(key.pack).or_default().push(proof);
        }
        let mut ready: VecDeque<_> = known.keys().cloned().collect();
        while let Some(key) = ready.pop_front() {
            let Some(proofs) = pages.remove(&key) else {
                continue;
            };
            for proof in proofs {
                if known.get(&key) != Some(&proof.object) {
                    return Err(failure::corrupt("borrowed page identity conflict"));
                }
                for child in &proof.children {
                    if !known.contains_key(child.key.as_str()) {
                        ready.push_back(child.key.as_str().to_owned());
                    }
                    insert(&mut known, child.clone())?;
                }
            }
        }
        // Each output is checked, even when it is not in the final manifest.
        // No unknown edge can be smuggled through a newly uploaded pack.
        for proof in evidence.outputs.values() {
            for child in &proof.children {
                if known.get(child.key.as_str()) == Some(child) {
                    continue;
                }
                if evidence
                    .outputs
                    .get(child.key.as_str())
                    .is_none_or(|entry| &entry.object != child)
                {
                    return Err(failure::corrupt(
                        "output edge lacks input or output capability",
                    ));
                }
            }
        }
        let children = edges::manifest(bytes.as_slice())?;
        for child in &children {
            if known.get(child.key.as_str()) != Some(child)
                && evidence
                    .outputs
                    .get(child.key.as_str())
                    .is_none_or(|entry| &entry.object != child)
            {
                return Err(failure::corrupt(
                    "manifest edge lacks input or output capability",
                ));
            }
        }
        // A cycle of new objects has no authenticated immutable construction.
        let mut remaining = BTreeMap::<&str, usize>::new();
        let mut parents = BTreeMap::<&str, Vec<&str>>::new();
        let mut ready = VecDeque::new();
        for (key, proof) in &evidence.outputs {
            let mut count = 0;
            for child in &proof.children {
                if evidence.outputs.contains_key(child.key.as_str()) {
                    count += 1;
                    parents.entry(child.key.as_str()).or_default().push(key);
                }
            }
            remaining.insert(key, count);
            if count == 0 {
                ready.push_back(key.as_str());
            }
        }
        let mut complete = 0;
        while let Some(key) = ready.pop_front() {
            complete += 1;
            if let Some(dependents) = parents.remove(key) {
                for parent in dependents {
                    let count = remaining.get_mut(parent).expect("registered output parent");
                    *count -= 1;
                    if *count == 0 {
                        ready.push_back(parent);
                    }
                }
            }
        }
        if complete != evidence.outputs.len() {
            return Err(failure::corrupt("cyclic constructed graph"));
        }
        let digest = object_store::digest(bytes.as_slice());
        let length = bytes.len() as u64;
        let bytes = self.scope.hold_bytes(bytes)?;
        Ok(SealedConstruction {
            construction: Arc::new(Construction {
                scope: self.scope.clone(),
                _inputs: inputs,
                children,
                digest,
                length,
            }),
            bytes,
        })
    }
}

fn insert(
    known: &mut BTreeMap<String, ObjectIdentity>,
    object: ObjectIdentity,
) -> Result<(), EngineError> {
    if let Some(old) = known.insert(object.key.as_str().to_owned(), object.clone())
        && old != object
    {
        return Err(failure::corrupt("input graph identity conflict"));
    }
    Ok(())
}
