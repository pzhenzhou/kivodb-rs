//! Construction proofs from authenticated input pages and confirmed outputs.
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use super::output::{Output, poisoned};
use super::{Root, edges};
use crate::api::EngineError;
use crate::checkpoint;
use crate::object_store::{self, ObjectBytes, ObjectIdentity};
use crate::resources::{Claim, Lease};
use crate::storage::analytics::page::VerifiedPage;

pub(super) struct EdgeProof {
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
pub(super) struct Evidence {
    borrowed: BTreeMap<BorrowedPage, Arc<EdgeProof>>,
    outputs: BTreeMap<String, Arc<EdgeProof>>,
}

/// A verified complete manifest construction. It retains both input and output
/// capabilities until the new root is installed; identity alone cannot adopt it.
#[must_use]
pub(crate) struct Construction {
    output: Arc<Output>,
    _inputs: Vec<Arc<Root>>,
    children: Vec<ObjectIdentity>,
    digest: [u8; 32],
    length: u64,
}
impl Construction {
    pub(crate) fn adopt(&self, manifest: ObjectIdentity) -> Result<Arc<Root>, EngineError> {
        self.output.check_key(&manifest.key)?;
        if manifest.sha256 != self.digest || manifest.length != self.length {
            return Err(checkpoint::corrupt("constructed manifest receipt"));
        }
        self.output
            .registry
            .constructed(manifest, self.children.clone())
    }
}
impl Output {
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
        let lease = self.registry.ledger.reserve(
            &mut self.registry.ledger.lock(),
            vec![Claim::global(
                "GC construction proof",
                bytes,
                self.registry.limits.scan_bytes,
            )],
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
            edges::page(page.page().map_err(checkpoint::corrupt)?.as_ref())?,
        )?;
        let old = {
            let mut evidence = self.evidence.lock().map_err(poisoned)?;
            let evidence = evidence
                .as_mut()
                .ok_or_else(|| checkpoint::corrupt("construction already sealed"))?;
            evidence.borrowed.insert(key, proof)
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
            return Err(checkpoint::corrupt("borrowed metadata identity"));
        }
        let children = crate::storage::analytics::zonemap::graph::children(bytes, caps)?;
        let key = BorrowedPage {
            pack: object.key.as_str().to_owned(),
            offset: 0,
        };
        let proof = self.proof(object, children)?;
        let old = {
            let mut evidence = self.evidence.lock().map_err(poisoned)?;
            evidence
                .as_mut()
                .ok_or_else(|| checkpoint::corrupt("construction already sealed"))?
                .borrowed
                .insert(key, proof)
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
            let evidence = evidence
                .as_mut()
                .ok_or_else(|| checkpoint::corrupt("construction already sealed"))?;
            if let Some(old) = evidence.outputs.get(&key)
                && (old.object != proof.object || old.children != proof.children)
            {
                return Err(checkpoint::corrupt("output receipt or edges changed"));
            }
            evidence.outputs.insert(key, proof)
        };
        drop(old);
        Ok(())
    }

    pub(crate) fn seal(
        self: &Arc<Self>,
        bytes: &ObjectBytes,
        inputs: Vec<Arc<Root>>,
    ) -> Result<Arc<Construction>, EngineError> {
        if inputs.iter().any(|input| !input.belongs_to(&self.registry)) {
            return Err(checkpoint::corrupt(
                "root capability belongs to another registry",
            ));
        }
        let evidence = self
            .evidence
            .lock()
            .map_err(poisoned)?
            .take()
            .ok_or_else(|| checkpoint::corrupt("construction already sealed"))?;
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
        let _scratch = self.registry.ledger.reserve(
            &mut self.registry.ledger.lock(),
            vec![Claim::global(
                "GC construction proof",
                scratch,
                self.registry.limits.scan_bytes,
            )],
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
                    return Err(checkpoint::corrupt("borrowed page identity conflict"));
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
                    return Err(checkpoint::corrupt(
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
                return Err(checkpoint::corrupt(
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
            return Err(checkpoint::corrupt("cyclic constructed graph"));
        }
        Ok(Arc::new(Construction {
            output: self.clone(),
            _inputs: inputs,
            children,
            digest: object_store::digest(bytes.as_slice()),
            length: bytes.len() as u64,
        }))
    }
}
fn insert(
    known: &mut BTreeMap<String, ObjectIdentity>,
    object: ObjectIdentity,
) -> Result<(), EngineError> {
    if let Some(old) = known.insert(object.key.as_str().to_owned(), object.clone())
        && old != object
    {
        return Err(checkpoint::corrupt("input graph identity conflict"));
    }
    Ok(())
}
