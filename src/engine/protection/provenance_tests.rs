//! Capability forgery, handoff, and resource release checks.
use std::sync::Arc;

use super::{Output, Registry, edges};
use crate::object_store::{self, ObjectBytes, ObjectIdentity, ObjectKey, ObjectVersion};

fn object(output: &super::Output, name: &str) -> ObjectIdentity {
    ObjectIdentity {
        key: ObjectKey::new(format!(
            "rust-analytics-1/checkpoint/{}/{name}",
            output.publication()
        ))
        .unwrap(),
        version: ObjectVersion("v".into()),
        length: 1,
        sha256: [7; 32],
    }
}
fn manifest(schema: &ObjectIdentity) -> ObjectBytes {
    let bytes = serde_json::to_vec(&serde_json::json!({"format":"kivodb.manifest/analytics-1","schema":{"key":schema.key.as_str(),"version":schema.version.0,"length":schema.length,"sha256":schema.sha256},"primary":null,"files":null,"operations":null,"revisions":null})).unwrap();
    let len = bytes.len();
    ObjectBytes::new(bytes, len).unwrap()
}
fn receipt(output: &super::Output, bytes: &ObjectBytes) -> ObjectIdentity {
    ObjectIdentity {
        length: bytes.len() as u64,
        sha256: object_store::digest(bytes.as_slice()),
        ..object(output, "manifest.json")
    }
}
#[test]
fn root_rejects_unprotected_edges_foreign_capabilities_and_changed_receipts() {
    let registry = Arc::new(Registry::default());
    let output = Output::open(&registry).unwrap();
    let schema = object(&output, "schema");
    let bytes = manifest(&schema);
    assert!(
        output.seal(bytes.clone(), vec![]).is_err(),
        "identity alone is not output proof"
    );
    drop(output);
    let output = Output::open(&registry).unwrap();
    let schema = object(&output, "schema");
    output.confirmed(schema.clone(), vec![]).unwrap();
    let bytes = manifest(&schema);
    let sealed = output.seal(bytes.clone(), vec![]).unwrap();
    let proof = sealed.construction;
    let mut wrong = receipt(&output, &bytes);
    wrong.sha256 = [0; 32];
    assert!(proof.adopt(wrong).is_err());
    let root = proof.adopt(receipt(&output, &bytes)).unwrap();
    let foreign = Output::open(&Arc::new(Registry::default())).unwrap();
    assert!(foreign.seal(bytes.clone(), vec![root.clone()]).is_err());
    let next = Output::open(&registry).unwrap();
    let inherited = next.seal(bytes.clone(), vec![root.clone()]).unwrap();
    let next_root = inherited
        .construction
        .adopt(receipt(&next, &bytes))
        .unwrap();
    assert_eq!(edges::manifest(bytes.as_slice()).unwrap(), vec![schema]);
    drop((output, proof, sealed.bytes, inherited, next, root));
    assert_eq!(
        registry.state.lock().unwrap().pins.len(),
        1,
        "new root does not retain all historical generations"
    );
    drop(next_root);
    assert!(registry.state.lock().unwrap().pins.is_empty());
    assert_eq!(registry.ledger.used("GC construction proof"), 0);
}
#[test]
fn all_output_edges_are_checked_even_when_manifest_does_not_use_output() {
    let registry = Arc::new(Registry::default());
    let output = Output::open(&registry).unwrap();
    let schema = object(&output, "schema");
    output.confirmed(schema.clone(), vec![]).unwrap();
    let unknown = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/saved/schema").unwrap(),
        ..schema.clone()
    };
    output
        .confirmed(object(&output, "metadata-forged"), vec![unknown])
        .unwrap();
    assert!(output.seal(manifest(&schema), vec![]).is_err());
}

#[test]
fn prepared_authority_rechecks_slot_and_releases_the_last_pin_after_commit() {
    let r = Arc::new(Registry::default());
    let output = Output::open(&r).unwrap();
    let current = crate::authority::Current {
        format: 1,
        index_format: Some("analytics-1".into()),
        history: crate::common::identity::LogIdentity {
            table_id: "table".into(),
            history_epoch: "epoch".into(),
        },
        generation: 2,
        checkpoint: 8,
        publication: output.publication().into(),
        fence: "confirmed".into(),
        manifest: object(&output, "new"),
    };
    let parent = r
        .constructed_for_test(object(&output, "parent"), vec![])
        .unwrap();
    let next = r
        .constructed_for_test(current.manifest.clone(), vec![])
        .unwrap();
    assert!(r.prepare_authority(&current, Some(&next)).is_err());
    r.authority(&current.history, &parent).unwrap();
    assert!(r.prepare_authority(&current, Some(&parent)).is_err());
    let foreign = Arc::new(Registry::default());
    let forged = foreign
        .constructed_for_test(current.manifest.clone(), vec![])
        .unwrap();
    assert!(r.prepare_authority(&current, Some(&forged)).is_err());
    let prepared = r.prepare_authority(&current, Some(&next)).unwrap();
    let old = parent.object.clone();
    assert!(
        r.transfer(&prepared, &current.manifest, || panic!("parent mismatch"))
            .is_err()
    );
    r.retired(&current.history);
    assert!(
        r.transfer(&prepared, &old, || panic!("missing slot"))
            .is_err()
    );
    r.authority(&current.history, &parent).unwrap();
    let before = r.state.lock().unwrap().pins.len();
    let retired = r.transfer(&prepared, &old, || parent).unwrap();
    assert_eq!(retired.0.as_ref(), &old);
    assert_eq!(r.state.try_lock().unwrap().pins.len(), before);
    drop(retired);
    assert_eq!(r.state.lock().unwrap().pins.len() + 1, before);
    let poisoned = r.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = poisoned.state.lock().unwrap();
            panic!("injected protection poison");
        })
        .join()
        .is_err()
    );
    assert!(matches!(
        r.transfer(&prepared, &current.manifest, || panic!("poisoned slot")),
        Err(crate::domain::error::EngineError::ComponentFailed { .. })
    ));
}
