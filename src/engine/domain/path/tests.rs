use super::*;

fn path(parts: &[&str]) -> CanonicalPath {
    CanonicalPath::new(parts.iter().map(|s| s.to_string()).collect(), 64).unwrap()
}

#[test]
fn m9_path_normalization_and_order() {
    let mut keys = vec![
        path(&["a.b"]),
        path(&["a", "b"]),
        path(&[""]),
        path(&["é"]),
        path(&["e\u{301}"]),
    ];
    keys.sort();
    assert!(disjoint(&keys));
    assert_eq!(keys[0], path(&[""]));
    assert_eq!(keys[1], path(&["a", "b"]));
    assert_eq!(keys[1].encoded(), &[2, 0, 1, 0, 0, 0, 97, 1, 0, 0, 0, 98]);
    for p in keys {
        assert_eq!(CanonicalPath::decode(p.encoded()).unwrap(), p);
        for n in 0..p.encoded().len() {
            assert!(CanonicalPath::decode(&p.encoded()[..n]).is_err());
        }
    }
    assert!(!disjoint(&[path(&["a"]), path(&["a", "b"])]));
    assert!(!disjoint(&[path(&["a"]), path(&["a"])]));
    assert!(CanonicalPath::new(Vec::new(), 64).is_err());
    assert!(CanonicalPath::new(vec![String::new(); 65], 64).is_err());
    assert!(CanonicalPath::new(vec!["x".repeat(4091)], 64).is_err());
}

#[test]
fn m9_path_empty_ancestor_composition() {
    use serde_json::{Value, json};
    fn apply(value: &mut Option<Value>, parts: &[&str], op: Action<&Value>) {
        let mut slot = value.get_or_insert(Value::Null);
        for (i, name) in parts.iter().enumerate() {
            if !slot.is_object() {
                return;
            }
            let obj = slot.as_object_mut().unwrap();
            if i + 1 == parts.len() && matches!(op, Action::Unset) {
                obj.remove(*name);
                return;
            }
            if !obj.contains_key(*name) && matches!(op, Action::Unset) {
                return;
            }
            slot = obj.entry(*name).or_insert(Value::Null);
        }
        match op {
            Action::Ensure if !slot.is_object() => *slot = json!({}),
            Action::Set(v) => *slot = v.clone(),
            _ => {}
        }
    }
    let a = path(&["a"]);
    let b = path(&["a", "b"]);
    let c = path(&["a", "c"]);
    let edits = [
        (&b, Some(json!(1))),
        (&b, None),
        (&a, Some(json!([0]))),
        (&c, Some(Value::Null)),
        (&b, Some(json!(3))),
        (&a, None),
        (&c, Some(json!({}))),
    ];
    for start in [
        json!({}),
        json!({"a":7,"p":1}),
        json!({"a":{"z":3}}),
        json!([]),
    ] {
        for end in 1..=edits.len() {
            let mut expected = Some(start.clone());
            for (p, v) in &edits[..end] {
                let names = p.segments().collect::<Vec<_>>();
                if v.is_some() {
                    for len in 0..names.len() {
                        apply(&mut expected, &names[..len], Action::Ensure);
                    }
                }
                apply(
                    &mut expected,
                    &names,
                    v.as_ref().map_or(Action::Unset, Action::Set),
                );
            }
            for cut in 0..=end {
                let mut cells = BTreeMap::new();
                for i in (cut..end).chain(0..cut) {
                    let (p, v) = &edits[i];
                    let next = Cell::new(Stamp(1, i as u32), v.clone());
                    cells
                        .entry((*p).clone())
                        .and_modify(|old: &mut Cell<Value>| old.fold(&next))
                        .or_insert(next);
                }
                let mut actual = Some(start.clone());
                for (_, names, op) in actions(&cells, Stamp::default()) {
                    apply(&mut actual, &names, op);
                }
                assert_eq!(actual, expected);
                assert!(actions(&cells, Stamp(2, 0)).is_empty());
            }
        }
    }
}

#[test]
fn m9_path_shape_bound() {
    let mut maximum = Shape::default();
    let delta = Shape([1, 0, 0, 0, 16, 21]).at(&path(&["dense"])).unwrap();
    let base = Shape([99, 4, 32, 116, 64, 700]);
    for _ in 0..10_000 {
        maximum = maximum.join(delta);
    }
    let bound = base.combine(maximum).unwrap();
    assert_eq!(bound, Shape([101, 4, 33, 121, 64, 721]));
    let mut limits = DynamicLimits {
        max_nodes: 101,
        ..Default::default()
    };
    assert!(bound.certificate(0, &limits).is_ok());
    limits.max_nodes -= 1;
    assert!(bound.certificate(0, &limits).is_err());
    assert!(Shape([u64::MAX; 6]).combine(maximum).is_err());
}
