//! Member accounting and access complexity at the index boundary.
use super::*;
use crate::resources::write_credit::{self, WriteAdmission, WriteCreditConfig};
use crate::resources::{Claim, Ledger};

#[tokio::test]
async fn m9_member_credit_prefix() {
    use crate::common::identity::TableHistory;
    const LIMIT: u64 = 503_316_480;
    let ledger = Arc::new(Ledger::with_write_credit(
        1,
        WriteCreditConfig::from_limits(2 * LIMIT, 32, 117_440_512),
    ));
    let id = TableHistory {
        table_id: "prefix".into(),
        history_id: "history".into(),
    };
    ledger.register_write_table(id.clone());
    let mut revisions = Vec::new();
    let mut segment = UpdateSegment::default();
    let path = CanonicalPath::new(vec!["dense".into()], 64).unwrap();
    let edits = [(path.clone(), true)];
    let mut touched = 0;
    let mut waits = 0;
    // Model 100-row three-key puts with 12-byte encoded keys and three
    // field memberships (snapshot::build). Hold the observed raw prefix
    // separately so only Q release can wake a blocked claim.
    let raw = ledger
        .reserve(
            &mut ledger.lock(),
            vec![Claim::history("raw retained", &id, 97_100_000, LIMIT)],
            "prefix",
        )
        .unwrap();
    for i in 1..=1667 {
        let patch = i * 170 / 1667 != (i - 1) * 170 / 1667;
        let ordinary = 5120 + 100 * (128 + 12 + 6 * (48 + 12) + 96);
        let request = if patch {
            segment.member_cost(100, 1, path.encoded().len() as u64) + ordinary
        } else {
            ordinary
        };
        let claims = vec![
            Claim::global("Q retained", request, LIMIT),
            Claim::history("Q retained", &id, request, LIMIT),
        ];
        let available = ledger.lock().available(&claims[0]);
        let lease = match write_credit::admit_write(
            &ledger,
            &id,
            claims,
            1000,
            std::time::Duration::from_secs(1),
            "prefix",
        )
        .unwrap()
        {
            WriteAdmission::Granted(lease) => lease,
            WriteAdmission::Wait { waiter, .. } => {
                eprintln!(
                    "prefix revision={i} Q retained available={available} requested={request} touched={touched}"
                );
                assert!(available < request);
                waits += 1;
                drop(revisions.drain(..1156));
                let lease = waiter.acquire().await.unwrap();
                eprintln!("woke after releasing Q through 1156, raw unchanged");
                lease
            }
        };
        if patch {
            let proof = Arc::new([1; 7]);
            let locations = (touched..touched + 100)
                .map(|j| (Container::Tail(j / 128), (j % 128) * 64))
                .collect::<Vec<_>>();
            let plan = segment
                .member_plan(5, &edits, locations.iter().cloned(), &mut BTreeMap::new())
                .unwrap();
            let mut bytes = 0;
            for (c, row) in locations {
                let key = Key::new(5, (c, 0), path.clone(), (row / 64) as u16);
                let item = Member {
                    pos: row as u16,
                    cell: Cell::new(Stamp(i, 0), None),
                    maximum: Shape::default(),
                    certificate: proof.clone(),
                    remap: None,
                };
                bytes += segment
                    .members
                    .merge(key, BTreeMap::from([(row as u16, item)]))
                    .unwrap();
            }
            assert!(plan.bytes(0) >= bytes);
            lease.shrink("Q retained", bytes + 5120 + 9600);
            touched += 100;
        }
        revisions.push(lease);
    }
    eprintln!(
        "prefix finished rows={touched} waits={waits} q={}",
        ledger.used("Q retained")
    );
    assert_eq!(touched, 17000);
    drop((segment, revisions, raw));
    assert_eq!(ledger.used("Q retained"), 0);
    assert_eq!(ledger.used("raw retained"), 0);
    assert_eq!(waits, 0);
}

#[test]
fn m9_member_map_allocation_bound() {
    use crate::write::allocation_probe;
    for (n, h) in [
        (0, 1),
        (9, 1),
        (10, 2),
        (79, 2),
        (80, 3),
        (639, 3),
        (640, 4),
        (5120, 5),
    ] {
        let cost = MapCost::at(n);
        assert_eq!(cost.replace, h * NODE_BYTES);
        if matches!(n, 10 | 80 | 640) {
            let before = MapCost::at(n - 1);
            assert_eq!(cost.peak, before.peak + 2 * NODE_BYTES);
            assert_eq!(cost.remove, before.remove + 4 * NODE_BYTES);
        }
    }
    let path = CanonicalPath::new(vec!["key".into()], 64).unwrap();
    let key = |i| Arc::new(Key::new(1, (Container::Tail(i), 0), path.clone(), 0));
    let value: Arc<[Member]> = Arc::from([]);
    let mut map = OrdMap::new();
    let mut busiest = 0;
    let mut leaf = 0;
    let mut branch = 0;
    for i in 0..17000 {
        let k = key(i);
        let pin = map.clone();
        let bound = MapCost::at(map.len() + 1);
        allocation_probe::LIVE_BYTES.set(Some((0, 0)));
        allocation_probe::start();
        map.insert(k.clone(), value.clone());
        let counts = allocation_probe::stop();
        let (net, peak) = allocation_probe::LIVE_BYTES.take().unwrap();
        assert!(net as u64 <= bound.insert && peak as u64 <= bound.peak);
        assert!(counts.bytes <= counts.calls * NODE_BYTES);
        busiest = busiest.max(counts.calls);
        drop(pin);
        let pin = map.clone();
        allocation_probe::start();
        map.insert(k, value.clone());
        let counts = allocation_probe::stop();
        assert!(counts.bytes <= bound.replace && counts.bytes <= counts.calls * NODE_BYTES);
        // A pinned replacement clones exactly one node per level. The
        // first two heights isolate the individual allocation sizes.
        if i == 0 {
            assert_eq!(counts.calls, 1);
            leaf = counts.bytes;
            assert!(leaf <= NODE_BYTES);
        } else if i == 16 {
            assert_eq!(counts.calls, 2);
            branch = counts.bytes - leaf;
            assert!(branch <= NODE_BYTES);
        }
        assert_eq!(pin.len(), map.len());
    }
    assert!(busiest >= 8, "must force cascading splits");
    let pin = map.clone();
    for i in (0..17000).step_by(2).chain((1..17000).step_by(2)) {
        let k = key(i);
        let before = map.clone();
        let bound = MapCost::at(before.len());
        allocation_probe::start();
        let removed = map.remove(&k);
        let counts = allocation_probe::stop();
        assert!(removed.is_some() && counts.bytes <= bound.remove);
        assert!(counts.bytes <= counts.calls * NODE_BYTES);
        assert_eq!(before.len(), map.len() + 1);
    }
    assert_eq!(pin.len(), 17000);
    assert!(map.is_empty());
    // Replay the same keys in a scattered order. Keep the original map
    // and each immediate predecessor pinned through the allocation probe.
    for i in 0..17000 {
        let k = key((i * 7919) % 17000);
        let before = map.clone();
        let bound = MapCost::at(before.len() + 1);
        allocation_probe::start();
        map.insert(k, value.clone());
        let counts = allocation_probe::stop();
        assert!(counts.bytes <= bound.peak);
        assert_eq!(before.len() + 1, map.len());
    }
    assert!(pin.keys().eq(map.keys()));
    eprintln!("member audit leaf={leaf} branch={branch} peak insert allocations={busiest}");
}

#[test]
fn m9_member_chunk_overlay() {
    use arrow_array::{Array, StringArray};
    let mut segment = UpdateSegment::default();
    let path = CanonicalPath::new(vec!["x".into()], 64).unwrap();
    let sibling = CanonicalPath::new(vec!["y".into()], 64).unwrap();
    let container = Container::Tail(2);
    let value: ArrayRef = Arc::new(StringArray::from(vec!["set"]));
    for row in [1, 65, 8193] {
        let pos = (row % WINDOW) as u16;
        let key = Key::new(
            5,
            (container.clone(), row / WINDOW),
            path.clone(),
            pos / CHUNK,
        );
        let item = Member {
            pos,
            cell: Cell::new(Stamp(2, 0), (row != 65).then(|| (value.clone(), 0))),
            maximum: Shape::default(),
            certificate: Arc::new([0; 7]),
            remap: None,
        };
        segment
            .members
            .merge(key, BTreeMap::from([(pos, item)]))
            .unwrap();
    }
    VISITS.set(0);
    LOOKUPS.set(0);
    assert!(segment.leaf_plan(&container, 5, Some(&sibling)) == LeafPlan::Clean);
    assert_eq!((VISITS.get(), LOOKUPS.get()), (3, 0));
    assert!(segment.leaf_plan(&container, 5, Some(&path)) == LeafPlan::Member);
    for rows in [
        vec![1, 1, 2, 65, 128, 130, 8193],
        vec![8193, 128, 1, 65, 1, 2, 130, 65, 8193],
    ] {
        LOOKUPS.set(0);
        let result = segment
            .overlay_member(
                5,
                &container,
                &path,
                Arc::new(StringArray::from(vec!["base"; rows.len()])),
                rows.iter().copied(),
                &|a| Ok(a.clone()),
            )
            .unwrap();
        let result = result.as_any().downcast_ref::<StringArray>().unwrap();
        for (i, r) in rows.into_iter().enumerate() {
            match r {
                65 => assert!(result.is_null(i)),
                1 | 8193 => assert_eq!(result.value(i), "set"),
                _ => assert_eq!(result.value(i), "base"),
            }
        }
        assert_eq!(LOOKUPS.get(), 4);
    }
}
