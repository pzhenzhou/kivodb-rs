//! Deterministic workload generators.
use super::matrix::Scale;
use super::model::{Batch, Operation, SPACING, Workload};

/// SplitMix64. Deterministic and dependency-free.
struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// Appends with ten percent of rows late within the last twenty batches.
fn late_rows(random: &mut Random, sequence: &mut u64, window: u64, rows: usize) -> Vec<Operation> {
    (0..rows)
        .map(|_| {
            if *sequence > 0 && random.below(10) == 0 {
                let start = sequence.saturating_sub(window);
                let late = start + random.below(*sequence - start);
                Operation::Put(late * SPACING + 1 + random.below(SPACING - 1))
            } else {
                *sequence += 1;
                Operation::Put((*sequence - 1) * SPACING)
            }
        })
        .collect()
}

pub(crate) fn workloads(scale: Scale) -> Vec<Workload> {
    let batch = scale.batch_rows;
    let flushes = scale.flushes;
    let window = 20 * batch as u64;
    let batches = |make: &mut dyn FnMut(usize) -> Batch| (0..flushes).map(make).collect();
    let mut random = Random(0x5eed_0002);
    let ordered = batches(&mut |flush| Batch {
        operations: (0..batch)
            .map(|row| Operation::Put((flush * batch + row) as u64 * SPACING))
            .collect(),
        pause_after: false,
    });
    let mut sequence = 0;
    let late = batches(&mut |_| Batch {
        operations: late_rows(&mut random, &mut sequence, window, batch),
        pause_after: false,
    });
    let upsert = batches(&mut |_| Batch {
        operations: (0..batch)
            .map(|_| Operation::Put(random.below(scale.id_space) * SPACING))
            .collect(),
        pause_after: false,
    });
    let delete = batches(&mut |_| Batch {
        operations: (0..batch)
            .map(|_| {
                let key = random.below(scale.id_space) * SPACING;
                if random.below(10) < 3 {
                    Operation::Delete(key)
                } else {
                    Operation::Put(key)
                }
            })
            .collect(),
        pause_after: false,
    });
    let partition = batches(&mut |flush| Batch {
        operations: (0..batch)
            .map(|row| Operation::Put((random.below(4096) << 32) | (flush * batch + row) as u64))
            .collect(),
        pause_after: false,
    });
    let mut sequence = 0;
    let intermittent = batches(&mut |flush| {
        let rows = 64 + random.below((batch - 63) as u64) as usize;
        Batch {
            operations: late_rows(&mut random, &mut sequence, window, rows),
            pause_after: (flush + 1) % 10 == 0,
        }
    });
    // Explicit hour prefix. Four flushes per hour arrive in random order
    // within the hour; five percent of rows are late for the previous hour.
    let hour = batches(&mut |flush| {
        let current = (flush / 4) as u64 + 1;
        Batch {
            operations: (0..batch)
                .map(|_| {
                    let hour = current - u64::from(random.below(20) == 0);
                    Operation::Put((hour << 32) | (random.below(1 << 28) * SPACING))
                })
                .collect(),
            pause_after: false,
        }
    });
    vec![
        Workload {
            name: "ordered",
            batches: ordered,
        },
        Workload {
            name: "late",
            batches: late,
        },
        Workload {
            name: "upsert",
            batches: upsert,
        },
        Workload {
            name: "delete",
            batches: delete,
        },
        Workload {
            name: "partition",
            batches: partition,
        },
        Workload {
            name: "hour",
            batches: hour,
        },
        Workload {
            name: "intermittent",
            batches: intermittent,
        },
    ]
}

/// Put-only workloads for the real-path fidelity check, as key batches.
pub(crate) fn fidelity_workloads() -> Vec<(&'static str, Vec<Vec<u64>>)> {
    put_workloads(30, 64, 1000)
}

/// Put-only workloads as key batches. The public Put API has no delete
/// operation, so `delete` is not included. The streams are the matrix streams
/// at this scale.
pub(crate) fn put_workloads(
    flushes: usize,
    batch_rows: usize,
    id_space: u64,
) -> Vec<(&'static str, Vec<Vec<u64>>)> {
    let scale = Scale {
        flushes,
        batch_rows,
        id_space,
        rows_per_file: batch_rows,
        target_rows: 2 * batch_rows,
    };
    workloads(scale)
        .into_iter()
        .filter(|workload| workload.name != "delete")
        .map(|workload| {
            let batches = workload
                .batches
                .iter()
                .map(|batch| {
                    batch
                        .operations
                        .iter()
                        .map(|operation| match operation {
                            Operation::Put(key) => *key,
                            Operation::Delete(_) => unreachable!("put-only workload"),
                        })
                        .collect()
                })
                .collect();
            (workload.name, batches)
        })
        .collect()
}
