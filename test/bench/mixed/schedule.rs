use std::collections::VecDeque;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::operation::{Job, Mutation};
use crate::settings::{Arrival, RunKind, Settings};
use crate::workload::{Generator, SchemaPhase, mix};

pub struct Clock {
    pub next: Instant,
    pub ordinal: u64,
    pub max_requests: Option<u64>,
    rate: f64,
    arrival: Arrival,
    seed: u64,
    start: Instant,
}

impl Clock {
    pub fn new(start: Instant, rate: f64, arrival: Arrival, seed: u64, end: Instant) -> Self {
        Self {
            next: if rate == 0.0 { end } else { start },
            ordinal: 0,
            max_requests: None,
            rate,
            arrival,
            seed,
            start,
        }
    }

    /// Map ordinal to its exact cumulative arrival offset for piecewise-constant burst traffic:
    /// 1 second at 2.5x target followed by 3 seconds at 0.5x target (4-second period, mean 1.0x).
    fn burst_offset_seconds(ordinal: u64, rate: f64) -> f64 {
        let cycle_arrivals = 4.0 * rate;
        let burst_arrivals = 2.5 * rate;
        let pos = ordinal as f64;
        let cycle = (pos / cycle_arrivals).floor();
        let rem = pos - cycle * cycle_arrivals;
        let in_cycle = if rem < burst_arrivals {
            rem / burst_arrivals
        } else {
            1.0 + (rem - burst_arrivals) / (0.5 * rate)
        };
        cycle * 4.0 + in_cycle
    }

    pub fn advance(&mut self, end: Instant) {
        self.ordinal += 1;
        if self.max_requests == Some(self.ordinal) {
            self.next = end;
            return;
        }
        let max_offset = end.saturating_duration_since(self.start).as_secs_f64();
        let target = match self.arrival {
            Arrival::Steady => {
                let offset = (self.ordinal as f64 / self.rate).min(max_offset);
                self.start + Duration::from_secs_f64(offset)
            }
            Arrival::Burst => {
                let offset = Self::burst_offset_seconds(self.ordinal, self.rate).min(max_offset);
                self.start + Duration::from_secs_f64(offset)
            }
            Arrival::Poisson => {
                let uniform = (mix(self.seed.wrapping_add(self.ordinal)) >> 11) as f64;
                let unit = -((uniform + 1.0) / (1u64 << 53) as f64).ln();
                let step =
                    (unit / self.rate).min(end.saturating_duration_since(self.next).as_secs_f64());
                self.next + Duration::from_secs_f64(step)
            }
        };
        self.next = target.max(self.next + Duration::from_nanos(1));
    }
}

pub struct Keys {
    pub next: i64,
    live: VecDeque<i64>,
    limit: usize,
}

impl Keys {
    pub fn new(settings: &Settings) -> Self {
        let next = settings.effective_initial_rows() as i64;
        Self {
            next,
            live: ((next - settings.active_rows.min(next as usize) as i64)..next).collect(),
            limit: settings.active_rows,
        }
    }

    pub fn append_preloaded(&mut self, from: i64, to: i64) {
        self.next = self.next.max(to);
        self.live.extend(from..to);
        self.live
            .drain(..self.live.len().saturating_sub(self.limit));
    }

    pub fn len(&self) -> usize {
        self.live.len()
    }

    pub fn job(
        &mut self,
        settings: &Settings,
        random: u64,
        phase: SchemaPhase,
    ) -> crate::Result<Job> {
        let insert_w = u64::from(settings.insert_weight);
        let update_w = u64::from(settings.update_weight);
        let correct_w = u64::from(settings.correct_weight);
        let delete_w = u64::from(settings.delete_weight);
        let choice = random % (insert_w + update_w + correct_w + delete_w);
        let op = if choice < insert_w {
            Mutation::Insert
        } else if choice < insert_w + update_w {
            Mutation::Update
        } else if choice < insert_w + update_w + correct_w {
            Mutation::Correct
        } else {
            Mutation::Delete
        };
        if !matches!(op, Mutation::Insert) && self.live.len() < settings.batch_rows {
            return Err("active key set exhausted at the requested mutation mix".into());
        }
        let mut ids = Vec::with_capacity(settings.batch_rows);
        for index in 0..settings.batch_rows {
            let key = match op {
                Mutation::Insert => {
                    let id = self.next;
                    self.next += 1;
                    id
                }
                Mutation::Update | Mutation::Correct | Mutation::Delete => {
                    let sample = mix(random.wrapping_add(index as u64));
                    let len = self.live.len();
                    // The hot range contains the most recently active one percent of keys.
                    let width = if sample % 100 < u64::from(settings.write_hot_percent) {
                        (len / 100).max(1)
                    } else {
                        len
                    };
                    let idx = len - width + (mix(sample) as usize % width);
                    self.live
                        .swap_remove_front(idx)
                        .ok_or("missing active key")?
                }
            };
            ids.push(key);
        }
        if !matches!(op, Mutation::Delete) {
            self.live.extend(ids.iter().copied());
            self.live
                .drain(..self.live.len().saturating_sub(self.limit));
        }
        Ok(Job::Write { op, ids, phase })
    }
}

pub fn read(
    settings: &Settings,
    generator: &Generator,
    round_id: usize,
    ordinal: u64,
    row_clock: i64,
) -> Job {
    // Give every read request an independent ordinal so policies do not repeat
    // identical parameters back-to-back and artificially pre-warm the cache.
    let independent = ((round_id as u64) << 40) ^ ordinal;
    let random = mix(settings.seed ^ independent);
    let weight_sum: u64 = generator
        .workload
        .queries
        .iter()
        .map(|query| u64::from(query.weight))
        .sum();
    let mut weight = random % weight_sum;
    let query_index = if settings.run_kind == RunKind::Smoke {
        (ordinal as usize / settings.policies.len()) % generator.workload.queries.len()
    } else {
        generator
            .workload
            .queries
            .iter()
            .position(|query| {
                if weight < u64::from(query.weight) {
                    true
                } else {
                    weight -= u64::from(query.weight);
                    false
                }
            })
            .unwrap_or(0)
    };
    Job::Read {
        query: query_index,
        policy: settings.policies[ordinal as usize % settings.policies.len()],
        ordinal: independent,
        end: generator.clock(row_clock as u64),
        row_clock,
    }
}

pub struct RoundPlan {
    pub round_id: usize,
    pub read_rate: f64,
    pub write_rate: f64,
    pub duration: Duration,
    pub is_mixed: bool,
    pub mixed_index: Option<usize>,
    pub target_rows: Option<usize>,
}

pub fn round_plans(settings: &Settings) -> Vec<RoundPlan> {
    let total_rounds = settings.planned_round_count();
    let round_duration = |index: usize| -> Duration {
        if let Some(total) = settings.duration {
            let count = total_rounds as u64;
            let base = total.as_secs() / count;
            let remainder = total.as_secs() % count;
            Duration::from_secs(base + u64::from((index as u64) < remainder))
        } else {
            Duration::from_secs(settings.round_seconds)
        }
    };
    let mut plans = Vec::with_capacity(total_rounds);
    let mut next_round_id = 1;
    if !settings.row_steps.is_empty() {
        let mut mixed_idx = 0usize;
        for &target in &settings.row_steps {
            for (step_index, step) in settings.steps.iter().enumerate() {
                let index = plans.len();
                let read_scale = settings.read_steps.get(step_index).copied().unwrap_or(1.0);
                plans.push(RoundPlan {
                    round_id: next_round_id,
                    read_rate: settings.read_qps * read_scale,
                    write_rate: step * settings.write_batches_per_sec,
                    duration: round_duration(index),
                    is_mixed: settings.mode.is_mixed(),
                    mixed_index: settings.mode.is_mixed().then_some(mixed_idx),
                    target_rows: if step_index == 0 { Some(target) } else { None },
                });
                next_round_id += 1;
                mixed_idx += 1;
            }
        }
        return plans;
    }
    if settings.mode.read_only() || (settings.mode.is_mixed() && settings.read_qps > 0.0) {
        let index = plans.len();
        plans.push(RoundPlan {
            round_id: next_round_id,
            read_rate: settings.read_qps,
            write_rate: 0.0,
            duration: round_duration(index),
            is_mixed: false,
            mixed_index: None,
            target_rows: Some(settings.preload_rows),
        });
        if settings.mode.read_only() {
            return plans;
        }
        next_round_id += 1;
    }
    for (step_index, step) in settings.steps.iter().enumerate() {
        let index = plans.len();
        let read_scale = settings.read_steps.get(step_index).copied().unwrap_or(1.0);
        plans.push(RoundPlan {
            round_id: next_round_id,
            read_rate: settings.read_qps * read_scale,
            write_rate: step * settings.write_batches_per_sec,
            duration: round_duration(index),
            is_mixed: settings.mode.is_mixed(),
            mixed_index: settings.mode.is_mixed().then_some(step_index),
            target_rows: None,
        });
        next_round_id += 1;
    }
    plans
}

pub fn digest(hash: &mut Sha256, job: &Job, offset: Duration) {
    hash.update(offset.as_nanos().to_le_bytes());
    match job {
        Job::Write { op, ids, phase } => {
            hash.update(op.name());
            hash.update([u8::from(*phase == SchemaPhase::Evolved)]);
            for id in ids {
                hash.update(id.to_le_bytes());
            }
        }
        Job::Read {
            query,
            ordinal,
            end,
            ..
        } => {
            hash.update(b"query");
            hash.update((*query as u64).to_le_bytes());
            hash.update(ordinal.to_le_bytes());
            hash.update(end.to_le_bytes());
        }
    }
}
