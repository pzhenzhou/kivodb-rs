//! Bounded admission for jobs that keep the physical layout intact.
use super::*;
use crate::checkpoint::compaction::catalog::Entry;
use crate::checkpoint::compaction::ordinal::Debt;

pub(in crate::write) struct Batch {
    pub inputs: Vec<Arc<Entry>>,
    pub input_bytes: u64,
    pub generation: Generation,
    more: bool,
}

impl Batch {
    pub(in crate::write) fn urgent(&self) -> bool {
        Debt::urgent(&self.inputs[0].state)
    }

    fn input_bytes(entry: &Entry) -> u64 {
        let mut bytes = entry
            .state
            .patches()
            .objects()
            .fold(0u64, |total, o| total.saturating_add(o.length()));
        // Cross-cut trimming may read the persisted selection during publication.
        if let crate::storage::analytics::SelectionMode::Flat(selection) =
            entry.state.deleted().mode()
        {
            bytes = bytes.saturating_add(selection.length());
        }
        if entry
            .ordinal
            .get()
            .is_some_and(|d| d.promotions().next().is_some())
        {
            bytes = bytes.saturating_add(entry.state.data().data().length());
        }
        bytes
    }

    pub(in crate::write) fn select(catalog: &Catalog, config: &CompactionConfig) -> Option<Self> {
        let mut inputs = Vec::new();
        let mut input_bytes = 0u64;
        let mut more = false;
        let urgent = |entry: &Arc<Entry>| Debt::urgent(&entry.state);
        for entry in catalog
            .entries
            .values()
            .filter(|e| urgent(e))
            .chain(catalog.entries.values().filter(|e| !urgent(e)))
        {
            if entry.live() == 0 {
                continue;
            }
            let Some(_) = entry.ordinal.get().filter(|d| d.due()) else {
                continue;
            };
            let bytes = Self::input_bytes(entry);
            if bytes > config.input_bytes {
                continue;
            }
            if inputs.len() >= config.max_inputs.min(config.max_output_files)
                || input_bytes.saturating_add(bytes) > config.input_bytes
            {
                more = true;
                break;
            }
            inputs.push(entry.clone());
            input_bytes += bytes;
        }
        (!inputs.is_empty()).then_some(Self {
            inputs,
            input_bytes,
            generation: catalog.generation,
            more,
        })
    }
}

impl State {
    pub(in crate::write) fn building_ordinal(&self) -> bool {
        self.ordinal.is_some()
    }

    pub(in crate::write) fn ordinal_inputs(
        &self,
        generation: u64,
    ) -> Result<Option<&[Arc<Entry>]>, EngineError> {
        match &self.ordinal {
            Some(batch) if batch.generation.0 != generation => {
                Err(EngineError::CompactionNoBenefit)
            }
            Some(batch) => Ok(Some(&batch.inputs)),
            None => Ok(None),
        }
    }

    /// The recovery fixture builds a descriptor-only proposal independently
    /// of selection. It still needs an I/O reservation until installation.
    #[cfg(test)]
    pub(in crate::write) fn reserve_ordinal_fixture(
        &mut self,
        config: &CompactionConfig,
        generation: u64,
    ) {
        assert_eq!(self.in_flight_io, 0);
        self.in_flight_io = config.target_bytes;
        self.ordinal = Some(Arc::new(Batch {
            generation: Generation(generation),
            inputs: Vec::new(),
            input_bytes: 0,
            more: false,
        }));
    }

    pub(in crate::write) fn installed_ordinal(
        &mut self,
        config: &CompactionConfig,
        uploaded: Option<u64>,
    ) -> Result<(), EngineError> {
        let input = self.ordinal.take().map_or(0, |b| b.input_bytes);
        self.lifecycle.ordinal_installed();
        self.settle_io(config, uploaded.map(|bytes| bytes.saturating_add(input)))
    }

    pub(in crate::write) fn admit_ordinal(
        &mut self,
        batch: Option<Batch>,
        generation: Generation,
        config: &CompactionConfig,
        retries: usize,
    ) -> Result<Option<f64>, EngineError> {
        if !self.enabled(config) {
            return Err(EngineError::Closed);
        }
        if self
            .catalog
            .as_ref()
            .is_none_or(|c| c.generation != generation)
            || self.candidate.is_some()
        {
            return Err(EngineError::CompactionNoBenefit);
        }
        self.dirty = self.resume.is_some();
        let Some(mut batch) = batch else {
            self.ordinal_retry = None;
            return Ok(None);
        };
        if self
            .ordinal_retry
            .is_some_and(|(g, n)| g == generation && n >= config.max_attempts)
        {
            return Ok(None);
        }
        if self.pause.is_some() {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction paused",
            });
        }
        self.expire_io(config, Instant::now());
        // Bound the batch by the remaining resource window only after
        // structural selection. Never discard the rest of the eligible set.
        let available = config
            .io_budget_bytes_per_window
            .saturating_sub(self.io_bytes)
            .saturating_sub(self.in_flight_io);
        let output = config.target_bytes.saturating_mul(retries as u64 + 1);
        let mut input = 0u64;
        let mut charge = 0u64;
        let mut count = 0;
        for entry in &batch.inputs {
            let next = input.saturating_add(Batch::input_bytes(entry));
            let total = next.saturating_add(output.saturating_mul(count as u64 + 1));
            if total > available {
                break;
            }
            count += 1;
            input = next;
            charge = total;
        }
        if count == 0 {
            self.ordinal_retry.get_or_insert((generation, 0));
            return Err(EngineError::ResourceExhausted {
                resource: "compaction rolling IO budget",
            });
        }
        batch.more |= count < batch.inputs.len();
        batch.inputs.truncate(count);
        batch.input_bytes = input;
        self.in_flight_io += charge;
        let score = batch.inputs.len() as f64 / charge.max(1) as f64;
        self.exhausted = None;
        self.ordinal = Some(Arc::new(batch));
        Ok(Some(score))
    }

    pub(super) fn finish_ordinal(
        &mut self,
        outcome: Result<&checkpoint::LocalReady, &EngineError>,
        config: &CompactionConfig,
    ) -> Result<(), EngineError> {
        if let Some(batch) = &self.ordinal
            && self
                .catalog
                .as_ref()
                .is_none_or(|c| c.generation != batch.generation)
        {
            self.ordinal = None;
            return self.settle_io(config, None);
        }
        match outcome {
            Ok(report) => self.lifecycle.ordinal_built(report),
            Err(error) => {
                if let Some(batch) = self.ordinal.take() {
                    if matches!(error, EngineError::CompactionNoBenefit) {
                        self.dirty |= batch.more;
                        self.ordinal_retry = None;
                    } else {
                        let attempts = self.ordinal_retry.map_or(0, |(_, n)| n);
                        self.ordinal_retry = Some((batch.generation, attempts + 1));
                    }
                }
                if !matches!(error, EngineError::CompactionNoBenefit) {
                    self.failure = LastFailure::Error(error.clone());
                }
                self.settle_io(config, None)?;
            }
        }
        Ok(())
    }
}
