//! Durable lexical discovery positions. A cursor never authorizes deletion.
use arrow_array::{Array, StringArray, StructArray, UInt8Array, UInt64Array};
use arrow_schema::{DataType, Field};

use super::arrays::Cell;
use super::values;
use crate::object_store::ObjectKey;
use crate::storage::analytics::FormatError;

/// Identity of a discovery round. The GC owner must not reuse a round identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SweepId(pub u64);

/// Fixed managed namespaces. CURRENT and unrelated objects are never scanned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SweepPrefix {
    Checkpoint = 1,
    DataPack = 2,
    GcSnapshot = 3,
    GcPack = 4,
}
impl SweepPrefix {
    /// Prefix supplied to the lexical LIST adapter, without a trailing slash.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Checkpoint => "rust-analytics-1/checkpoint",
            Self::DataPack => "rust-analytics-1/pack",
            Self::GcSnapshot => "rust-analytics-1/gc/snapshot",
            Self::GcPack => "rust-analytics-1/gc/pack",
        }
    }

    /// A path boundary is required; a shared string prefix is insufficient.
    pub fn contains(self, key: &ObjectKey) -> bool {
        key.as_str()
            .strip_prefix(self.as_str())
            .is_some_and(|suffix| suffix.starts_with('/') && suffix.len() > 1)
    }
}
impl TryFrom<u8> for SweepPrefix {
    type Error = FormatError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Checkpoint),
            2 => Ok(Self::DataPack),
            3 => Ok(Self::GcSnapshot),
            4 => Ok(Self::GcPack),
            _ => Err(FormatError::Unsupported("GC sweep prefix")),
        }
    }
}

/// Complete means discovery reached EOF, not that discovered work is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SweepState {
    Scanning = 1,
    Complete = 2,
    Paused = 3,
}
impl TryFrom<u8> for SweepState {
    type Error = FormatError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Scanning),
            2 => Ok(Self::Complete),
            3 => Ok(Self::Paused),
            _ => Err(FormatError::Unsupported("GC sweep state")),
        }
    }
}

/// One current round per namespace: at most four records in the sweep index.
/// A new round replaces the prior record. Work retains its original SweepId.
/// Persist progress with all work admitted through after_key in one snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SweepRecord {
    pub sweep: SweepId,
    pub prefix: SweepPrefix,
    /// Last durably processed key. None starts discovery at the prefix beginning.
    pub after_key: Option<ObjectKey>,
    pub state: SweepState,
    pub attempts: u64,
    /// Absolute Unix milliseconds; recovery preserves the retry deadline.
    pub retry_at_ms: u64,
    /// Bounded domain code; diagnostic text is not retained per cursor.
    pub error_code: u64,
}
impl SweepRecord {
    /// Fixed namespace key bounds record count independently of elapsed rounds.
    pub fn key(&self) -> Vec<u8> {
        vec![self.prefix as u8]
    }

    pub(super) fn validate(&self, key: &[u8]) -> Result<(), FormatError> {
        if key != [self.prefix as u8]
            || self
                .after_key
                .as_ref()
                .is_some_and(|key| !self.prefix.contains(key))
        {
            return Err(FormatError::Corruption("GC sweep scope or key binding"));
        }
        Ok(())
    }

    pub(super) fn object_bytes(&self) -> usize {
        self.after_key.as_ref().map_or(0, |key| key.as_str().len())
    }

    pub(super) fn cells(&self) -> Vec<Cell> {
        vec![
            Cell::U(self.sweep.0),
            Cell::U(self.prefix as u64),
            self.after_key
                .as_ref()
                .map_or(Cell::Null, |key| Cell::Text(key.as_str().into())),
            Cell::U(self.state as u64),
            Cell::U(self.attempts),
            Cell::U(self.retry_at_ms),
            Cell::U(self.error_code),
        ]
    }
}

pub(crate) fn fields() -> Vec<Field> {
    vec![
        Field::new("sweep_id", DataType::UInt64, false),
        Field::new("prefix", DataType::UInt8, false),
        Field::new("after_key", DataType::Utf8, true),
        Field::new("state", DataType::UInt8, false),
        Field::new("attempts", DataType::UInt64, false),
        Field::new("retry_at_ms", DataType::UInt64, false),
        Field::new("error_code", DataType::UInt64, false),
    ]
}

pub(super) struct Columns<'a> {
    sweep: &'a UInt64Array,
    prefix: &'a UInt8Array,
    after: &'a StringArray,
    state: &'a UInt8Array,
    attempts: &'a UInt64Array,
    retry_at_ms: &'a UInt64Array,
    error_code: &'a UInt64Array,
}
impl<'a> Columns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        Ok(Self {
            sweep: values::column(columns, 1, true)?,
            prefix: values::column(columns, 2, true)?,
            after: values::column(columns, 3, false)?,
            state: values::column(columns, 4, true)?,
            attempts: values::column(columns, 5, true)?,
            retry_at_ms: values::column(columns, 6, true)?,
            error_code: values::column(columns, 7, true)?,
        })
    }

    pub(super) fn get(&self, row: usize) -> Result<SweepRecord, FormatError> {
        Ok(SweepRecord {
            sweep: SweepId(self.sweep.value(row)),
            prefix: SweepPrefix::try_from(self.prefix.value(row))?,
            after_key: if self.after.is_null(row) {
                None
            } else {
                Some(
                    ObjectKey::new(self.after.value(row))
                        .map_err(|_| FormatError::Corruption("GC sweep cursor"))?,
                )
            },
            state: SweepState::try_from(self.state.value(row))?,
            attempts: self.attempts.value(row),
            retry_at_ms: self.retry_at_ms.value(row),
            error_code: self.error_code.value(row),
        })
    }
}

#[cfg(test)]
mod tests;
