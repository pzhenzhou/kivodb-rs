//! Fixed-domain row selections. Range algebra does not expand All into positions.
mod codec;
use std::sync::Arc;

use arrow_buffer::BooleanBuffer;
pub use codec::SelectionPage;

use super::{FormatError, IDENTITY_CAP, selection_span};
use crate::common::identity::CommitSeq;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DomainKind {
    File(Arc<str>),
    Memory {
        run: crate::common::identity::RunId,
        csn: CommitSeq,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Domain {
    table: Arc<str>,
    history: Arc<str>,
    kind: DomainKind,
    rows: u64,
    offset: u64,
    total_rows: u64,
}
impl Domain {
    pub fn new(
        table: String,
        history: String,
        kind: DomainKind,
        rows: u64,
    ) -> Result<Self, FormatError> {
        if [&table, &history]
            .iter()
            .any(|s| s.is_empty() || s.len() > IDENTITY_CAP)
            || matches!(&kind,DomainKind::File(f) if f.is_empty()||f.len()>IDENTITY_CAP)
            || matches!(&kind, DomainKind::Memory { csn: 0, .. })
        {
            return Err(FormatError::Corruption("selection domain"));
        }
        Ok(Self {
            table: table.into(),
            history: history.into(),
            kind,
            rows,
            offset: 0,
            total_rows: rows,
        })
    }

    pub(crate) fn from_root(root: &crate::format::SelectionRoot) -> Self {
        let rows = root.domain().3;
        Self {
            table: root.table_id().clone(),
            history: root.history_id().clone(),
            kind: DomainKind::File(root.file_id().clone()),
            rows,
            offset: 0,
            total_rows: rows,
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn kind(&self) -> &DomainKind {
        &self.kind
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum Membership {
    All,
    None,
    Ranges(Arc<Vec<(u64, u64)>>),
    Positions(Arc<Vec<u64>>),
    Bitmap(BooleanBuffer),
}
#[derive(Clone, Debug, PartialEq)]
pub struct RowSelection {
    domain: Domain,
    membership: Membership,
    cardinality: u64,
}
impl RowSelection {
    pub fn new(domain: Domain, membership: Membership) -> Result<Self, FormatError> {
        let cardinality = match &membership {
            Membership::All => domain.rows,
            Membership::None => 0,
            Membership::Ranges(v) => {
                let mut end = None;
                let mut n = 0u64;
                for &(a, b) in v.iter() {
                    if a >= b || b > domain.rows || end.is_some_and(|e| a <= e) {
                        return Err(FormatError::Corruption("selection ranges"));
                    }
                    n = n
                        .checked_add(b - a)
                        .ok_or(FormatError::Corruption("selection count"))?;
                    end = Some(b);
                }
                n
            }
            Membership::Positions(v) => {
                if v.windows(2).any(|w| w[0] >= w[1]) || v.last().is_some_and(|p| *p >= domain.rows)
                {
                    return Err(FormatError::Corruption("selection positions"));
                }
                v.len() as u64
            }
            Membership::Bitmap(v) => {
                if v.len() as u64 != domain.rows {
                    return Err(FormatError::Corruption("selection bitmap domain"));
                }
                v.count_set_bits() as u64
            }
        };
        Ok(Self {
            domain,
            membership,
            cardinality,
        })
    }

    pub(crate) fn belongs_to(&self, domain: &Domain) -> bool {
        self.domain == *domain
    }

    pub fn domain(&self) -> &Domain {
        &self.domain
    }

    pub fn cardinality(&self) -> u64 {
        self.cardinality
    }

    pub fn membership(&self) -> &Membership {
        &self.membership
    }

    pub fn contains(&self, ordinal: u64) -> Result<bool, FormatError> {
        if ordinal >= self.domain.rows {
            return Err(FormatError::Corruption("selection ordinal"));
        }
        Ok(match &self.membership {
            Membership::All => true,
            Membership::None => false,
            Membership::Ranges(v) => {
                let i = v.partition_point(|r| r.0 <= ordinal);
                i > 0 && ordinal < v[i - 1].1
            }
            Membership::Positions(v) => v.binary_search(&ordinal).is_ok(),
            Membership::Bitmap(v) => v.value(ordinal as usize),
        })
    }

    fn ranges(&self, limit: usize) -> Result<Vec<(u64, u64)>, FormatError> {
        let mut out = Vec::new();
        let mut push = |a, b| -> Result<(), FormatError> {
            if let Some((_, end)) = out.last_mut()
                && *end == a
            {
                *end = b;
                return Ok(());
            }
            if out.len() == limit {
                return Err(FormatError::ResourceExhausted("selection range output"));
            }
            out.push((a, b));
            Ok(())
        };
        match &self.membership {
            Membership::All if self.domain.rows > 0 => push(0, self.domain.rows)?,
            Membership::Ranges(v) => {
                for &(a, b) in v.iter() {
                    push(a, b)?;
                }
            }
            Membership::Positions(v) => {
                for &p in v.iter() {
                    push(p, p + 1)?;
                }
            }
            Membership::Bitmap(v) => {
                for (start, end) in v.set_slices() {
                    push(start as u64, end as u64)?;
                }
            }
            _ => {}
        }
        Ok(out)
    }

    fn algebra(&self, other: &Self, difference: bool, limit: usize) -> Result<Self, FormatError> {
        if self.domain != other.domain {
            return Err(FormatError::Corruption("selection domain mismatch"));
        }
        if other.cardinality == 0 {
            return if difference {
                Ok(self.clone())
            } else {
                Self::new(self.domain.clone(), Membership::None)
            };
        }
        if other.cardinality == self.domain.rows {
            return if difference {
                Self::new(self.domain.clone(), Membership::None)
            } else {
                Ok(self.clone())
            };
        }
        if self.cardinality == 0 {
            return Ok(self.clone());
        }
        if let (Membership::Bitmap(a), Membership::Bitmap(b)) =
            (&self.membership, &other.membership)
        {
            return Self::new(
                self.domain.clone(),
                Membership::Bitmap(if difference { a & &!b } else { a & b }),
            );
        }
        let left = self.ranges(limit)?;
        let right = other.ranges(limit)?;
        let mut out = Vec::new();
        let mut j = 0;
        let mut push = |a, b| -> Result<(), FormatError> {
            if a < b {
                if out.len() == limit {
                    return Err(FormatError::ResourceExhausted("selection algebra output"));
                }
                if let Some((_, end)) = out.last_mut()
                    && *end == a
                {
                    *end = b;
                    return Ok(());
                }
                out.push((a, b));
            }
            Ok(())
        };
        for (start, end) in left {
            while j < right.len() && right[j].1 <= start {
                j += 1;
            }
            let mut cursor = start;
            let mut k = j;
            while k < right.len() && right[k].0 < end {
                let (a, b) = right[k];
                if difference {
                    push(cursor, a.min(end))?;
                    cursor = cursor.max(b.min(end));
                } else {
                    push(start.max(a), end.min(b))?;
                }
                k += 1;
            }
            if difference {
                push(cursor, end)?;
            }
        }
        Self::new(self.domain.clone(), Membership::Ranges(Arc::new(out)))
    }

    pub fn intersection(&self, other: &Self, max_ranges: usize) -> Result<Self, FormatError> {
        self.algebra(other, false, max_ranges)
    }

    pub fn difference(&self, other: &Self, max_ranges: usize) -> Result<Self, FormatError> {
        self.algebra(other, true, max_ranges)
    }

    /// Return one page in local offsets, without enumerating other pages.
    pub fn page(&self, number: u64) -> Result<RowSelection, FormatError> {
        let (start, end) = selection_span(self.domain.rows, number)?;
        let mut domain = self.domain.clone();
        domain.rows = end - start;
        domain.offset = self
            .domain
            .offset
            .checked_add(start)
            .ok_or(FormatError::Corruption("selection span overflow"))?;
        let membership = match &self.membership {
            Membership::All => Membership::All,
            Membership::None => Membership::None,
            Membership::Ranges(v) => Membership::Ranges(Arc::new(
                v.iter()
                    .skip_while(|(_, b)| *b <= start)
                    .take_while(|(a, _)| *a < end)
                    .map(|(a, b)| (a.max(&start) - start, b.min(&end) - start))
                    .collect(),
            )),
            Membership::Positions(v) => {
                let a = v.partition_point(|p| *p < start);
                let b = v.partition_point(|p| *p < end);
                Membership::Positions(Arc::new(v[a..b].iter().map(|p| p - start).collect()))
            }
            Membership::Bitmap(v) => {
                Membership::Bitmap(v.slice(start as usize, (end - start) as usize))
            }
        };
        Self::new(domain, membership)
    }

    /// Page numbers are generated lazily; an All selection over a huge domain
    /// never allocates a vector proportional to that domain.
    pub fn pages(&self) -> impl Iterator<Item = Result<(u64, RowSelection), FormatError>> + '_ {
        (0..self.domain.rows.div_ceil(super::SELECTION_PAGE_ROWS as u64))
            .map(|n| self.page(n).map(|page| (n, page)))
    }
}
#[cfg(test)]
mod tests;
