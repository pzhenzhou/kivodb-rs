//! Sparse page-number directory over the same COW tree as the other indexes.
//! Selection payload identities are supplied by the eventual pack/upload owner.
use super::*;
use crate::common::config::AnalyticsFormatLimits;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::tree::{BuildError, Candidate, Mutation, PageSet, Tree};
use crate::storage::analytics::*;
#[derive(Clone, Debug)]
pub struct SelectionDirectory {
    domain: Domain,
    tree: Tree,
}
impl SelectionDirectory {
    pub fn empty(domain: Domain, limits: AnalyticsFormatLimits) -> Result<Self, FormatError> {
        if !matches!(domain.kind, DomainKind::File(_)) || domain.rows == 0 || domain.offset != 0 {
            return Err(FormatError::Corruption("persistent selection domain"));
        }
        let tree = Tree::empty(
            PageSchema {
                directory: DirectoryKind::Selection,
                level: 0,
                table: domain.table.clone(),
                history: domain.history.clone(),
                comparator: crate::object_store::digest(b"kivodb.selection-u64/1"),
            },
            limits,
        )?;
        Ok(Self { domain, tree })
    }

    pub fn cardinality(&self) -> u64 {
        match self.tree.summary() {
            Some(SubtreeSummary::Count(n)) => *n,
            _ => 0,
        }
    }

    pub fn tree(&self) -> &Tree {
        &self.tree
    }

    /// All/None control roots need no persisted directory reference. The private
    /// candidate may still share pages until its owner installs the compact root.
    pub fn mode(&self) -> &str {
        if self.cardinality() == 0 {
            "none"
        } else if self.cardinality() == self.domain.rows {
            "all"
        } else {
            "paged"
        }
    }

    pub fn with_page(
        &self,
        number: u64,
        replacement: Option<(&SelectionPage, Arc<ObjectRef>)>,
        pages: &PageSet,
        workspace: u64,
    ) -> Result<(Self, Candidate), BuildError> {
        let (start, end) = selection_span(self.domain.rows, number)?;
        let value = if let Some((page, reference)) = replacement {
            if page.domain() != &self.domain
                || page.number() != number
                || reference.kind() != ObjectKind::Selection
            {
                return Err(FormatError::Corruption("selection replacement domain").into());
            }
            let (bytes, _) = page.encode(self.tree.limits().selection_page)?;
            if reference.length() != bytes.len() as u64
                || reference.digest() != &crate::object_store::digest(&bytes)
            {
                return Err(FormatError::Corruption("selection receipt").into());
            }
            Some(LeafValue::Selection {
                page: reference,
                span_start: start,
                span_end: end,
                cardinality: page.cardinality(),
            })
        } else {
            None
        };
        let candidate = self.tree.apply(
            &[Mutation {
                expected: Default::default(),
                key: number.to_be_bytes().to_vec(),
                value,
            }],
            pages,
            workspace,
        )?;
        let next = Self {
            domain: self.domain.clone(),
            tree: candidate.tree.clone(),
        };
        if next.cardinality() > self.domain.rows {
            return Err(FormatError::Corruption("selection root cardinality").into());
        }
        Ok((next, candidate))
    }

    /// None is returned only after an exact successful directory lookup. The
    /// caller must read and validate any returned reference; a missing object
    /// cannot be passed back as an empty page.
    pub fn page_ref(
        &self,
        number: u64,
        pages: &PageSet,
    ) -> Result<Option<Arc<ObjectRef>>, BuildError> {
        selection_span(self.domain.rows, number)?;
        match self.tree.lookup(&number.to_be_bytes(), pages)? {
            None => Ok(None),
            Some(LeafValue::Selection { page, .. }) => Ok(Some(page)),
            _ => Err(FormatError::Corruption("selection directory value").into()),
        }
    }
}
