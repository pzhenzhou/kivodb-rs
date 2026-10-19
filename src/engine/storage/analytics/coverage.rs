use super::{FormatError, checked_sum};

/// Consecutive complete revisions. Counts authenticate coverage, not the
/// operation-to-result bijection, which the publication owner proves separately.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Coverage {
    first: u64,
    last: u64,
    revisions: u64,
    data: u64,
    schema: u64,
}

impl Coverage {
    pub fn new(
        first: u64,
        last: u64,
        revisions: u64,
        data: u64,
        schema: u64,
    ) -> Result<Self, FormatError> {
        let value = Self {
            first,
            last,
            revisions,
            data,
            schema,
        };
        if value == Self::default() {
            return Ok(value);
        }
        if first == 0
            || last < first
            || checked_sum(last - first, 1)? != revisions
            || checked_sum(data, schema)? != revisions
        {
            return Err(FormatError::Corruption("revision coverage"));
        }
        Ok(value)
    }

    pub fn fields(self) -> [u64; 5] {
        [
            self.first,
            self.last,
            self.revisions,
            self.data,
            self.schema,
        ]
    }

    /// Empty children are forbidden; an empty tree is represented at its root.
    pub fn append(self, right: Self) -> Result<Self, FormatError> {
        if self.revisions == 0 || right.revisions == 0 || checked_sum(self.last, 1)? != right.first
        {
            return Err(FormatError::Corruption("nonadjacent revision children"));
        }
        Self::new(
            self.first,
            right.last,
            checked_sum(self.revisions, right.revisions)?,
            checked_sum(self.data, right.data)?,
            checked_sum(self.schema, right.schema)?,
        )
    }

    pub fn check_root(self, checkpoint: u64, operations: u64) -> Result<(), FormatError> {
        if (checkpoint == 0 && self != Self::default())
            || (checkpoint != 0 && (self.first != 1 || self.last != checkpoint))
            || self.data != operations
        {
            return Err(FormatError::Corruption("root coverage or operation count"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn consecutive_schema_and_result_only_coverage() {
        let a = Coverage::new(1, 1, 1, 0, 1).unwrap();
        let b = Coverage::new(2, 4, 3, 3, 0).unwrap();
        a.append(b).unwrap().check_root(4, 3).unwrap();
        Coverage::default().check_root(0, 0).unwrap();
        assert!(a.append(Coverage::default()).is_err());
        assert!(a.append(a).is_err());
        assert!(Coverage::new(3, 2, 0, 0, 0).is_err());
        assert!(Coverage::new(0, 1, 2, 2, 0).is_err());
        assert!(Coverage::new(1, 1, 1, u64::MAX, 2).is_err());
        assert!(
            Coverage::new(1, u64::MAX, u64::MAX, u64::MAX, 0)
                .unwrap()
                .append(a)
                .is_err()
        );
        assert!(a.check_root(1, 1).is_err());
    }
}
