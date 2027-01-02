use arrow_array::RecordBatch;
use arrow_buffer::BooleanBufferBuilder;

use super::{Domain, DomainKind, RowSelection};
use crate::common::config::ArtifactCaps;
use crate::format::page::arrays::{self, Cell};
use crate::format::{
    FormatError, IpcBounds, PageExpectation, PageShape, SELECTION_PAGE_ROWS, SelectionPayload,
    page, preflight, selection_schema, selection_span,
};
#[derive(Clone, Debug, PartialEq)]
pub struct SelectionPage {
    domain: Domain,
    number: u64,
    payload: SelectionPayload,
    cardinality: u64,
}
impl SelectionPage {
    pub fn from_selection(
        selection: &RowSelection,
        number: u64,
        caps: ArtifactCaps,
    ) -> Result<Option<Self>, FormatError> {
        if !matches!(selection.domain.kind, DomainKind::File(_))
            || selection.domain.offset != 0
            || selection.domain.rows != selection.domain.total_rows
        {
            return Err(FormatError::Unsupported(
                "persistent memory or subdomain selection",
            ));
        }
        let local = selection.page(number)?;
        let cardinality = local.cardinality;
        if cardinality == 0 {
            return Ok(None);
        }
        let ranges = local.ranges(65536)?;
        let mut payloads = Vec::new();
        if cardinality == local.domain.rows {
            payloads.push(SelectionPayload::All);
        }
        payloads.push(SelectionPayload::Ranges(
            ranges.iter().map(|(a, b)| (*a as u32, *b as u32)).collect(),
        ));
        payloads.push(SelectionPayload::Positions(
            ranges
                .iter()
                .flat_map(|(a, b)| *a..*b)
                .map(|n| n as u16)
                .collect(),
        ));
        let mut bitmap = BooleanBufferBuilder::new(SELECTION_PAGE_ROWS);
        bitmap.append_n(SELECTION_PAGE_ROWS, false);
        for (start, end) in &ranges {
            for position in *start..*end {
                bitmap.set_bit(position as usize, true);
            }
        }
        payloads.push(SelectionPayload::Bitmap(bitmap.finish().values().to_vec()));
        let mut best: Option<(usize, Self)> = None;
        for payload in payloads {
            let candidate = Self {
                domain: selection.domain.clone(),
                number,
                payload,
                cardinality,
            };
            match candidate.encode(caps) {
                Ok((bytes, _)) => {
                    if best.as_ref().is_none_or(|(size, _)| bytes.len() < *size) {
                        best = Some((bytes.len(), candidate));
                    }
                }
                Err(FormatError::ResourceExhausted(_)) => {}
                Err(e) => return Err(e),
            }
        }
        best.map(|(_, p)| Some(p))
            .ok_or(FormatError::ResourceExhausted("selection page encoding"))
    }

    pub fn domain(&self) -> &Domain {
        &self.domain
    }

    pub fn number(&self) -> u64 {
        self.number
    }

    pub fn cardinality(&self) -> u64 {
        self.cardinality
    }

    pub fn payload(&self) -> &SelectionPayload {
        &self.payload
    }

    pub fn encode(&self, caps: ArtifactCaps) -> Result<(Vec<u8>, PageShape), FormatError> {
        use Cell::{Bytes as B, Fields as F, List as L, Text as T, U};
        let DomainKind::File(file) = &self.domain.kind else {
            return Err(FormatError::Unsupported("persistent memory selection"));
        };
        let (start, end) = selection_span(self.domain.rows, self.number)?;
        self.payload.validate(end - start, self.cardinality)?;
        let (ranges, positions, bitmap, items) = match &self.payload {
            SelectionPayload::All => (Cell::Null, Cell::Null, Cell::Null, 0),
            SelectionPayload::Ranges(v) => (
                L(v.iter()
                    .map(|(a, b)| F(vec![U(u64::from(*a)), U(u64::from(*b))]))
                    .collect()),
                Cell::Null,
                Cell::Null,
                v.len() as u64,
            ),
            SelectionPayload::Positions(v) => (
                Cell::Null,
                L(v.iter().map(|p| U(u64::from(*p))).collect()),
                Cell::Null,
                v.len() as u64,
            ),
            SelectionPayload::Bitmap(v) => (Cell::Null, Cell::Null, B(v.clone()), 0),
        };
        let schema = selection_schema();
        let shape = PageShape {
            rows: 1,
            file_keys: 0,
            key_bytes: 0,
            object_bytes: 0,
            selection_items: items,
        };
        let bounds = IpcBounds::for_schema(&schema, shape)?;
        if !bounds.fits(caps.encoded, caps.decoded) {
            return Err(FormatError::ResourceExhausted("selection page"));
        }
        let cells = vec![
            T(self.domain.table.to_string()),
            T(self.domain.history.to_string()),
            T(file.to_string()),
            U(self.domain.rows),
            U(self.number),
            U(start),
            U(end),
            U(self.cardinality),
            U(u64::from(self.payload.tag())),
            U(1),
            ranges,
            positions,
            bitmap,
        ];
        let arrays = schema
            .fields()
            .iter()
            .zip(cells)
            .map(|(f, c)| arrays::array(f, &[c]))
            .collect::<Result<_, _>>()?;
        let batch = RecordBatch::try_new(schema.clone(), arrays)
            .map_err(|_| FormatError::Corruption("selection batch"))?;
        let bytes = page::encode_batch(&batch)?;
        // The digest is computed once by the artifact writer, not here.
        preflight::preflight_layout(&bytes, &schema, shape, caps.encoded, caps.decoded)?;
        Ok((bytes, shape))
    }

    pub fn decode(
        bytes: &[u8],
        digest: [u8; 32],
        shape: PageShape,
        domain: &Domain,
        number: u64,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        if crate::object_store::digest(bytes) != digest {
            return Err(FormatError::Corruption("selection page digest"));
        }
        Self::decode_authenticated(bytes, shape, domain, number, caps)
    }

    /// The enclosing object authenticated these page bytes.
    pub(crate) fn decode_authenticated(
        bytes: &[u8],
        shape: PageShape,
        domain: &Domain,
        number: u64,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        if shape.rows != 1 || shape.file_keys != 0 {
            return Err(FormatError::Corruption("selection page shape"));
        }
        let schema = selection_schema();
        // The declared shape is an upper bound: observed lists may not exceed it.
        let observed = preflight::authenticated_page(
            bytes,
            &schema,
            PageExpectation {
                rows: 1,
                decoded_bytes: IpcBounds::for_schema(&schema, shape)?.decoded,
            },
            caps.encoded,
            caps.decoded,
        )?;
        if observed.selection_items > shape.selection_items {
            return Err(FormatError::Corruption("selection list capacity"));
        }
        let batch = page::decode_batch(bytes::Bytes::copy_from_slice(bytes), schema)?;
        let c = batch
            .columns()
            .iter()
            .map(|a| arrays::cell(a.as_ref(), 0))
            .collect::<Result<Vec<_>, _>>()?;
        let actual = Domain::new(
            c[0].text()?.into(),
            c[1].text()?.into(),
            DomainKind::File(c[2].text()?.into()),
            c[3].u()?,
        )?;
        let (start, end) = selection_span(actual.rows, number)?;
        if &actual != domain || c[4].u()? != number || c[5].u()? != start || c[6].u()? != end {
            return Err(FormatError::Corruption("selection page domain"));
        }
        if c[9].u()? != 1 {
            return Err(FormatError::Unsupported("selection encoding version"));
        }
        let tag = c[8].u()?;
        for (i, cell) in c.iter().enumerate().skip(10) {
            if i != match tag {
                2 => 10,
                3 => 11,
                4 => 12,
                _ => usize::MAX,
            } && !matches!(cell, Cell::Null)
            {
                return Err(FormatError::Corruption("selection payload nullability"));
            }
        }
        let payload = match tag {
            1 => SelectionPayload::All,
            2 => SelectionPayload::Ranges(
                c[10]
                    .list()?
                    .iter()
                    .map(|v| {
                        let f = v.fields()?;
                        Ok((f[0].u()? as u32, f[1].u()? as u32))
                    })
                    .collect::<Result<_, FormatError>>()?,
            ),
            3 => SelectionPayload::Positions(
                c[11]
                    .list()?
                    .iter()
                    .map(|v| v.u().map(|n| n as u16))
                    .collect::<Result<_, _>>()?,
            ),
            4 => SelectionPayload::Bitmap(c[12].bytes()?.to_vec()),
            _ => return Err(FormatError::Corruption("selection encoding")),
        };
        let cardinality = c[7].u()?;
        payload.validate(end - start, cardinality)?;
        Ok(Self {
            domain: domain.clone(),
            number,
            payload,
            cardinality,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::common::config::AnalyticsFormatLimits;
    use crate::format::row_selection::Membership;

    #[test]
    fn multi_page_file_selection_exceeds_one_page_budget() {
        use crate::format::zonemap::selection;
        use crate::format::{ObjectKind, ObjectRef};
        let mut limits = AnalyticsFormatLimits::reader_limits();
        let rows = selection::file_rows(&limits).unwrap();
        let domain = Domain::new(
            "t".into(),
            "h".into(),
            DomainKind::File("f".into()),
            rows as u64,
        )
        .unwrap();
        let pages = (0..(rows / SELECTION_PAGE_ROWS) as u64)
            .map(|number| {
                (
                    number,
                    SelectionPage {
                        domain: domain.clone(),
                        number,
                        cardinality: 32768,
                        payload: SelectionPayload::Bitmap(vec![0x55; 8192]),
                    },
                )
            })
            .collect();
        let bytes = selection::encode(&pages, limits.selection_page, limits.zonemap).unwrap();
        assert!(bytes.len() as u64 > limits.selection_page.decoded);
        let object = ObjectRef::new(
            "rust-analytics-1/checkpoint/test/selection-f".into(),
            "v1".into(),
            bytes.len() as u64,
            crate::object_store::digest(&bytes),
            ObjectKind::Selection,
        )
        .unwrap();
        let decoded = selection::decode(
            bytes.into(),
            &object,
            &domain,
            limits.selection_page,
            limits.zonemap,
        )
        .unwrap();
        assert_eq!(decoded, pages);
        limits.zonemap.encoded = 24 << 10;
        assert_eq!(selection::file_rows(&limits).unwrap(), SELECTION_PAGE_ROWS);
        limits.selection_page.encoded = 1024;
        assert!(selection::file_rows(&limits).is_err());
    }

    #[test]
    fn page_choice_matches_smallest_ipc_encoding_with_stable_ties() {
        let caps = AnalyticsFormatLimits::correctness_profile().selection_page;
        let domain =
            Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), 65536).unwrap();
        for (positions, tag) in [
            ((0..65536).collect::<Vec<_>>(), 1),
            ((100..1100).collect(), 2),
            (vec![0, 65535], 3),
            ((0..30_000).map(|ordinal| ordinal * 2).collect(), 4),
        ] {
            let selection = RowSelection::new(
                domain.clone(),
                Membership::Positions(Arc::new(positions.clone())),
            )
            .unwrap();
            let chosen = SelectionPage::from_selection(&selection, 0, caps)
                .unwrap()
                .unwrap();
            assert_eq!(chosen.payload.tag(), tag);
            let mut bitmap = BooleanBufferBuilder::new(SELECTION_PAGE_ROWS);
            bitmap.append_n(SELECTION_PAGE_ROWS, false);
            for ordinal in &positions {
                bitmap.set_bit(*ordinal as usize, true);
            }
            let candidates = [
                SelectionPayload::All,
                SelectionPayload::Ranges(
                    selection
                        .ranges(SELECTION_PAGE_ROWS)
                        .unwrap()
                        .into_iter()
                        .map(|(start, end)| (start as u32, end as u32))
                        .collect(),
                ),
                SelectionPayload::Positions(positions.into_iter().map(|p| p as u16).collect()),
                SelectionPayload::Bitmap(bitmap.finish().values().to_vec()),
            ];
            let minimum = candidates
                .into_iter()
                .filter_map(|payload| {
                    if matches!(payload, SelectionPayload::All)
                        && chosen.cardinality != SELECTION_PAGE_ROWS as u64
                    {
                        return None;
                    }
                    let page = SelectionPage {
                        payload,
                        ..chosen.clone()
                    };
                    match page.encode(caps) {
                        Ok((bytes, _)) => Some((bytes.len(), page.payload.tag())),
                        Err(FormatError::ResourceExhausted(_)) => None,
                        Err(error) => panic!("valid selection encoding failed: {error:?}"),
                    }
                })
                .min()
                .unwrap();
            let (bytes, shape) = chosen.encode(caps).unwrap();
            assert_eq!((bytes.len(), chosen.payload.tag()), minimum);
            assert_eq!(
                SelectionPage::decode(
                    &bytes,
                    crate::object_store::digest(&bytes),
                    shape,
                    &domain,
                    0,
                    caps
                )
                .unwrap(),
                chosen
            );
        }
    }
}
