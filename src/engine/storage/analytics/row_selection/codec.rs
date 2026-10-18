use arrow_array::RecordBatch;

use super::*;
use crate::common::config::ArtifactCaps;
use crate::storage::analytics::page::arrays::{self, Cell};
use crate::storage::analytics::page::{self};
use crate::storage::analytics::*;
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
        let bitmap: roaring::RoaringBitmap = ranges
            .iter()
            .flat_map(|(a, b)| *a..*b)
            .map(|n| n as u32)
            .collect();
        let mut bytes = Vec::new();
        bitmap
            .serialize_into(&mut bytes)
            .map_err(|_| FormatError::Corruption("Roaring encode"))?;
        payloads.push(SelectionPayload::Bitmap(bytes));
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
            T(self.domain.table.clone()),
            T(self.domain.history.clone()),
            T(file.clone()),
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
        crate::storage::analytics::preflight::preflight_layout(
            &bytes,
            &schema,
            shape,
            caps.encoded,
            caps.decoded,
        )?;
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
        if shape.rows != 1 || shape.file_keys != 0 {
            return Err(FormatError::Corruption("selection page shape"));
        }
        let schema = selection_schema();
        // The declared shape is an upper bound: observed lists may not exceed it.
        let observed = preflight_page(
            bytes,
            &digest,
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
            domain: actual,
            number,
            payload,
            cardinality,
        })
    }
}
