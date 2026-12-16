//! A partial tuple needs only variable-width siblings from the old row.
use super::*;

impl KeyCodec {
    /// Project exactly one named tuple, including nested leaves and parents.
    pub(crate) fn visit_projected_key(
        &self,
        def: &TableDef,
        batch: &RecordBatch,
        id: KeyId,
        insert: &mut dyn FnMut(&[u8]),
    ) -> Result<(), KeyError> {
        let key = def
            .key(id)
            .ok_or(KeyError::InvalidInput("missing named key"))?;
        let mut values = BTreeMap::new();
        let needed = key
            .fields
            .iter()
            .flat_map(|p| p.0.iter().copied())
            .collect();
        bind_columns(
            def.fields(),
            batch.schema_ref().fields(),
            batch.columns(),
            &unique_columns(batch.schema_ref().fields())?,
            &needed,
            &mut values,
        )?;
        let leaves = key
            .fields
            .iter()
            .map(|p| &values[p.0.last().expect("key leaf")])
            .collect::<Vec<_>>();
        let mut bytes = Vec::new();
        for i in 0..batch.num_rows() {
            bytes.clear();
            let mut out = KeyBuf {
                bytes: &mut bytes,
                max: self.max_bytes,
            };
            out.write(&[1])?;
            for leaf in &leaves {
                leaf.encode(i, &mut out)?;
            }
            insert(&bytes);
        }
        Ok(())
    }

    pub(crate) fn check_assignment(
        &self,
        def: &TableDef,
        patch: &RecordBatch,
        slots: &[usize],
        present: &[Option<EncodedKey>],
        positions: &[Option<(usize, usize)>],
        stored: &[RecordBatch],
    ) -> Result<(), KeyError> {
        let primary = def.key(def.primary_key()).expect("validated primary key");
        let assigned = |id| {
            !primary.fields.iter().any(|p| p.0[0] == id)
                && def
                    .fields()
                    .iter()
                    .any(|f| f.id == id && patch.column_by_name(&f.name).is_some())
        };
        let mut bytes = Vec::new();
        for key in def
            .keys()
            .iter()
            .filter(|k| k.fields.iter().any(|p| assigned(p.0[0])))
        {
            for (row, &slot) in slots.iter().enumerate() {
                if present[slot].is_none() {
                    continue;
                }
                bytes.clear();
                let mut out = KeyBuf {
                    bytes: &mut bytes,
                    max: self.max_bytes,
                };
                out.write(&[1])?;
                for path in &key.fields {
                    let (field, _) = def.resolve(path)?;
                    let (source, i) = if assigned(path.0[0]) || primary.fields.contains(path) {
                        (patch, row)
                    } else {
                        let (_, width) = scalar_layout(&field.logical_type)?;
                        if width != 0 {
                            Scalar::SizeOnly(1 + width).encode(0, &mut out)?;
                            continue;
                        }
                        let (batch, offset) = positions[slot].expect("matched dependency");
                        (&stored[batch], offset)
                    };
                    let mut fields = def.fields();
                    let mut column: Option<&ArrayRef> = None;
                    for id in &path.0 {
                        let f = fields
                            .iter()
                            .find(|f| f.id == *id)
                            .ok_or(KeyError::InvalidInput("unknown key path"))?;
                        let value = match column {
                            Some(parent) => parent.as_struct().column_by_name(&f.name),
                            None => source.column_by_name(&f.name),
                        }
                        .ok_or(KeyError::InvalidInput("missing key dependency"))?;
                        if value.is_null(i) {
                            return Err(KeyError::InvalidInput("NULL key or parent"));
                        }
                        column = Some(value);
                        if let LogicalType::Struct { fields: children } = &f.logical_type {
                            fields = children
                        }
                    }
                    Scalar::bind(
                        column.expect("nonempty key path").as_ref(),
                        &field.logical_type,
                    )?
                    .encode(i, &mut out)?;
                }
            }
        }
        Ok(())
    }
}
