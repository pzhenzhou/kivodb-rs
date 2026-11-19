# Dynamic columns in analytics files

The table schema defines one logical Dynamic value. Put, WAL, and Tail store the unshredded Parquet Variant. The SQL functions receive the same Arrow extension type from a checkpoint or compaction file. Different files in one snapshot can use different physical layouts.

## File layout

The data file stores the pinned logical Arrow schema in its schema metadata. The Vortex footer identifies the physical fields in this file. An unshredded Dynamic field has binary `metadata` and `value` children. A shredded field has these children and a `typed_value` child.

Each object node has a non-nullable `typed_value` struct and a non-nullable Boolean `object_present`. The Boolean records the validity of Arrow's original typed object. The user field names occur inside the typed struct. Each selected scalar has a nullable typed column and a nullable binary residual column. An explicit Variant null occupies the residual column. A missing leaf has neither value. Empty root metadata identifies a SQL NULL. A valid dictionary distinguishes Variant null and the empty object from SQL NULL.

The writer calls Arrow's `shred_variant` for the selected schema. It puts a value back into the residual column when its Variant type differs from the selected type. This preserves integer widths, decimal widths and scales, and timestamp units. Decimal32 and Decimal64 use Decimal128 physical columns with precisions 9 and 18. The reader restores their original widths before it calls `unshred_variant`. Nanosecond values exactly divisible by 1,000 remain in the residual column because the Arrow Variant builder can encode such a value in microseconds.

## Path selection

The file writer surveys the rows of each encoding attempt. The occurrence count includes an explicit Variant null. SQL NULL and missing fields contribute only to the total number of rows. The most frequent eligible non-null type determines the leaf type. Ties use Arrow data type order. The writer visits candidates in decreasing occurrence count and then in UTF-8 field sequence order. Arrays remain in residual data.

The `analytics_write` settings `shred_min_percent`, `shred_max_fields`, and `shred_max_depth` control selection. The field budget includes distinct ancestors and leaves. A zero field budget writes unshredded files. Selection uses the available encoding workspace. If the survey exceeds its budget, the writer uses the unshredded layout. Each smaller row range gets a new survey when the writer splits a file.

## Scan and pruning

Whole-value scans, PK reads, and compaction restore selected children together with residual values. They restore object validity before decoding. A scan that only extracts constant paths can project the requested branches. A typed path with complete statistics can read the scalar child directly from Vortex. The adapter supplies the small object structure that the SQL function needs. A mixed path also reads its residual data and dictionary. Row visibility applies before SQL conversion.

The zonemap shard carries a nullable binary `dynamic_paths` column. Each file contributes at most 16 KiB, subject to the file descriptor budget. Records contain the length-prefixed UTF-8 path components, a scalar type tag, a completeness flag, a typed SQL NULL count, and optional ordered bounds. Missing or incomplete records leave the file eligible. The type tags cover Boolean, Int32, Int64, Float64, Utf8, Binary, and UTC microsecond timestamps. Non-finite floating-point values leave the record incomplete.

The file selector compares statistics only for matching typed extractions. Untyped null checks retain their Variant semantics. A file with an unproven strict conversion remains eligible. For supported comparisons on complete paths, the scanner also gives Vortex the typed-column predicate. DataFusion evaluates the SQL predicate over the visible rows.
