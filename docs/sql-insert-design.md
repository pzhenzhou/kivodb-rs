# SQL INSERT and Dynamic values

Status: design and test-only DataFusion prototype. The public SQL writer remains reserved.

## Statement and result

Use DataFusion 55.2 to plan a single INSERT INTO the target table. Give the write session its own target provider. Keep the read session read-only. Accept an explicit column list in any order and require all declared columns. Accept VALUES and bound scalar parameters first. Defer INSERT SELECT, overwrite, RETURNING, SQL UPDATE and SQL DELETE until their separate contracts are specified.

A SQL INSERT uses native ordered batch upsert semantics. A repeated primary key replaces the previous complete row. One statement submits one native Put and returns its CommitResult. One successful statement has one revision. Multiple DataFusion partitions must not independently call Put. Preserve VALUES order across the Arrow batches.

## Constructing a Dynamic value

Use an explicit constructor for a JSON document.

    INSERT INTO events (id, value)
    VALUES (1, variant_from_json('{"region":"SG"}'))

The constructor parses a string with parquet_variant_compute::json_to_variant and converts the output to KivoDB's canonical Variant field. The production UDF must declare the extension on its return field. A SQL NULL input produces an absent SQL value. The string 'null' produces a present Variant null. A malformed document fails the statement. Bind untrusted application input as a parameter. Plain SQL strings represent strings when bound as native scalar input. They do not implicitly parse embedded JSON.

## Commit boundary and errors

Expose a parameterized write request alongside the existing exec convenience method. Own parameter buffers before accepting asynchronous work. Plan against the pinned target identity and schema. Collect all VALUES input into a bounded batch before submitting to the native writer. Reserve bytes before growing buffers, preserve the original order, and reject excess input before WAL. An error in a later input batch must leave earlier batches unpublished. After native acceptance, use the native ticket, cancellation and unknown-outcome rules. A dropped caller never resubmits a write.

## Evidence required before enabling SQL writes

The test-only prototype uses DataFusion's MemTable insert provider. It exercises prepared VALUES, objects, arrays, scalars, SQL NULL, JSON null, invalid JSON and typed extraction. Native integration still requires the same inputs through Writer, a failure in the last of several batches, the same key across batches, cancellation after acceptance and restart after WAL commit. Assert one receipt, the expected row order and one revision.
