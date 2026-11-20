# Code anchors for the practices

This file names the code that implements a practice today. The practices in
`SKILL.md` are the rules; these anchors are examples. Code can be renamed or
moved: confirm each anchor in `src/` before you cite it, and update this file
when it drifts.

| Practice | Anchor | Location |
| --- | --- | --- |
| 2 Verify once | `VerifiedPage`: a page that only the verifying constructor creates | `src/engine/format/page/mod.rs` |
| 2 Verify once | `VerifiedBytes`: object-store bytes after verification | `src/object_store/mod.rs` |
| 3 Size by actual values | `PageShape::object_bytes` and `PageShape::key_bytes`: actual maxima in a page | `src/engine/format/bounds.rs` |
| 3 Size by actual values | `OBJECT_STRING_CAP`: per-value object string cap, for admission only | `src/engine/domain/layout/refs.rs` |
| 3 Size by actual values | `ReferenceBound`: planning bound for a value that does not exist yet | `src/engine/domain/layout/refs.rs` |
| 4 Accounting matches live memory | `DECODED_COPIES`: one constant for the decoded-copy factor | `src/engine/format/bounds.rs` |
| 11 Remote requests | `S3Store::new`: configures zero SDK retries. `S3Store::sibling` creates an independent connection pool with shared request and byte limits | `src/object_store/s3.rs` |
| 11 Remote requests | `ObjectLimits::concurrent_requests`, `ObjectLimits::io_bytes`: requests and bytes in flight | `src/common/config/objects.rs` |
| 11 Remote requests | `ObjectLimits::max_object_bytes` and the `limit` argument of `S3Store::read`: response body bound | `src/common/config/objects.rs`; `src/object_store/s3.rs` |
| 11 Remote requests | `ObjectLimits::timeout`: configured transport and I/O timeout. Check queue waits and the caller’s total deadline separately | `src/common/config/objects.rs` |
