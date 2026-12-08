# Upstream mssql-tds gaps

## Pre-allocation response and column limits

Published `mssql-tds` 0.4.0 (source revision
`02d8a71b2588f5c700cbad637daccc242847c021`) exposes no caller-configurable
response/column decoding budget. This is a prerequisite for safely exposing
arbitrary SQL under an allocation cap, not something the bridge's row/output
limit can supply.

In the native `src/datatypes/decoder.rs`, `read_plp_bytes` allocates known-length
PLP values, `read_plp_chunks_unknown_len` grows unknown-length values, and legacy
TEXT/NTEXT/IMAGE paths allocate separately. Existing large hardcoded ceilings
are not a caller's response budget. `RowWriter::value_destination` only offers
storage for known-length PLP values; it cannot reject arbitrary allocation and
does not cover unknown-length PLP or legacy LOBs.

The native dependency must account for each value before allocation/reservation,
including decoded expansion such as float16-to-f32, and share a bounded budget
across metadata, values, result sets, and drained/skipped data. It must retire a
connection after a limit error, including errors during `close_query` or pool
recycling, so a partially consumed response is never reused. Bridge string
transcoding and JSON parsing also allocate after decoding; keep a separate
application output budget.

No bridge `decode_limits` option is exposed against 0.4.0: the required native
API and error contract must land and be verified first. `SET TEXTSIZE`,
post-decoding checks, truncating serialized output, and row streaming are not
equivalent safeguards.

## Float16 wire negotiation and acceptance

Published 0.4.0 already implements float16 vector serialization/deserialization
and verifies negotiated V2 for RPC values, including typed NULLs. A new
serializer is not required in the bridge. `Config::vector_version` forwards the
requested Off/V1/V2 feature without changing the existing V2 default.

An acceptance run against SQL Server 2025 CU10 (17.0.5035.5), with compatibility
170 and `PREVIEW_FEATURES = ON` in the login database, still negotiated V1.
Float16 RPC was rejected locally with
`Vector float16 parameters require negotiated vector version 2; current version is 1.`
Bulk metadata exposed the float16 destination as non-vector, so a native vector
row was also rejected rather than sent as text. Restarting that owned fixture
and trying an immediate RPC over validated TDS 8.0 Strict encryption did not
change the V1 acknowledgement.

Native JSON and float32 RPC/prepared/bulk acceptance pass on that target.
The two ignored tests in `tests/native_types.rs` require actual V2 negotiation
and retain strict native-type and rounding assertions. Run them with
`cargo test --locked --test native_types -- --ignored` on a V2-capable server
before claiming float16 transport acceptance or removing an application's
explicit CAST/text path. No negotiation override or implicit fallback is used.

## `ColumnMetadata::get_precision() -> Option<u8>`

Upstream tracking: saurabh500/mssql-rs#2.

Bridge issue #63 needs DECIMAL/NUMERIC precision metadata. `mssql-tds` already stores precision in the private `TypeInfoVariant::VarLenPrecisionScale` variant and exposes `get_scale()`, but there is no matching public precision accessor.

## `MultiPartName` accessors

Upstream tracking: saurabh500/mssql-rs#3.

Bridge issue #63 needs four-part source table names. `ColumnMetadata::multi_part_name` is public, but the upstream `MultiPartName` fields are `pub(crate)` and there are no accessors, so the bridge cannot re-expose a stable `MultiPartName` without parsing formatted output.

## Public `ColumnMetadata`/`TypeInfo` construction for tests

Upstream tracking: saurabh500/mssql-rs#4.

Bridge issue #63 would benefit from downstream unit tests that construct `ColumnMetadata` directly. Today `TypeInfo::type_info_variant` is private and there is no public constructor, so bridge tests cannot synthesize scale/collation/PLP metadata without a live TDS parser path.
