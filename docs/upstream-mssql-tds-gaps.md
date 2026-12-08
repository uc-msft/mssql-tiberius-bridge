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

An Azure SQL Database dev target (12.0.2000.8, EngineEdition 5) subsequently
acknowledged V2 and passed those tests plus `tests/vector_v2_acceptance.rs`.
The latter checks live RPC/bulk golden vector bytes and typed NULLs, 3996/3997
dimension boundaries, binary16 rounding and distance parity. On that target,
V1 returns float16 columns as VARCHAR JSON while V2 returns native Float16;
float32 remains native for both. Turning `PREVIEW_FEATURES` off did not prevent
float16 RPC (including a fresh connection) or column creation. This closes the
serializer acceptance gap on that Azure target, not SQL Server 2025 V2
negotiation. Applications targeting CU10 must retain their explicit text/CAST
path.

## Prepared table-valued parameters

Ordinary TVP RPCs work on published 0.4.0. The bridge's eager prepared API uses
`execute_stored_procedure("sp_execute", ...)`, which emits a named RPC. SQL Server
2025 CU10 rejects its named TVP argument with error 349; sending all values
positionally through that named RPC instead produces error 8144.

A diagnostic against the same bridge-issued handle succeeded when using the
native numeric `RpcProcs::Execute` operation. That path is only accessible for
raw handles through private or `test-util` APIs (`register_prepared_handle_for_test`
and `execute_sp_execute_for_test`), not supported production APIs. The public
managed `PreparedStatement` API prepares lazily and hides its raw server handle;
switching to it would change the bridge's eager-prepare/handle contract.

The dependency needs a public operation to execute an existing raw handle via
numeric Execute RPC, or an equivalent supported eager-handle adoption API.
The bridge does not enable `test-util` in production, synthesize protocol packets,
or fall back to SQL text. Preparation rejects TVPs locally until that API exists;
ordinary, streamed and compatibility TVP calls remain supported.

## Precision metadata (resolved in 0.4.0)

Published 0.4.0 exposes `ColumnMetadata::get_precision() -> Option<u8>`.
`Column::precision()` forwards this getter: decimal/numeric use the declared
precision, money/smallmoney use the native getter's fixed precisions, and
unrelated types return `None`. No precision is inferred from decoded values.

## Source-table names (bridge-only follow-up)

Published 0.4.0 already exposes `MultiPartName` component getters. The bridge
still leaves `Column::multi_part_name()` unpopulated; forwarding those names
would be bridge-local work, not an upstream getter dependency. No formatted
output needs to be parsed.

## Metadata construction for tests (resolved in 0.4.0)

Published 0.4.0 provides validated `TypeInfo` constructors, including
`var_len_precision_scale`, plus metadata fixtures under its `test-util` feature.
The bridge's dev-dependency enables that feature. Tests can update those
fixtures through the public fields without constructing private wire variants
or depending on a live parser for every metadata case.
