# Upstream mssql-tds gaps

## Pre-allocation response and column limits

Published `mssql-tds` 0.4.0 (package-declared source revision
`02d8a71b2588f5c700cbad637daccc242847c021`, unavailable as a reachable Git commit)
exposes no caller-configurable
response/column decoding budget. A native pre-allocation budget is required
for this protection; a bridge row/output limit cannot supply it.

The bridge now pins both native dependency declarations to
[`uc-msft/mssql-rs` at `66afb8bc7e6edda47e44a78d952ce97e8142f8e9`](https://github.com/uc-msft/mssql-rs/commit/66afb8bc7e6edda47e44a78d952ce97e8142f8e9).
The package remains 0.4.0, not 0.6.0. Its reachable baseline
`a08c47b212fa2565073daa5f71887363ccf60ae0` matches all 170 comparable published
package files, with the root license added. See the pinned native
[budget contract](https://github.com/uc-msft/mssql-rs/blob/66afb8bc7e6edda47e44a78d952ce97e8142f8e9/mssql-tds/docs/connection-behavior.md#native-decoding-budgets).
This exact Git dependency propagates to consumers; a dependency-local
`[patch.crates-io]` would not.

In the native `src/datatypes/decoder.rs`, `read_plp_bytes` allocates known-length
PLP values, `read_plp_chunks_unknown_len` grows unknown-length values, and legacy
TEXT/NTEXT/IMAGE paths allocate separately. Existing large hardcoded ceilings
are not a caller's response budget. `RowWriter::value_destination` only offers
storage for known-length PLP values; it cannot reject arbitrary allocation and
does not cover unknown-length PLP or legacy LOBs.

The bounded-decoding native API adds `mssql_tds::decode_limits::DecodeLimits`
with public `max_response_bytes: usize` and `max_column_bytes: usize` fields.
`ClientContext::decode_limits` is `Option<Box<DecodeLimits>>`. The bridge
reexports the limit types and provides
`Config::decode_limits(&mut self, Option<DecodeLimits>) -> &mut Self`;
`None` remains the default. Zero is a real bound, not an unlimited sentinel:
zero response rejects the first consumed payload byte, while zero column
permits only NULL/empty values requiring zero reservation.

The accounting is deliberately conservative:

- The response budget includes consumed TDS payload (not packet headers),
  expanded values, metadata, row storage and decryption allowances.
- The column budget covers expanded-value reservations independently for each
  cell/output parameter. It does not also charge that value's wire bytes.
- UTF-16/XML reserves three bytes per rounded-up UTF-16 code unit, including an
  odd trailing byte: `3 * input_bytes.div_ceil(2)`. Rounding is cumulative
  across PLP chunks, not repeated for each chunk. Codepage strings reserve
  three times the input bytes; vectors reserve twice their byte length.
- Next-result, skip, `close_query`, ATTENTION and recycle drains preserve the
  original response budget. Only a successful new-command boundary resets it.

The structured native error is `DecodeLimitExceeded { kind, limit, attempted }`,
with `kind: DecodeLimitKind::{Response, Column}` and `usize` byte counts.
`attempted` is the rejected cumulative total for that budget, not the bytes
successfully returned. The bridge preserves this as
`Error::Tds(TdsError::DecodeLimitExceeded { .. })`, with fatal/nontransient
classification. Native rejection closes the socket and marks it known-dead
before returning, including drain failures. If cancellation settlement hits a
limit, the limit error takes precedence over the triggering cancellation.

These budgets are not exact wire, CSV or UTF-8 output limits and do not cap
total process memory. Bridge conversions and application JSON parsing can
allocate after decoding; keep a separate output budget. `SET TEXTSIZE`,
post-decoding checks, truncating output and row streaming are not equivalent
pre-allocation safeguards. A failed response may follow a committed write,
so connection retirement is not permission to retry it.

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
