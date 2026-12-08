# mssql-tiberius-bridge

A tiberius-compatible API bridge over Microsoft's [`mssql-tds`](https://crates.io/crates/mssql-tds) crate. Migrate from tiberius with minimal code changes.

## Why?

[tiberius](https://github.com/prisma/tiberius) is the most popular Rust TDS driver, but it's community-maintained. Microsoft's `mssql-tds` is the official, supported implementation — but it has a different API surface.

**mssql-tiberius-bridge** gives you the tiberius API you know on top of the mssql-tds engine:

- `row.get::<T, _>("column_name")` — named and indexed column access
- `stream.into_first_result()` — collect results into `Vec<Row>`
- `stream.into_row_stream()` — `Stream<Item = Result<Row>>` over a buffered `QueryResult` (rows pre-buffered)
- `client.query_streamed(sql, params)` / `simple_query_streamed(sql)` — wire-level row streaming without buffering all rows (not a per-value allocation limit)
- `client.ping()` — cached connection-health check without SQL or network I/O
- `client.reset_session()` — native TDS session reset with `READ COMMITTED` isolation
- `conn.query(sql, &[&param])` — positional `@P1, @P2` parameters
- `Config::new().host().port().trust_cert()` — fluent builder
- `Config::trust_cert_ca("ca.pem")` — pin a CA certificate (mirrors tiberius)
- `AuthMethod::aad_token(jwt)` — Microsoft Entra ID / AAD federated auth
- deadpool connection pooling with native session reset and validation before reuse

## Quick Start

Requires Rust 1.97 or newer and uses edition 2024. Repository development pins
Rust 1.97.0. CI blocks on both 1.97.0 and current stable, with advisory beta
coverage. It checks feature combinations and retains stock SQL Server coverage
alongside SQL Server 2025 CU10 + FTS, running as Enterprise Developer.

Add `mssql-tiberius-bridge = "0.3.0"` to your Cargo dependencies. The bridge
uses `mssql-tds` 0.4.0 from crates.io. APIs listed under
[Unreleased](CHANGELOG.md#unreleased) require a source/git dependency until
the next release.

```rust
use mssql_tiberius_bridge::{Config, AuthMethod, Client};

#[tokio::main]
async fn main() -> mssql_tiberius_bridge::Result<()> {
    let mut cfg = Config::new();
    cfg.host("localhost")
       .port(1433)
       .database("master")
       .authentication(AuthMethod::sql_server("sa", "password"))
       .trust_cert();

    let mut client = Client::connect(&cfg).await?;

    let rows = client
        .simple_query("SELECT name FROM sys.databases")
        .await?
        .into_first_result();

    for row in rows {
        let name: String = row.get("name").unwrap();
        println!("{name}");
    }
    Ok(())
}
```

## Migration from tiberius

| tiberius | mssql-tiberius-bridge |
|----------|----------------------|
| `tiberius::Config` | `Config` (same fluent API) |
| `tiberius::Client` | `Client` |
| `Client::connect(config, tcp)` | `Client::connect(&config)` (handles TCP internally) |
| `conn.simple_query(sql)` | `client.simple_query(sql)` |
| `conn.query(sql, &[&p1])` | `client.query(sql, &[&p1])` |
| cached connection-health check (no round trip) | `client.ping()` |
| connection-pool session cleanup | `client.reset_session()` (the default `TdsManager` recycling policy) |
| `stream.into_first_result()` | `.into_first_result()` |
| `row.get::<&str, _>("col")` | `row.get::<&str, _>("col")` |
| `tiberius::AuthMethod::sql_server` | `AuthMethod::sql_server` |

### Pooling behavior change

`TdsManager::new` and `TdsManager::create_pool` now reset reused sessions using
`mssql-tds`'s native `RESETCONNECTION` flag, restore `READ COMMITTED` isolation,
and validate the response. Temporary tables, changed session settings, open
transactions, and prepared handles no longer carry over to the next borrower.
Prepare and close statements within one checkout. Finish transactions before
returning a connection: recycling runs at the next checkout, not at check-in.

For intentional legacy session reuse, build a pool with
`TdsManager::new(config).with_recycling_method(RecyclingMethod::Ping)`.
`Ping` now uses the driver's cached `is_connection_dead()` status instead of
`SELECT 1`: it performs no I/O and leaves outstanding results untouched.
Success means "not known dead," not verified server responsiveness; an idle
connection failure may only be detected by the next operation.
See [connection pooling](docs/connection-examples.md#connection-pooling) for
examples and timeout configuration. `deadpool` still owns capacity and checkout;
`mssql-tds` provides the native reset and health primitives.

## Cancellation and timeouts

Dropping an in-flight bridge operation with `tokio::time::timeout`, `select!`,
or task cancellation marks the connection dead. Later bridge operations fail
immediately with `Error::Tds(mssql_tds::error::Error::ConnectionClosed(...))`.
Check `client.is_connection_dead()` without I/O, then drop the client and
reconnect. The pool rejects dead clients before reset or ping and replaces them
on checkout.

Wire streams remain reusable when dropped between fully yielded rows; dropping
a stream while its I/O is pending marks the connection dead. Cancelling only
`stream.next()` retains the internal future if you keep the stream and resume it.
Unpolled futures, unused bulk builders, and buffered result streams do not poison
the connection. Completed SQL errors retain the native driver's liveness outcome.
A failed or cancelled session reset always retires the connection.

Cancellation does not guarantee that SQL stopped executing or rolled back, so
do not automatically retry writes. Native cooperative cancellation requires
polling through cleanup; an external timeout that drops the operation is different.
Direct calls through `inner_mut()` bypass the bridge guards: after abandoning
native I/O, mark the native client dead and discard it instead of returning it
to a pool as healthy. See the `Client` rustdoc for the full contract.

Use `ExecuteOptions::new().timeout_secs(seconds).cancel(&handle)` with
`simple_query_with_options`, `query_with_options`, `execute_with_options`,
`query_streamed_with_options`, or `query_compat_with_options`. The timeout
and `CancelHandle` cover the new request and its result reads, **not draining
an earlier response**. An outer timeout can bound that drain, but expiry retires
the connection. To abandon unread streamed results, first drop the stream
between rows and then await `client.cancel_query(settlement_timeout_secs)`.
A failed or interrupted explicit cancellation always retires the connection.

## Transactions and SQL diagnostics

`Client::begin_transaction(isolation)` returns a guard that borrows the client.
Its query, streaming, prepared, and bulk methods use the same connection:

```rust
use mssql_tiberius_bridge::TransactionIsolationLevel;

let mut tx = client
    .begin_transaction(TransactionIsolationLevel::ReadCommitted)
    .await?;
tx.execute("INSERT INTO items (id) VALUES (@P1)", &[&42i32]).await?;
tx.commit().await?;
```

Call `commit()` or `rollback()` explicitly; both also have `*_with_options`
variants, as does `begin_transaction`. Nested guards are rejected. Do not mix
the guard with raw transaction-control SQL or `reset_session()`. Dropping an
unfinished guard or interrupting/failing transaction completion retires the
client. There is no asynchronous rollback in `Drop`: discard the client
promptly to close the connection and release server-side transaction state.
A failed commit can have an unknown outcome and must not be blindly retried.

`Error::code()` returns the first SQL Server error number, not a parsed message.
`sql_errors()` retains every error's number, state, severity (`class`), message,
and optional server/procedure/line information in wire order.
`sql_server_diagnostics()` borrows the original native diagnostics; non-server
errors return `None`. Statement INFO messages are retained on the client:
read `info_messages()` or `take_info_messages()` before the next command clears
them. Login diagnostics can carry INFO messages inside the error.

`is_unique_violation()` recognizes 2627/2601, `is_deadlock()` recognizes 1205,
and `is_lock_timeout()` recognizes 1222 anywhere in the error collection.
`Error::is_connection_dead()` recognizes fatal server, transport, protocol and
reset/recovery failures; `Client::is_connection_dead()` remains the authoritative
observed client state. `is_transient()` identifies potentially temporary SQL
service/locking and selected transport failures, **not permission to replay a
write**. Check transaction state, uncertain outcomes, idempotency, and the
remaining deadline before deciding whether any retry is safe.

`Column::precision()` now forwards the native 0.4.0 metadata getter. It reports
declared decimal/numeric precision, fixed money/smallmoney precision, and `None`
for unrelated types, including when a numeric row value is SQL NULL.

## Table-valued parameters

`TvpBuilder::new(TvpTypeName, Vec<TvpColumnDef>)` validates an existing local
table type's name and column definitions. `push_row(&[&dyn ToSql])` validates
row width, types, Unicode/binary lengths and exact numeric/temporal rescaling;
rejected rows are not appended. `build()` returns native `SqlType::Table`,
accepted by ordinary, streamed and compatibility queries.

```rust
use mssql_tiberius_bridge::{SqlType, TvpBuilder, TvpColumnDef, TvpTypeName};

// CREATE TYPE dbo.ItemList AS TABLE (id int, note nvarchar(100));
let mut table = TvpBuilder::new(
    TvpTypeName::new(Some("dbo".into()), "ItemList".into()),
    vec![
        TvpColumnDef::new(SqlType::Int(None)),
        TvpColumnDef::new(SqlType::NVarchar(None, 100)),
    ],
)?;
table.push_row(&[&1_i32, &"first"])?;
table.push_row(&[&2_i32, &None::<String>])?;
let parameter = table.build();
let result = client.query("SELECT * FROM @P1", &[&parameter]).await?;
```

Columns are positional, not checked against the server catalog. Native/server
checks still own constraints and collation-dependent narrow-string limits.
The builder rejects nested TVPs, legacy LOBs, UDTs, vectors, variants and
DEFAULT/order hints. TVPs buffer all rows and binding clones the native value:
use lazy bulk for large loads. This API does not replace an application's
OPENJSON path or establish that TVPs outperform it.
The opt-in [TVP/OPENJSON benchmark](docs/tvp-openjson-benchmark.md) compares
payload construction, observed request bytes, client/server timings and actual
plans, including primary-key and plan-cache effects.

Prepared TVPs are rejected locally: native 0.4.0 does not expose the numeric RPC
operation needed to execute the bridge's eager raw prepared handle with a TVP.
Use ordinary `query`/`execute` calls instead. There is no implicit text fallback;
see [the native API gap](docs/upstream-mssql-tds-gaps.md#prepared-table-valued-parameters).

## Native SQL Server 2025 JSON and vectors

Use `JsonValue` to bind a native `json` value. The existing bare
`serde_json::Value` binding is unchanged: it maps variants to ordinary SQL
scalars/text for compatibility.

```rust
use mssql_tiberius_bridge::JsonValue;
use serde_json::json;

let document = JsonValue(json!({"enabled": true, "values": [42, null]}));
let missing: Option<JsonValue> = None;
let rows = client
    .query("SELECT @P1 AS document, @P2 AS missing", &[&document, &missing])
    .await?
    .into_first_result();
let value: Option<JsonValue> = rows[0].get("document");
```

`JsonValue(json!(null))` and `JsonValue::default()` are JSON `null`, whereas
`None::<JsonValue>` is typed SQL NULL. All JSON variants retain native JSON
parameter typing, independent of string-encoding configuration. SQL Server
2025 currently rejects top-level native JSON scalars, including JSON `null`;
they are not silently replaced by SQL NULL. Objects, arrays, nested scalars,
and nested nulls are supported. Reading `JsonValue` requires a native JSON
column; it does not treat arbitrary SQL text as native JSON.

`VectorValue::try_from_f32(Vec<f32>)` and `try_from_f16(Vec<f32>)` validate
dimensions and finite elements before binding. Float32 permits 1..=1998
dimensions; float16 permits 1..=3996 and rejects magnitudes above 65504.
Float16 uses binary16 on the wire and `f32` in memory; rounding and underflow
to zero are expected. Inspect `base_type()`, `dimension_count()`, and
`as_f32()` on returned values. Use
`VectorValue::null(dimensions, VectorBaseType::Float16)` for a shaped SQL NULL;
there is deliberately no `Default` or `None::<VectorValue>` parameter binding.

`Config::vector_version(VectorVersion::{Off,V1,V2})` controls the requested
login feature. **The default remains V2.** Float16 RPC parameters, including
typed NULLs, require the server to acknowledge V2; requesting V2 is not a
guarantee. There is no implicit text/CAST fallback. Native JSON and vector
values also implement `IntoSql` and compatibility reads (`compat::FromSql` and
`FromSqlOwned`), so tuples converted with `IntoRow` can be sent through bulk
copy and native values read back through either conversion surface.

SQL Server 2025 float16 storage additionally requires database-scoped
`PREVIEW_FEATURES = ON`. Storage support alone does not establish wire support:
our SQL Server 2025 CU10 (17.0.5035.5) acceptance instance acknowledged V1
despite that setting and a V2 request. An Azure SQL Database dev target did
negotiate V2 and passed native RPC, prepared, streamed and bulk acceptance,
including golden wire values, dimension boundaries, rounding and distance
comparisons. That does **not** establish SQL Server 2025 V2 support.
The target-dependent tests remain explicitly ignored by default; run them
against an owned V2-capable target with `TEST_DB_*` configured:

```sh
cargo test --locked --test native_types -- --ignored
cargo test --locked --test vector_v2_acceptance -- --ignored --test-threads=1
```

The second command requires `TEST_ALLOW_PREVIEW_TOGGLE=1` and an owned
disposable `TEST_DB_NAME`: one test toggles and restores `PREVIEW_FEATURES`.
Its wire-golden test requests plaintext data traffic on the isolated fixture;
it never captures login credentials. The tested Azure target still accepted
float16 RPC (including a fresh connection) and column creation with preview
features off. Do not generalize that target-specific behavior to SQL Server.

See [Microsoft's float16 prerequisites](https://learn.microsoft.com/sql/t-sql/data-types/vector-data-type-half-precision-float)
and [upstream limits](docs/upstream-mssql-tds-gaps.md).

## Streaming bulk and response limits

`client.bulk_insert(table).batch_size(64).send(lazy_iterator).await` consumes
rows as they are written; it does not collect the iterator. Batch size limits
rows per native batch, not the size of one row or column. Conversely,
`client.bulk_insert(table).await?` creates the Tiberius-compatible
`BulkLoadRequest`: its `send(row)` retains every row until `finalize()`.
Use the iterator API for bounded row retention.

The normal bulk regression uses 10,000 rows. Separate opt-in acceptance and
native-baseline tests each load **1,000,000 rows**, with the same 128-character
payload and 10,000-row batches:

```sh
cargo test --locked --release --test bulk_insert million_row_bridge_bulk_acceptance -- --ignored --exact --nocapture
cargo test --locked --release --test bulk_insert million_row_native_bulk_baseline -- --ignored --exact --nocapture
```

Use an owned, otherwise idle SQL Server and measure each test process separately
with an OS peak-RSS tool, excluding compilation. The tests report throughput
and maximum live source rows; row retention is not a measurement of total
process memory or a per-value allocation ceiling. Compare repeated runs of
both paths before drawing throughput conclusions.

### Inbound decoding budgets

`Config::decode_limits` forwards native pre-allocation budgets. Leave the
default `None` for unlimited decoding, or configure a separate bounded pool:

```rust
use mssql_tiberius_bridge::{Config, DecodeLimits};

let regular = Config::new();
let mut bounded = regular.clone();
bounded.decode_limits(Some(DecodeLimits {
    max_response_bytes: 2_162_688,
    max_column_bytes: 2_162_688,
}));
```

The column budget applies independently to each cell/output parameter. The
response budget spans every result set and unread-result drain for a command;
it resets only at a successful new-command boundary. Zero is a real bound,
not an unlimited sentinel; use `decode_limits(None)` to remove configured limits.
Configuration changes affect new connections, not an already-connected client.

These are **conservative native decoding budgets**, not wire, CSV, UTF-8 output
or process-RSS limits. Response accounting includes consumed TDS payload
(excluding packet headers) plus value, metadata, row-storage and decryption
reservations. Unicode reservations round up complete UTF-16 code units,
including malformed trailing bytes. Keep a separate application output budget;
application conversions and JSON parsing can allocate outside the decoder.

Limit failures preserve
`Error::Tds(TdsError::DecodeLimitExceeded { kind, limit, attempted })`.
`DecodeLimitKind` and `TdsError` are available at the crate root.
`attempted` reports the rejected budget total, not bytes successfully returned.
Such errors retire the connection, including failures while draining or
recycling; `is_connection_dead()` is true and `is_transient()` is false.
Do not return a partial result as success or automatically retry a write whose
response exceeded a budget.

Published upstream `mssql-tds` 0.4.0 lacks these APIs; the bounded-decoding
dependency revision is required. Streaming, `SET TEXTSIZE` and output
truncation are not substitutes. See
[native limit semantics](docs/upstream-mssql-tds-gaps.md#pre-allocation-response-and-column-limits).

## Spatial values

`geography` and `geometry` columns can be read directly in buffered or streamed
queries as `Vec<u8>` (owned) or `&[u8]` (borrowed). SQL `NULL` returns `None`.
Their column types are `ColumnType::Geography` and `ColumnType::Geometry`;
other CLR user-defined types report `ColumnType::Udt`.

```rust
use mssql_tiberius_bridge::ColumnType;

let rows = client
    .simple_query("SELECT geography::Point(47.6, -122.3, 4326) AS location")
    .await?
    .into_first_result();
assert_eq!(rows[0].columns()[0].column_type(), ColumnType::Geography);
let bytes: &[u8] = rows[0].get("location").unwrap();
```

These are SQL Server's native serialized bytes (equivalent to `.Serialize()`),
including the SRID, **not OGC Well-Known Binary (WKB)**. Use `.STAsBinary()` in
SQL when you need WKB instead. `Row::raw_value()` continues to return
`ColumnValues::Bytes`; no new value enum or spatial parser is required.
Point/LineString/Polygon parsing, `geo` integration, and native spatial parameter
binding are not provided. Existing byte parameters remain `varbinary`.

## Runtime requirements

The bridge itself is pure Rust. **No native libraries are linked at compile time**, so binaries build cleanly on minimal targets (alpine, distroless, scratch, musl). However, some authentication modes load system libraries at runtime via `dlopen` and require those libraries to be present on the host where the binary runs.

### SQL authentication (`AuthMethod::sql_server`)

No runtime dependencies beyond a working TCP stack. Works in any container.

### AAD token authentication (`AuthMethod::aad_token`)

No runtime dependencies on the bridge side — you supply the JWT yourself (typically via `azure_identity` or MSAL). Works in any container.

### Integrated authentication (`AuthMethod::Integrated`) — Linux / macOS

Uses Kerberos via `libgssapi_krb5`, loaded at **runtime** with `dlopen`. The library is **not** linked at build time; binaries build without it, but calling `Client::connect` with `Integrated` auth will fail at runtime if it's missing.

| OS | Package | Library file searched |
|---|---|---|
| Debian / Ubuntu | `libgssapi-krb5-2` (usually preinstalled; install via `apt-get install libgssapi-krb5-2`) | `libgssapi_krb5.so.2` |
| RHEL / Fedora / Rocky | `krb5-libs` | `libgssapi_krb5.so.2` |
| Alpine | `krb5-libs` (`apk add krb5-libs`) | `libgssapi_krb5.so.2` |
| Arch | `krb5` | `libgssapi_krb5.so.2` |
| macOS | Bundled with the OS (Heimdal) | `libgssapi_krb5.dylib` / `/System/Library/Frameworks/GSS.framework` |

**Distroless / scratch images:** must add the libgssapi-krb5 shared object explicitly, or use a base image that includes it. `gcr.io/distroless/cc-debian12` does **not** include it.

In addition to the library, integrated auth needs:

- A valid Kerberos ticket-granting ticket. Run `kinit user@REALM` (or use a keytab) before connecting.
- A correctly configured `/etc/krb5.conf` pointing at your KDC.
- Network reachability to the KDC (typically port 88) and a SPN registered for the SQL Server service principal.

### Custom security context (`Config::security_context_provider`)

To authenticate another way, such as NTLM on Linux/macOS, pass your own
`mssql_tds::security::SecurityContextProvider`. It replaces the built-in
SSPI/GSSAPI context for `AuthMethod::Integrated`, so the requirements above
no longer apply:

```rust,ignore
cfg.authentication(AuthMethod::Integrated)
   .security_context_provider(Arc::new(MyNtlmProvider::new(user, password)));
```

### Integrated authentication (`AuthMethod::Integrated`) — Windows

Uses SSPI via `secur32.dll`, which is part of every supported Windows install. **No extra packages required.** The Windows account running the process must be a domain account (or have cached domain credentials) for Kerberos/NTLM to succeed.

### TLS

`mssql-tds` uses `native-tls`, which on Linux requires OpenSSL at runtime (already a dep of nearly every Linux distro and most container base images). Alpine needs `apk add openssl ca-certificates`.

## Development

`Cargo.toml` enables the Clippy lints listed in the
[`microsoft/mssql-rs` workspace manifest](https://github.com/microsoft/mssql-rs/blob/main/Cargo.toml),
including its commented-out lints. CI treats warnings as errors across all
targets and features, including benchmarks:

```sh
cargo clippy --all-targets --all-features -- -D warnings
```

## License

MIT
