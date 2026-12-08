# TVP versus OPENJSON transport benchmark

Run `cargo bench --locked --features _bench --bench tvp_openjson` against an
**owned disposable SQL Server 2025 database**, not a shared application database.
The benchmark requires compatibility level 170, installed FTS, and permission to
create/drop table types, read plans and create server Extended Events sessions.
It sets `MAXDOP=1` and `LAST_QUERY_PLAN_STATS=ON` in that database. Use the
application's case-sensitive UTF-8 collation, RCSI and snapshot-isolation settings.

Set `TEST_DB_HOST`, `TEST_DB_PORT` (default 1433), `TEST_DB_NAME`, `TEST_DB_USER`
(default `sa`), `TEST_DB_PASSWORD`, `BENCH_OWNED_DATABASE=1`, and
`BENCH_OUTPUT_DIR` to an existing or new output directory. Supply the password
through process environment, not command arguments. This fixture trusts its
server certificate; it is not a production connection example.

Optional `BENCH_SIZES` defaults to `1,100,1000,2000,10000,100000`; sizes must
increase from 1 and cannot exceed the 200,000-row target. `BENCH_SAMPLES`
defaults to 30 measured calls per case, after three warmups. The 2,000-row size
also represents a typical application import chunk. Methods are rotated each
round rather than timing all of one method first.

## What is compared

| Shape | OPENJSON input | Equivalent TVP |
|---|---|---|
| bigint ID filter | `CAST(value AS bigint)` | One bigint column |
| int ID filter | `CAST(value AS int)` | One int column |
| Unicode key filter | Default `value`, compared with indexed `varchar(1000)` using `Latin1_General_100_BIN2_UTF8` | `nvarchar(1000)` with the matching collation |
| History tuple staging | Explicit seven-column array projection, joined to staging text | int, int, bigint, bigint, bigint, bit, nullable int |
| Range tuple staging | Explicit three-int array projection | Three int columns |

Each TVP is tested without an index and with a nonclustered primary key. The
range type's key includes all three columns; the other keys use the first
column. Inputs are unique and deterministically shuffled. IDs are 1 through
the list size (typed as int or bigint), keys are short synthetic Message-IDs,
and history tuples include a bigint maximum sentinel and nullable replacements.
Changing value lengths, duplicate frequency or data distribution can change
the result.

Payload construction includes the application's extra pre-bind `ToSql` pass.
Long JSON is widened from `nvarchar(4000)` to `nvarchar(max)` after checking
UTF-16 length, rather than truncating it or silently benchmarking failed calls.
TVPs incur that pass's clone too. History JSON starts from prebuilt JSON values;
range JSON starts from Rust tuples. Source-data generation is outside timing.

List queries return `COUNT_BIG` to isolate the filter/transport cost from large
result decoding. History staging joins the seven input fields to a 200,000-row
staging-text table and inserts into a temporary heap; range staging inserts
three columns into another temporary heap. These are **not** benchmarks of an
entire mail join, code-search window query, durable indexed history insert,
transaction or application workload. Every call verifies the resulting count.

Two cache regimes are measured. `reuse_small_first` reuses each query text
after compiling it with one input row; `size_specific` gives each size its own
query text, compiled with that size. The latter is diagnostic, not a
recommendation to construct dynamic query text per list size. Neither flushes
the server plan cache. This exposes TVP cardinality sniffing instead of assuming
that a TVP's row estimate will always reflect the next call.

## Measurements and interpretation

`samples.jsonl` preserves every sample and warmup. `environment.json` records
the target and measurement settings. The Python standard-library summarizer
validates complete case/sample counts and input-operator actual plans:

```sh
python benches/tvp_openjson_report.py /path/to/benchmark-output
```

It writes `summary.json` and `summary.csv`, with p50 and nearest-rank p95
latency, encode time, total time and request bytes, plus RPC server CPU/elapsed
and logical reads. Encode time includes payload construction/normalization;
call time includes the final bridge clone, native serialization, transport,
server execution and response collection. Request bytes are **observed TCP
payload bytes**, including TLS and TDS framing but excluding login and TCP/IP
headers, through a counting relay. They are not estimated from JSON length.
The relay adds latency, so absolute times are specific to this harness.

Server metrics come from `rpc_completed` in a session-filtered, loss-checked
Extended Events ring buffer; CPU and duration units are microseconds. Statement,
data-stream and output-parameter capture are disabled. These are the server's
RPC-level metrics, not just statistics for its inner SELECT; they are not a
client/network stopwatch or a separate measurement of TVP materialization.
Do not assume these counters account for every phase of TVP ingestion. CPU
accounting can report zero for short calls; do not interpret that as zero CPU
work.

Each XML file is the last actual plan from the timed workload, obtained through
`sys.dm_exec_query_plan_stats`, not a separately recompiled `STATISTICS XML`
query. The summary records estimated rows per execution alongside actual total
rows, execution counts, and estimated rebinds/rewinds. Account for repeated
operator executions when comparing them.

A primary key can remove deduplication work or change join plans, but adds
server ingestion/index maintenance and rejects duplicates. In particular,
`nvarchar(1000)` permits keys exceeding SQL Server's 1,700-byte nonclustered
index limit even though this benchmark's short keys fit. Do not copy that key
constraint into a production type without validating its real input contract.
TVPs also require schema deployment/permissions and retain all input rows in
client memory. Compare both cache regimes and the application's actual list
sizes before switching a hot path; request-byte savings alone are insufficient.
