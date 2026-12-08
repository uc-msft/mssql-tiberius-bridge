//! Opt-in, release-only transport benchmark; see docs/tvp-openjson-benchmark.md.

#[path = "../tests/support/traffic.rs"]
mod traffic;

use mssql_tiberius_bridge::{
    AuthMethod, Client, Config, SqlType, ToSql, TvpBuilder, TvpColumnDef, TvpTypeName,
};
use serde_json::{json, Value};
use std::fs::{create_dir_all, write, File};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use traffic::Traffic;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Tuple = (i32, i32, i64, i64, i64, bool, Option<i32>);
const TARGET_ROWS: usize = 200_000;
const METHODS: [&str; 3] = ["openjson", "tvp_heap", "tvp_pk"];
const SHAPES: [&str; 5] = ["bigint", "nvarchar", "int", "tuple", "range_tuple"];

struct Data {
    ids: Vec<i32>,
    big_ids: Vec<i64>,
    keys: Vec<String>,
    tuples: Vec<Tuple>,
    tuple_json: Vec<Value>,
    ranges: Vec<(i32, i32, i32)>,
}

impl Data {
    fn new(count: usize) -> Self {
        let mut ids: Vec<i32> = (1..=count)
            .map(|id| i32::try_from(id).expect("bounded count"))
            .collect();
        let mut state = 0x1234_5678_u64;
        for index in (1..count).rev() {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let other = usize::try_from(state >> 32).expect("u32 fits usize") % (index + 1);
            ids.swap(index, other);
        }
        let big_ids = ids.iter().map(|&id| i64::from(id)).collect();
        let keys = ids
            .iter()
            .map(|id| format!("message-{id:06}@example.test"))
            .collect();
        let tuples: Vec<Tuple> = ids
            .iter()
            .map(|&id| {
                (
                    id,
                    id % 1000,
                    i64::from(id) * 1024,
                    i64::from(id),
                    i64::MAX,
                    id % 7 == 0,
                    (id % 3 == 0).then_some(id - 1),
                )
            })
            .collect();
        let tuple_json = tuples.iter().map(|tuple| json!(tuple)).collect();
        let ranges = ids
            .iter()
            .map(|&id| (id, id % 100 + 1, id % 100 + 20))
            .collect();
        Self {
            ids,
            big_ids,
            keys,
            tuples,
            tuple_json,
            ranges,
        }
    }

    fn encode(&self, shape: &str, method: &str, prefix: &str) -> Result<Box<dyn ToSql>> {
        if method == "openjson" {
            let json = match shape {
                "bigint" => serde_json::to_string(&self.big_ids)?,
                "nvarchar" => serde_json::to_string(&self.keys)?,
                "int" => serde_json::to_string(&self.ids)?,
                "tuple" => serde_json::to_string(&self.tuple_json)?,
                "range_tuple" => serde_json::to_string(&self.ranges)?,
                _ => return Err("unknown shape".into()),
            };
            // Match the consumer's pre-bind normalization, including long JSON.
            let parameter = match json.to_sql() {
                SqlType::NVarchar(Some(value), limit)
                    if value.to_utf8_string().encode_utf16().count() > usize::from(limit) =>
                {
                    SqlType::NVarcharMax(Some(value))
                }
                value => value,
            };
            return Ok(Box::new(parameter));
        }
        let columns = match shape {
            "bigint" => vec![SqlType::BigInt(None)],
            "nvarchar" => vec![SqlType::NVarchar(None, 1000)],
            "int" => vec![SqlType::Int(None)],
            "range_tuple" => vec![SqlType::Int(None); 3],
            "tuple" => vec![
                SqlType::Int(None),
                SqlType::Int(None),
                SqlType::BigInt(None),
                SqlType::BigInt(None),
                SqlType::BigInt(None),
                SqlType::Bit(None),
                SqlType::Int(None),
            ],
            _ => return Err("unknown shape".into()),
        };
        let mut builder = TvpBuilder::new(
            TvpTypeName::new(Some("dbo".into()), type_name(prefix, shape, method)),
            columns.into_iter().map(TvpColumnDef::new).collect(),
        )?;
        match shape {
            "bigint" => {
                for value in &self.big_ids {
                    builder.push_row(&[value])?;
                }
            }
            "nvarchar" => {
                for value in &self.keys {
                    builder.push_row(&[value])?;
                }
            }
            "int" => {
                for value in &self.ids {
                    builder.push_row(&[value])?;
                }
            }
            "tuple" => {
                for (id, lineage, weave, lo, hi, gaps, replaces) in &self.tuples {
                    builder.push_row(&[id, lineage, weave, lo, hi, gaps, replaces])?;
                }
            }
            "range_tuple" => {
                for (id, first, last) in &self.ranges {
                    builder.push_row(&[id, first, last])?;
                }
            }
            _ => return Err("unknown shape".into()),
        }
        // The same pre-bind ToSql pass clones native TVPs in the consumer.
        Ok(Box::new(builder.build().to_sql()))
    }
}

fn type_name(prefix: &str, shape: &str, method: &str) -> String {
    format!("{prefix}_{shape}_{method}")
}

fn query(shape: &str, method: &str, tag: &str) -> String {
    let input = match (shape, method) {
        ("bigint", "openjson") => "SELECT CAST(value AS bigint) AS id FROM OPENJSON(@P1)",
        ("nvarchar", "openjson") => "SELECT value AS id FROM OPENJSON(@P1)",
        ("int", "openjson") => "SELECT CAST(value AS int) AS id FROM OPENJSON(@P1)",
        ("tuple", "openjson") => {
            "SELECT * FROM OPENJSON(@P1) WITH (
            id int '$[0]',lineage int '$[1]',weave bigint '$[2]',lo bigint '$[3]',
            hi bigint '$[4]',has_gaps bit '$[5]',replaces int '$[6]')"
        }
        ("range_tuple", "openjson") => "SELECT * FROM OPENJSON(@P1) WITH (id int '$[0]',first_line int '$[1]',last_line int '$[2]')",
        _ => "SELECT * FROM @P1",
    };
    match shape {
        "bigint" => {
            format!("/*{tag}*/ SELECT COUNT_BIG(*) AS n FROM #BigIds WHERE id IN ({input})")
        }
        "int" => format!("/*{tag}*/ SELECT COUNT_BIG(*) AS n FROM #IntIds WHERE id IN ({input})"),
        "nvarchar" => {
            format!("/*{tag}*/ SELECT COUNT_BIG(*) AS n FROM #Keys WHERE message_id IN ({input})")
        }
        "range_tuple" => format!(
            "/*{tag}*/ INSERT #Ranges SELECT id,first_line,last_line FROM ({input}) AS i;
            SELECT CAST(@@ROWCOUNT AS bigint) AS n;"
        ),
        _ => format!(
            "/*{tag}*/ INSERT #Sink(id,lineage,weave,lo,hi,has_gaps,replaces,bytes,line)
            SELECT i.id,i.lineage,i.weave,i.lo,i.hi,i.has_gaps,i.replaces,t.bytes,t.line
            FROM ({input}) AS i JOIN #StageText AS t ON t.id=i.id;
            SELECT CAST(@@ROWCOUNT AS bigint) AS n;"
        ),
    }
}

async fn setup(client: &mut Client, admin: &mut Client, prefix: &str) -> Result<()> {
    admin
        .simple_query(
            "ALTER DATABASE SCOPED CONFIGURATION SET LAST_QUERY_PLAN_STATS=ON;
        ALTER DATABASE SCOPED CONFIGURATION SET MAXDOP=1;",
        )
        .await?;
    for shape in SHAPES {
        for method in ["tvp_heap", "tvp_pk"] {
            let key = if method == "tvp_pk" {
                " PRIMARY KEY NONCLUSTERED"
            } else {
                ""
            };
            let columns = match shape {
                "bigint" => format!("id bigint NOT NULL{key}"),
                "int" => format!("id int NOT NULL{key}"),
                "nvarchar" => format!("id nvarchar(1000) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL{key}"),
                "range_tuple" => format!("id int NOT NULL,first_line int NOT NULL,last_line int NOT NULL{}",
                    if method == "tvp_pk" { ",PRIMARY KEY NONCLUSTERED(id,first_line,last_line)" } else { "" }),
                _ => format!("id int NOT NULL{key}, lineage int NOT NULL, weave bigint NOT NULL,
                    lo bigint NOT NULL, hi bigint NOT NULL, has_gaps bit NOT NULL, replaces int NULL"),
            };
            admin
                .simple_query(format!(
                    "CREATE TYPE dbo.[{}] AS TABLE ({columns})",
                    type_name(prefix, shape, method)
                ))
                .await?;
        }
    }
    client.simple_query(format!("SET NOCOUNT ON; SET XACT_ABORT ON;
        CREATE TABLE #IntIds(id int NOT NULL PRIMARY KEY);
        INSERT #IntIds SELECT value FROM GENERATE_SERIES(1,{TARGET_ROWS});
        CREATE TABLE #BigIds(id bigint NOT NULL PRIMARY KEY);
        INSERT #BigIds SELECT id FROM #IntIds;
        CREATE TABLE #Keys(id int NOT NULL PRIMARY KEY,
            message_id varchar(1000) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL);
        CREATE UNIQUE NONCLUSTERED INDEX IX_Keys ON #Keys(message_id);
        INSERT #Keys SELECT id,CONCAT('message-',RIGHT(CONCAT('000000',id),6),'@example.test') FROM #IntIds;
        CREATE TABLE #StageText(id int NOT NULL PRIMARY KEY,bytes int NOT NULL,line varchar(max) NOT NULL);
        INSERT #StageText SELECT id,32,REPLICATE('x',32) FROM #IntIds;
        CREATE TABLE #Sink(id int,lineage int,weave bigint,lo bigint,hi bigint,has_gaps bit,
            replaces int,bytes int,line varchar(max));
        CREATE TABLE #Ranges(id int,first_line int,last_line int);
        UPDATE STATISTICS #IntIds WITH FULLSCAN; UPDATE STATISTICS #BigIds WITH FULLSCAN;
        UPDATE STATISTICS #Keys WITH FULLSCAN; UPDATE STATISTICS #StageText WITH FULLSCAN;"
    )).await?;
    Ok(())
}

async fn start_events(admin: &mut Client, name: &str, session_id: i32) -> Result<()> {
    admin
        .simple_query(format!(
            "CREATE EVENT SESSION [{name}] ON SERVER
        ADD EVENT sqlserver.rpc_completed(
            SET collect_statement=(0),collect_data_stream=(0),collect_output_parameters=(0)
            ACTION(package0.event_sequence) WHERE ([sqlserver].[session_id]=({session_id})))
        ADD TARGET package0.ring_buffer(SET max_memory=4096)
        WITH (MAX_MEMORY=4096 KB,EVENT_RETENTION_MODE=NO_EVENT_LOSS,MAX_DISPATCH_LATENCY=1 SECONDS);
        ALTER EVENT SESSION [{name}] ON SERVER STATE=START;"
        ))
        .await?;
    Ok(())
}

async fn read_events(admin: &mut Client, name: &str, expected: usize) -> Result<Value> {
    let sql = format!(
        "DECLARE @x xml = (
        SELECT CAST(t.target_data AS xml) FROM sys.dm_xe_session_targets AS t
        JOIN sys.dm_xe_sessions AS s ON s.address=t.event_session_address
        WHERE s.name=N'{name}');
        SELECT (SELECT
            @x.value('(/RingBufferTarget/@truncated)[1]','int') AS truncated,
            @x.value('(/RingBufferTarget/@droppedCount)[1]','int') AS dropped,
            JSON_QUERY((SELECT
                e.x.value('(action[@name=\"event_sequence\"]/value)[1]','bigint') AS sequence,
                e.x.value('(data[@name=\"cpu_time\"]/value)[1]','bigint') AS cpu_us,
                e.x.value('(data[@name=\"duration\"]/value)[1]','bigint') AS elapsed_us,
                e.x.value('(data[@name=\"logical_reads\"]/value)[1]','bigint') AS logical_reads,
                e.x.value('(data[@name=\"row_count\"]/value)[1]','bigint') AS row_count
                FROM @x.nodes('/RingBufferTarget/event') AS e(x)
                ORDER BY sequence FOR JSON PATH)) AS events
            FOR JSON PATH,WITHOUT_ARRAY_WRAPPER) AS payload;"
    );
    for _ in 0..30 {
        let rows = admin.simple_query(&sql).await?.into_first_result();
        let text = rows
            .first()
            .and_then(|row| row.get::<&str, _>("payload"))
            .ok_or("missing events")?;
        let value: Value = serde_json::from_str(text)?;
        if value.get("truncated").and_then(Value::as_u64) != Some(0)
            || value.get("dropped").and_then(Value::as_u64) != Some(0)
        {
            return Err(format!("Extended Events dropped/truncated records: {value}").into());
        }
        let count = value
            .get("events")
            .and_then(Value::as_array)
            .ok_or("events array")?
            .len();
        if count == expected {
            return Ok(value);
        }
        if count > expected {
            return Err(format!("expected {expected} RPC events, received {count}").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err("Extended Events did not deliver all RPC completions".into())
}

async fn plan(admin: &mut Client, tag: &str) -> Result<String> {
    let rows = admin
        .query(
            "SELECT TOP(1) CONVERT(nvarchar(max),p.query_plan) AS plan_xml
         FROM sys.dm_exec_query_stats AS q
         CROSS APPLY sys.dm_exec_sql_text(q.sql_handle) AS t
         CROSS APPLY sys.dm_exec_query_plan_stats(q.plan_handle) AS p
         WHERE t.text LIKE @P1
         ORDER BY q.last_execution_time DESC;",
            &[&format!("%/*{tag}*/%")],
        )
        .await?
        .into_first_result();
    rows.first()
        .and_then(|row| row.get::<String, _>("plan_xml"))
        .ok_or_else(|| "last actual plan unavailable".into())
}

async fn run(
    client: &mut Client,
    admin: &mut Client,
    relay: &Traffic,
    prefix: &str,
    sizes: &[usize],
    repetitions: usize,
    output: &Path,
) -> Result<()> {
    let rows = client
        .simple_query("SELECT @@SPID AS id")
        .await?
        .into_first_result();
    let session_id = rows
        .first()
        .and_then(|row| row.get::<i32, _>("id"))
        .ok_or("session id")?;
    let mut records = File::create(output.join("samples.jsonl"))?;
    for regime in ["reuse_small_first", "size_specific"] {
        for shape in SHAPES {
            for &size in sizes {
                let data = Data::new(size);
                let events_name = format!("{prefix}_events");
                start_events(admin, &events_name, session_id).await?;
                let mut samples = Vec::new();
                for round in 0..repetitions + 3 {
                    for offset in 0..METHODS.len() {
                        let method = METHODS
                            .get((round + offset) % METHODS.len())
                            .ok_or("method")?;
                        let tag = format!(
                            "{prefix}:{regime}:{shape}:{method}:{}",
                            if regime == "size_specific" { size } else { 0 }
                        );
                        let sql = query(shape, method, &tag);
                        if shape == "tuple" {
                            client.simple_query("TRUNCATE TABLE #Sink").await?;
                        } else if shape == "range_tuple" {
                            client.simple_query("TRUNCATE TABLE #Ranges").await?;
                        }
                        let encode_start = Instant::now();
                        let parameter = data.encode(shape, method, prefix)?;
                        let encode_us = encode_start.elapsed().as_secs_f64() * 1_000_000.0;
                        let before = relay.bytes_sent();
                        let started = Instant::now();
                        let result = client
                            .query(&sql, &[parameter.as_ref()])
                            .await?
                            .into_first_result();
                        let call_us = started.elapsed().as_secs_f64() * 1_000_000.0;
                        let bytes = relay.bytes_sent() - before;
                        let found = result
                            .first()
                            .and_then(|row| row.get::<i64, _>("n"))
                            .ok_or("row count")?;
                        if found != i64::try_from(size)? {
                            return Err(format!(
                                "{shape}/{method}: expected {size} rows, got {found}"
                            )
                            .into());
                        }
                        samples.push(json!({
                            "regime":regime,"shape":shape,"size":size,"method":method,
                            "round":round,"warmup":round<3,"encode_us":encode_us,
                            "call_us":call_us,"total_us":encode_us+call_us,"request_bytes":bytes,
                        }));
                    }
                }
                let events = read_events(admin, &events_name, samples.len()).await?;
                admin
                    .simple_query(format!(
                        "ALTER EVENT SESSION [{events_name}] ON SERVER STATE=STOP;
                    DROP EVENT SESSION [{events_name}] ON SERVER;"
                    ))
                    .await?;
                let events = events
                    .get("events")
                    .and_then(Value::as_array)
                    .ok_or("events")?;
                for (mut sample, event) in samples.into_iter().zip(events) {
                    sample
                        .as_object_mut()
                        .ok_or("sample object")?
                        .insert("server".into(), event.clone());
                    serde_json::to_writer(&mut records, &sample)?;
                    writeln!(records)?;
                }
                records.flush()?;
                for method in METHODS {
                    let tag = format!(
                        "{prefix}:{regime}:{shape}:{method}:{}",
                        if regime == "size_specific" { size } else { 0 }
                    );
                    write(
                        output.join(format!("{regime}-{shape}-{size}-{method}.xml")),
                        plan(admin, &tag).await?,
                    )?;
                }
                println!("completed regime={regime} shape={shape} size={size} samples_per_method={repetitions}");
            }
        }
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    if std::env::var("BENCH_OWNED_DATABASE").as_deref() != Ok("1") {
        return Err("set BENCH_OWNED_DATABASE=1 only for a disposable database you own".into());
    }
    if cfg!(debug_assertions) {
        return Err("run this benchmark with cargo bench (release profile)".into());
    }
    let sizes: Vec<usize> = std::env::var("BENCH_SIZES")
        .unwrap_or_else(|_| "1,100,1000,2000,10000,100000".into())
        .split(',')
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    if sizes.first() != Some(&1)
        || sizes.iter().any(|&size| size == 0 || size > TARGET_ROWS)
        || sizes.windows(2).any(|pair| pair.first() >= pair.last())
    {
        return Err("sizes must start at 1, increase strictly and not exceed 200000".into());
    }
    let repetitions: usize = std::env::var("BENCH_SAMPLES")
        .unwrap_or_else(|_| "30".into())
        .parse()?;
    if repetitions < 3 {
        return Err("at least three samples are required".into());
    }
    let output = std::env::var("BENCH_OUTPUT_DIR")?;
    let output = Path::new(&output);
    create_dir_all(output)?;
    let host = std::env::var("TEST_DB_HOST")?;
    let port: u16 = std::env::var("TEST_DB_PORT")
        .unwrap_or_else(|_| "1433".into())
        .parse()?;
    let database = std::env::var("TEST_DB_NAME")?;
    let database_name = database.trim().to_ascii_lowercase();
    if database_name.is_empty()
        || ["master", "model", "msdb", "tempdb"].contains(&database_name.as_str())
    {
        return Err("a disposable user database is required".into());
    }
    let mut config = Config::new();
    config
        .host(&host)
        .port(port)
        .database(database)
        .trust_cert()
        .authentication(AuthMethod::sql_server(
            std::env::var("TEST_DB_USER").unwrap_or_else(|_| "sa".into()),
            std::env::var("TEST_DB_PASSWORD")?,
        ));
    let mut admin = Client::connect(&config).await?;
    let rows = admin
        .simple_query(
            "SELECT (
        SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(40)) AS version,
            CAST(SERVERPROPERTY('Edition') AS nvarchar(80)) AS edition,
            FULLTEXTSERVICEPROPERTY('IsFullTextInstalled') AS fts,
            d.compatibility_level,d.collation_name,d.is_read_committed_snapshot_on,
            d.snapshot_isolation_state,@@VERSION AS engine_banner
        FROM sys.databases AS d WHERE d.name=DB_NAME()
        FOR JSON PATH,WITHOUT_ARRAY_WRAPPER) AS metadata",
        )
        .await?
        .into_first_result();
    let metadata = rows
        .first()
        .and_then(|row| row.get::<&str, _>("metadata"))
        .ok_or("server metadata")?;
    let metadata: Value = serde_json::from_str(metadata)?;
    if metadata.get("compatibility_level").and_then(Value::as_u64) != Some(170)
        || metadata.get("fts").and_then(Value::as_u64) != Some(1)
    {
        return Err("benchmark requires compatibility 170 and installed FTS".into());
    }
    let relay = Traffic::start(host, port).await?;
    config.host("127.0.0.1").port(relay.port);
    let mut client = Client::connect(&config).await?;
    let prefix = format!(
        "bridge_bench_{}_{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let outcome = async {
        setup(&mut client, &mut admin, &prefix).await?;
        write(output.join("environment.json"), serde_json::to_vec_pretty(&json!({
            "server":metadata,"bridge_version":env!("CARGO_PKG_VERSION"),"sizes":sizes,
            "samples":repetitions,"warmups":3,"target_rows":TARGET_ROWS,
            "shapes":SHAPES,"methods":METHODS,"regimes":["reuse_small_first","size_specific"],
            "maxdop":1,"transport":"TLS via counting TCP relay","last_query_plan_stats":true,
            "request_bytes":"client-to-server TCP payload, including TLS/TDS, excluding login and TCP/IP headers",
            "encode_time":"payload construction plus consumer-style pre-bind normalization; final bridge cloning/wire serialization remains in call_us",
        }))?)?;
        run(&mut client, &mut admin, &relay, &prefix, &sizes, repetitions, output).await
    }.await;
    let cleanup = async {
        let name = format!("{prefix}_events");
        admin
            .simple_query(format!(
                "IF EXISTS(SELECT 1 FROM sys.server_event_sessions WHERE name=N'{name}')
            DROP EVENT SESSION [{name}] ON SERVER;"
            ))
            .await?;
        for shape in SHAPES {
            for method in ["tvp_heap", "tvp_pk"] {
                let name = type_name(&prefix, shape, method);
                admin
                    .simple_query(format!(
                        "IF TYPE_ID(N'dbo.{name}') IS NOT NULL DROP TYPE dbo.[{name}];"
                    ))
                    .await?;
            }
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    }
    .await;
    drop(client);
    relay.finish().await?;
    cleanup?;
    outcome
}
