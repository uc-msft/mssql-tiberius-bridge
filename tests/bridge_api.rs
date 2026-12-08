//! Live acceptance for decoding budgets, structured errors, TVPs, and precision.
//! Uses only owned temporary tables and uniquely named table types.

use deadpool::managed::Object;
use futures_util::TryStreamExt;
use mssql_tiberius_bridge::{
    AuthMethod, Client, Config, DecodeLimitKind, DecodeLimits, Error, ExecuteOptions, Query,
    SqlType, TdsError, TdsManager, TvpBuilder, TvpColumnDef, TvpTypeName,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn test_config() -> Option<Config> {
    let password = match std::env::var_os("TEST_DB_PASSWORD") {
        Some(password) => password.into_string().expect("Unicode password"),
        None => {
            eprintln!("TEST_DB_PASSWORD not set; skipping bridge API acceptance");
            return None;
        }
    };
    let mut config = Config::new();
    config
        .host(std::env::var("TEST_DB_HOST").unwrap_or_else(|_| "localhost".into()))
        .port(
            std::env::var("TEST_DB_PORT")
                .map(|port| port.parse().expect("valid TEST_DB_PORT"))
                .unwrap_or(1433),
        )
        .database(std::env::var("TEST_DB_NAME").unwrap_or_else(|_| "master".into()))
        .authentication(AuthMethod::sql_server(
            std::env::var("TEST_DB_USER").unwrap_or_else(|_| "sa".into()),
            password,
        ))
        .trust_cert();
    Some(config)
}

fn unique_name(prefix: &str) -> String {
    format!(
        "bridge_{prefix}_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos()
    )
}

const PUBLIC_RESPONSE_CAP: usize = 2_162_688;
const LARGE_BINARY: &str =
    "SELECT CONVERT(varbinary(max), REPLICATE(CAST('x' AS varchar(max)), 8192)) AS payload";
const UNREAD_LARGE_BINARY: &str =
    "SELECT 1 AS n; SELECT CONVERT(varbinary(max), REPLICATE(CAST('x' AS varchar(max)), 8192)) AS payload";

fn assert_decode_limit(error: &Error, kind: DecodeLimitKind, limit: usize) {
    let details = match error {
        Error::Tds(TdsError::DecodeLimitExceeded {
            kind,
            limit,
            attempted,
        }) => Some((*kind, *limit, *attempted)),
        _ => None,
    }
    .expect("structured native decode-limit error");
    assert_eq!(details.0, kind);
    assert_eq!(details.1, limit);
    assert!(details.2 > limit);
    assert!(error.is_connection_dead());
    assert!(!error.is_transient());
    assert_eq!(error.code(), None);
}

async fn assert_decode_retired(client: &mut Client) {
    assert!(client.is_connection_dead());
    assert!(matches!(
        client.ping().await,
        Err(Error::Tds(TdsError::ConnectionClosed(_)))
    ));
    assert!(matches!(
        client.simple_query("SELECT 1").await,
        Err(Error::Tds(TdsError::ConnectionClosed(_)))
    ));
}

#[tokio::test]
async fn decode_limits_leave_default_connections_unlimited() {
    let Some(mut config) = test_config() else {
        return;
    };
    let sql = format!(
        "SELECT CONVERT(varbinary(max), REPLICATE(CAST('x' AS varchar(max)), {})) AS payload",
        PUBLIC_RESPONSE_CAP + 1
    );
    let mut unlimited = Client::connect(&config)
        .await
        .expect("unlimited connection");
    let rows = unlimited
        .simple_query(&sql)
        .await
        .expect("default has no decode budget")
        .into_first_result();
    assert_eq!(
        rows.first()
            .expect("payload row")
            .get::<&[u8], _>("payload")
            .expect("binary payload")
            .len(),
        PUBLIC_RESPONSE_CAP + 1
    );
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: PUBLIC_RESPONSE_CAP,
        max_column_bytes: PUBLIC_RESPONSE_CAP,
    }));
    let mut bounded = Client::connect(&config).await.expect("bounded connection");
    let error = bounded
        .simple_query(&sql)
        .await
        .err()
        .expect("oversized response is rejected");
    let kind = match &error {
        Error::Tds(TdsError::DecodeLimitExceeded { kind, .. }) => Some(*kind),
        _ => None,
    }
    .expect("native budget scope");
    assert_decode_limit(&error, kind, PUBLIC_RESPONSE_CAP);
    assert_decode_retired(&mut bounded).await;
}

#[tokio::test]
async fn decode_column_limits_cover_batch_rpc_and_streaming_values() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: PUBLIC_RESPONSE_CAP,
        max_column_bytes: 4096,
    }));
    for mode in ["batch", "rpc", "execute", "rows", "rpc_rows", "compat"] {
        let mut client = Client::connect(&config).await.expect("bounded connection");
        let error = match mode {
            "batch" => client.simple_query(LARGE_BINARY).await.err(),
            "rpc" => client
                .query(
                    "SELECT CONVERT(varbinary(max), REPLICATE(CAST('x' AS varchar(max)), @P1)) AS payload",
                    &[&8192_i32],
                )
                .await
                .err(),
            "execute" => client.execute(LARGE_BINARY, &[]).await.err(),
            "rows" => client
                .simple_query_streamed(
                    "SELECT REPLICATE(CAST(N'x' AS nvarchar(max)), 1800) AS payload",
                )
                .try_collect::<Vec<_>>()
                .await
                .err(),
            "rpc_rows" => client
                .query_streamed(
                    "SELECT REPLICATE(CAST(N'x' AS nvarchar(max)), @P1) AS payload",
                    &[&1800_i32],
                )
                .try_collect::<Vec<_>>()
                .await
                .err(),
            _ => client
                .query_compat(
                    "SELECT REPLICATE(CAST(N'x' AS nvarchar(max)), 1800) AS payload",
                    &[],
                )
                .try_collect::<Vec<_>>()
                .await
                .err(),
        }
        .expect("cell exceeds its native reservation budget");
        assert_decode_limit(&error, DecodeLimitKind::Column, 4096);
        assert_decode_retired(&mut client).await;
    }
}

#[tokio::test]
async fn decode_zero_column_budget_allows_only_null_and_empty_values() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: PUBLIC_RESPONSE_CAP,
        max_column_bytes: 0,
    }));
    let mut client = Client::connect(&config).await.expect("bounded connection");
    let rows = client
        .simple_query(
            "SELECT CAST(NULL AS nvarchar(max)) AS n, \
             CAST(N'' AS nvarchar(max)) AS e, CAST(0x AS varbinary(max)) AS b",
        )
        .await
        .expect("NULL and empty values need no column reservation")
        .into_first_result();
    let row = rows.first().expect("one row");
    assert_eq!(row.get::<&str, _>("n"), None);
    assert_eq!(row.get::<&str, _>("e"), Some(""));
    assert_eq!(row.get::<&[u8], _>("b"), Some([].as_slice()));
    let error = client
        .simple_query("SELECT CAST(N'x' AS nvarchar(max))")
        .await
        .err()
        .expect("zero does not mean unlimited");
    assert_decode_limit(&error, DecodeLimitKind::Column, 0);
    assert_decode_retired(&mut client).await;
}

#[tokio::test]
async fn decode_response_budget_spans_results_but_not_completed_commands() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: 100_000,
        max_column_bytes: 4096,
    }));
    let mut client = Client::connect(&config).await.expect("bounded connection");
    let one_result = "SELECT CONVERT(varbinary(2048), REPLICATE('x', 2048)) AS payload \
                      FROM GENERATE_SERIES(1, 20)";
    for _ in 0..2 {
        let rows = client
            .simple_query(one_result)
            .await
            .expect("each separate command fits the response budget")
            .into_first_result();
        assert_eq!(rows.len(), 20);
    }
    let error = client
        .simple_query(format!("{one_result}; {one_result}"))
        .await
        .err()
        .expect("combined result sets exceed the response budget");
    assert_decode_limit(&error, DecodeLimitKind::Response, 100_000);
    assert_decode_retired(&mut client).await;
}

#[tokio::test]
async fn decode_limit_in_unread_results_retires_next_query_reset_and_cancel() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: PUBLIC_RESPONSE_CAP,
        max_column_bytes: 4096,
    }));
    for cleanup in ["query", "reset", "cancel"] {
        let mut client = Client::connect(&config).await.expect("bounded connection");
        let mut rows = client.simple_query_streamed(UNREAD_LARGE_BINARY);
        assert_eq!(
            rows.try_next()
                .await
                .expect("first row")
                .expect("one row")
                .get::<i32, _>("n"),
            Some(1)
        );
        drop(rows);
        assert!(!client.is_connection_dead());
        let error = match cleanup {
            "reset" => client.reset_session().await.err(),
            "cancel" => client.cancel_query(5).await.err(),
            _ => client.simple_query("SELECT 2").await.err(),
        }
        .expect("unread-result drain must enforce the original budget");
        assert_decode_limit(&error, DecodeLimitKind::Column, 4096);
        assert_decode_retired(&mut client).await;
    }
}

#[tokio::test]
async fn decode_limit_during_pool_reset_replaces_the_connection() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.decode_limits(Some(DecodeLimits {
        max_response_bytes: PUBLIC_RESPONSE_CAP,
        max_column_bytes: 4096,
    }));
    let pool = TdsManager::create_pool(config, 1).expect("pool");
    let mut client = Box::pin(pool.get()).await.expect("first checkout");
    let mut rows = client.simple_query_streamed(UNREAD_LARGE_BINARY);
    rows.try_next().await.expect("first row").expect("one row");
    drop(rows);
    assert!(!client.is_connection_dead());
    drop(client);

    let mut replacement = Box::pin(pool.get()).await.expect("replacement checkout");
    assert_eq!(Object::metrics(&replacement).recycle_count, 0);
    replacement
        .simple_query("SELECT 1")
        .await
        .expect("replacement is usable");
    let error = replacement
        .simple_query(LARGE_BINARY)
        .await
        .err()
        .expect("replacement retains the configured limits");
    assert_decode_limit(&error, DecodeLimitKind::Column, 4096);
    assert_decode_retired(&mut replacement).await;
}

#[tokio::test]
async fn unique_key_predicates_use_real_2627_and_2601_errors() {
    let Some(config) = test_config() else { return };
    let mut client = Client::connect(&config).await.expect("connect");
    client
        .execute(
            "CREATE TABLE #BridgeUnique (id int PRIMARY KEY, value int);
             CREATE UNIQUE INDEX IX_BridgeUnique ON #BridgeUnique(value);
             INSERT #BridgeUnique VALUES (1, 7);",
            &[],
        )
        .await
        .expect("set up unique constraints");
    for (sql, number) in [
        ("INSERT #BridgeUnique VALUES (1, 8)", 2627),
        ("INSERT #BridgeUnique VALUES (2, 7)", 2601),
    ] {
        let error = client.execute(sql, &[]).await.expect_err("duplicate key");
        assert_eq!(error.code(), Some(number));
        assert!(error.is_unique_violation());
        assert!(!error.is_deadlock());
        assert!(!error.is_lock_timeout());
        assert!(!error.is_connection_dead());
        assert!(!error.is_transient());
        let info = error.sql_errors().first().expect("SQL error info");
        assert_eq!(info.class, 14);
        assert!(info.line_number.is_some());
        assert!(!client.is_connection_dead());
    }
    let rows = client
        .simple_query("SELECT COUNT(*) AS n FROM #BridgeUnique")
        .await
        .expect("connection remains usable")
        .into_first_result();
    assert_eq!(rows.first().expect("count").get::<i32, _>("n"), Some(1));
}

#[tokio::test]
async fn lock_timeout_predicate_uses_real_1222_without_retrying() {
    let Some(config) = test_config() else { return };
    let mut owner = Client::connect(&config).await.expect("lock owner");
    let mut waiter = Client::connect(&config).await.expect("lock waiter");
    let table = format!("##{}", unique_name("lock"));
    owner
        .execute(
            format!(
                "CREATE TABLE {table} (id int PRIMARY KEY, value int);
                 INSERT {table} VALUES (1, 0);
                 BEGIN TRANSACTION;
                 UPDATE {table} WITH (ROWLOCK) SET value = 1 WHERE id = 1;"
            ),
            &[],
        )
        .await
        .expect("hold a row lock");
    let error = waiter
        .execute_with_options(
            format!(
                "SET LOCK_TIMEOUT 200;
                 UPDATE {table} WITH (ROWLOCK) SET value = 2 WHERE id = 1;"
            ),
            &[],
            ExecuteOptions::new().timeout_secs(10),
        )
        .await
        .expect_err("server-side lock timeout");
    assert_eq!(error.code(), Some(1222));
    assert!(error.is_lock_timeout());
    assert!(error.is_transient());
    assert!(!error.is_connection_dead());
    assert!(!error.is_unique_violation());
    assert!(!error.is_deadlock());
    owner
        .execute("ROLLBACK TRANSACTION", &[])
        .await
        .expect("release owner lock");
    waiter
        .execute("SET LOCK_TIMEOUT -1", &[])
        .await
        .expect("restore lock timeout");
    let rows = waiter
        .simple_query(format!("SELECT value FROM {table} WHERE id = 1"))
        .await
        .expect("connection reusable after lock timeout")
        .into_first_result();
    assert_eq!(rows.first().expect("row").get::<i32, _>("value"), Some(0));
    owner
        .execute(format!("DROP TABLE {table}"), &[])
        .await
        .expect("drop owned temporary table");
}

#[tokio::test]
async fn deadlock_predicate_uses_real_1205_without_retrying() {
    let Some(config) = test_config() else { return };
    let mut victim = Client::connect(&config).await.expect("victim");
    let mut survivor = Client::connect(&config).await.expect("survivor");
    let table = format!("##{}", unique_name("deadlock"));
    victim
        .execute(
            format!(
                "CREATE TABLE {table} (id int PRIMARY KEY, value int);
                 INSERT {table} VALUES (1, 0), (2, 0);
                 SET DEADLOCK_PRIORITY LOW;
                 BEGIN TRANSACTION;
                 UPDATE {table} WITH (ROWLOCK) SET value = 1 WHERE id = 1;"
            ),
            &[],
        )
        .await
        .expect("first lock");
    survivor
        .execute(
            format!(
                "BEGIN TRANSACTION;
                 UPDATE {table} WITH (ROWLOCK) SET value = 2 WHERE id = 2;"
            ),
            &[],
        )
        .await
        .expect("second lock");
    let (victim_result, survivor_result) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            victim.execute_with_options(
                format!("UPDATE {table} WITH (ROWLOCK) SET value = 1 WHERE id = 2"),
                &[],
                ExecuteOptions::new().timeout_secs(25),
            ),
            survivor.execute_with_options(
                format!("UPDATE {table} WITH (ROWLOCK) SET value = 2 WHERE id = 1"),
                &[],
                ExecuteOptions::new().timeout_secs(25),
            ),
        )
    })
    .await
    .expect("deadlock detection must complete");
    let error = victim_result.expect_err("lower-priority transaction is victim");
    survivor_result.expect("survivor completes without an application retry");
    assert_eq!(error.code(), Some(1205));
    assert!(error.is_deadlock());
    assert!(error.is_transient());
    assert!(!error.is_connection_dead());
    assert!(!error.is_lock_timeout());
    survivor
        .execute("ROLLBACK TRANSACTION", &[])
        .await
        .expect("roll back survivor");
    let rows = victim
        .simple_query("SELECT @@TRANCOUNT AS n")
        .await
        .expect("deadlock does not kill the connection")
        .into_first_result();
    assert_eq!(
        rows.first().expect("transaction count").get::<i32, _>("n"),
        Some(0)
    );
    assert!(!victim.has_active_transaction());
    victim
        .execute(format!("DROP TABLE {table}"), &[])
        .await
        .expect("drop owned temporary table");
}

#[tokio::test]
async fn fatal_server_error_requires_discarding_its_connection() {
    let Some(config) = test_config() else { return };
    let mut client = Client::connect(&config).await.expect("connect");
    let error = client
        .execute_with_options(
            "RAISERROR (N'bridge fatal-error acceptance', 20, 1) WITH LOG",
            &[],
            ExecuteOptions::new().timeout_secs(10),
        )
        .await
        .expect_err("severity 20 closes only this test connection");
    assert!(error.is_connection_dead(), "{error}");
    drop(client);
}

#[tokio::test]
async fn precision_reports_declared_metadata_even_for_null_values() {
    let Some(config) = test_config() else { return };
    let mut client = Client::connect(&config).await.expect("connect");
    let rows = client
        .simple_query(
            "SELECT CAST(1 AS decimal(18,4)) AS decimal_value,
                    CAST(NULL AS numeric(38,12)) AS null_numeric,
                    CAST(1 AS money) AS money_value,
                    CAST(NULL AS smallmoney) AS null_smallmoney,
                    CAST(1 AS int) AS int_value",
        )
        .await
        .expect("select typed metadata")
        .into_first_result();
    let row = rows.first().expect("metadata row");
    assert_eq!(
        row.columns()
            .iter()
            .map(|column| column.precision())
            .collect::<Vec<_>>(),
        [Some(18), Some(38), Some(19), Some(10), None]
    );
    assert_eq!(
        row.columns()
            .iter()
            .take(2)
            .map(|column| column.scale())
            .collect::<Vec<_>>(),
        [Some(4), Some(12)]
    );
}

#[tokio::test]
async fn typed_tvps_round_trip_through_rpc_streamed_and_compat_queries() {
    let Some(config) = test_config() else { return };
    let mut client = Client::connect(&config).await.expect("connect");
    let name = unique_name("tvp");
    client
        .execute(
            format!(
                "CREATE TYPE dbo.[{name}] AS TABLE (
                    id int NOT NULL,
                    note nvarchar(40) NULL,
                    payload nvarchar(max) NULL,
                    amount decimal(18,4) NULL,
                    created_at datetime2(3) NULL,
                    bytes varbinary(max) NULL
                 )"
            ),
            &[],
        )
        .await
        .expect("create owned table type");
    let mut table = TvpBuilder::new(
        TvpTypeName::new(Some("dbo".into()), name.clone()),
        vec![
            TvpColumnDef::new(SqlType::Int(None)),
            TvpColumnDef::new(SqlType::NVarchar(None, 40)),
            TvpColumnDef::new(SqlType::NVarcharMax(None)),
            TvpColumnDef {
                precision: Some(18),
                scale: Some(4),
                ..TvpColumnDef::new(SqlType::Decimal(None))
            },
            TvpColumnDef {
                scale: Some(3),
                ..TvpColumnDef::new(SqlType::DateTime2(None))
            },
            TvpColumnDef::new(SqlType::VarBinaryMax(None)),
        ],
    )
    .expect("typed table builder");
    let payload = "x".repeat(9000);
    let amount = rust_decimal::Decimal::new(12345, 2);
    let created_at = chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
        .expect("date")
        .and_hms_milli_opt(3, 4, 5, 120)
        .expect("time");
    let bytes = vec![0_u8, 1, 255];
    table
        .push_row(&[
            &1_i32,
            &"hello \u{1f642}",
            &payload,
            &amount,
            &created_at,
            &bytes,
        ])
        .expect("non-null row");
    table
        .push_row(&[
            &2_i32,
            &None::<String>,
            &None::<String>,
            &None::<rust_decimal::Decimal>,
            &None::<chrono::NaiveDateTime>,
            &None::<Vec<u8>>,
        ])
        .expect("typed SQL NULL row");
    let parameter = table.build();
    let sql = "SELECT id, note, payload, amount, created_at, bytes
               FROM @P2 WHERE id > @P1 AND @P3 = N'keep' ORDER BY id";
    let error = client
        .prepare(sql, &[&0_i32, &parameter, &"keep"])
        .await
        .expect_err("prepared TVPs need a native API");
    assert!(matches!(
        error,
        Error::Conversion(message) if message.contains("table-valued parameters")
    ));
    assert!(!client.is_connection_dead());
    for streamed in [false, true] {
        let rows = if streamed {
            client
                .query_streamed(sql, &[&0_i32, &parameter, &"keep"])
                .try_collect::<Vec<_>>()
                .await
        } else {
            client
                .query(sql, &[&0_i32, &parameter, &"keep"])
                .await
                .map(|result| result.into_first_result())
        }
        .expect("query native TVP");
        assert_eq!(rows.len(), 2);
        let row = rows.first().expect("value row");
        assert_eq!(row.get::<i32, _>("id"), Some(1));
        assert_eq!(
            row.get::<String, _>("note").as_deref(),
            Some("hello \u{1f642}")
        );
        assert_eq!(row.get::<String, _>("payload"), Some(payload.clone()));
        assert_eq!(row.get::<rust_decimal::Decimal, _>("amount"), Some(amount));
        assert_eq!(
            row.get::<chrono::NaiveDateTime, _>("created_at"),
            Some(created_at)
        );
        assert_eq!(row.get::<Vec<u8>, _>("bytes"), Some(bytes.clone()));
        let null_row = rows.last().expect("NULL row");
        assert_eq!(null_row.get::<String, _>("note"), None);
        assert_eq!(null_row.get::<String, _>("payload"), None);
        assert_eq!(null_row.get::<rust_decimal::Decimal, _>("amount"), None);
        assert_eq!(null_row.get::<chrono::NaiveDateTime, _>("created_at"), None);
        assert_eq!(null_row.get::<Vec<u8>, _>("bytes"), None);
    }
    client
        .execute("CREATE TABLE #TvpExecution (id int)", &[])
        .await
        .expect("create owned execution table");
    let result = client
        .execute(
            "INSERT INTO #TvpExecution SELECT id + @P1 FROM @P2 WHERE @P3 = N'keep'",
            &[&10_i32, &parameter, &"keep"],
        )
        .await
        .expect("execute TVP DML");
    assert_eq!(result.rows_affected(), &[2]);
    let rows = client
        .simple_query("SELECT SUM(id) AS total FROM #TvpExecution")
        .await
        .expect("verify TVP effects")
        .into_first_result();
    assert_eq!(rows.first().expect("sum").get::<i32, _>("total"), Some(23));
    let mut query = Query::new("SELECT COUNT(*) AS n FROM @P1");
    query.bind(parameter);
    let rows = query
        .query(&mut client)
        .await
        .expect("compatibility query")
        .into_first_result()
        .await
        .expect("compatibility rows");
    assert_eq!(rows.first().expect("count").get::<i32, _>("n"), Some(2));
    client
        .execute(format!("DROP TYPE dbo.[{name}]"), &[])
        .await
        .expect("drop owned table type");
}

#[tokio::test]
async fn empty_tvp_and_local_rejections_preserve_connection_usability() {
    let Some(config) = test_config() else { return };
    let mut client = Client::connect(&config).await.expect("connect");
    let name = unique_name("empty_tvp");
    client
        .execute(
            format!("CREATE TYPE dbo.[{name}] AS TABLE (id int, note nvarchar(2))"),
            &[],
        )
        .await
        .expect("create owned type");
    let mut table = TvpBuilder::new(
        TvpTypeName::new(Some("dbo".into()), name.clone()),
        vec![
            TvpColumnDef::new(SqlType::Int(None)),
            TvpColumnDef::new(SqlType::NVarchar(None, 2)),
        ],
    )
    .expect("builder");
    table.push_row(&[&1_i32]).expect_err("wrong shape");
    table
        .push_row(&[&"wrong type", &"ok"])
        .expect_err("wrong type");
    table
        .push_row(&[&1_i32, &"long"])
        .expect_err("wrong length");
    let parameter = table.build();
    let rows = client
        .query("SELECT COUNT(*) AS n FROM @P1", &[&parameter])
        .await
        .expect("empty TVP")
        .into_first_result();
    assert_eq!(rows.first().expect("count").get::<i32, _>("n"), Some(0));
    assert!(!client.is_connection_dead());
    client
        .execute(format!("DROP TYPE dbo.[{name}]"), &[])
        .await
        .expect("drop owned type");
}
