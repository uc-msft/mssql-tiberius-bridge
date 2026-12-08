//! Native SQL Server 2025 JSON/vector acceptance tests.
//!
//! Requires TEST_DB_PASSWORD. All tables are connection-local temporary tables.
//! The ignored float16 acceptance tests additionally require PREVIEW_FEATURES
//! in TEST_DB_NAME and a server that negotiates vector V2. Run them explicitly
//! with `cargo test --test native_types -- --ignored`.

use futures_util::StreamExt;
use mssql_tiberius_bridge::{
    AuthMethod, Client, ColumnType, ColumnValues, Config, Error, IntoRow, JsonValue,
    VectorBaseType, VectorValue, VectorVersion,
};
use serde_json::json;

fn test_config() -> Option<Config> {
    let password = match std::env::var_os("TEST_DB_PASSWORD") {
        Some(password) => password
            .into_string()
            .expect("TEST_DB_PASSWORD must be valid Unicode"),
        None => {
            eprintln!("TEST_DB_PASSWORD not set; skipping native type acceptance test");
            return None;
        }
    };
    let mut config = Config::new();
    config
        .host(std::env::var("TEST_DB_HOST").unwrap_or_else(|_| "localhost".into()))
        .port(
            std::env::var("TEST_DB_PORT")
                .map(|port| port.parse().expect("TEST_DB_PORT must be a valid port"))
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

#[tokio::test]
async fn json_parameters_are_native_including_large_documents_and_sql_null() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.send_string_parameters_as_unicode(false);
    let mut client = Client::connect(&config).await.expect("connect");
    let document = JsonValue(json!({
        "message": "\u{1f642}",
        "values": [true, 42, "string", null],
        "large": "x".repeat(9000),
    }));
    let sql_null: Option<JsonValue> = None;
    let statement = client
        .prepare(
            "SELECT @P1 AS document, @P2 AS missing",
            &[&document, &sql_null],
        )
        .await
        .expect("prepare native JSON parameters");
    for prepared in [false, true] {
        let rows = if prepared {
            statement.query(&mut client, &[&document, &sql_null]).await
        } else {
            client
                .query(
                    "SELECT @P1 AS document, @P2 AS missing",
                    &[&document, &sql_null],
                )
                .await
        }
        .expect("native JSON query")
        .into_first_result();
        let row = rows.first().expect("one JSON row");
        assert_eq!(
            row.columns()
                .first()
                .expect("document metadata")
                .column_type(),
            ColumnType::Json
        );
        assert_eq!(row.get::<JsonValue, _>("document"), Some(document.clone()));
        assert_eq!(row.get::<JsonValue, _>("missing"), None);
        assert!(matches!(row.raw_value(1), Some(ColumnValues::Null)));
    }
    statement.close(&mut client).await.expect("close statement");

    // Native JSON accepts documents, not top-level scalars. In particular,
    // JSON null must be rejected by SQL Server, never silently bound as SQL NULL.
    for scalar in [json!(null), json!(true), json!(42), json!("text")] {
        let error = client
            .query("SELECT @P1 AS scalar_value", &[&JsonValue(scalar)])
            .await
            .err()
            .expect("SQL Server must reject a native JSON scalar");
        assert!(
            error.code().is_some(),
            "expected a structured server error: {error}"
        );
    }
    assert!(!client.is_connection_dead());
    client
        .simple_query("SELECT 1")
        .await
        .expect("reuse after SQL errors");
}

#[tokio::test]
async fn float32_vectors_round_trip_through_rpc_prepare_and_streams() {
    let value = VectorValue::try_from_f32(vec![1.0001, -2.0001, 1.0e-12]).expect("float32");
    check_vector_round_trip(value.clone(), value).await;
}

#[tokio::test]
#[ignore = "requires a server that negotiates vector V2, not just float16 SQL storage"]
async fn float16_vectors_round_trip_through_rpc_prepare_and_streams() {
    check_vector_round_trip(
        VectorValue::try_from_f16(vec![1.0001, -2.0001, 1.0e-12]).expect("float16"),
        VectorValue::try_from_f16(vec![1.0, -2.0, 0.0]).expect("rounded float16"),
    )
    .await;
}

async fn check_vector_round_trip(value: VectorValue, expected: VectorValue) {
    let Some(config) = test_config() else {
        return;
    };
    let mut client = Client::connect(&config).await.expect("connect");
    let missing =
        VectorValue::null(value.dimension_count(), value.base_type()).expect("typed null");
    let statement = client
        .prepare(
            "SELECT @P1 AS embedding, @P2 AS missing",
            &[&value, &missing],
        )
        .await
        .expect("prepare native vectors");
    for prepared in [false, true] {
        let rows = if prepared {
            statement.query(&mut client, &[&value, &missing]).await
        } else {
            client
                .query(
                    "SELECT @P1 AS embedding, @P2 AS missing",
                    &[&value, &missing],
                )
                .await
        }
        .expect("native vector query")
        .into_first_result();
        let row = rows.first().expect("one vector row");
        assert_eq!(
            row.columns()
                .first()
                .expect("vector metadata")
                .column_type(),
            ColumnType::Vector
        );
        assert_eq!(
            row.get::<VectorValue, _>("embedding"),
            Some(expected.clone())
        );
        assert_eq!(row.get::<VectorValue, _>("missing"), None);
        assert!(matches!(row.raw_value(1), Some(ColumnValues::Null)));
    }
    statement.close(&mut client).await.expect("close statement");
    let mut stream = client.query_streamed("SELECT @P1 AS embedding", &[&value]);
    let row = stream
        .next()
        .await
        .expect("one row")
        .expect("stream native vector");
    assert_eq!(row.get::<VectorValue, _>("embedding"), Some(expected));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn native_json_and_float32_bulk_load_without_text_casts() {
    check_native_bulk(
        "vector(3)",
        VectorValue::try_from_f32(vec![1.5, -2.5, 3.5]).expect("float32"),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires a server that negotiates vector V2, not just float16 SQL storage"]
async fn native_json_and_float16_bulk_load_without_text_casts() {
    check_native_bulk(
        "vector(3, float16)",
        VectorValue::try_from_f16(vec![1.5, -2.5, 3.5]).expect("float16"),
    )
    .await;
}

async fn check_native_bulk(sql_type: &str, vector: VectorValue) {
    let Some(config) = test_config() else {
        return;
    };
    let mut client = Client::connect(&config).await.expect("connect");
    client
        .execute(
            &format!(
                "CREATE TABLE #BridgeNativeTypes (id int, embedding {sql_type}, document json)"
            ),
            &[],
        )
        .await
        .expect("create native typed columns");
    let document = JsonValue(json!({"items": [true, null, "\u{1f642}"]}));
    let rows = [
        (1i32, vector.clone(), Some(document.clone())).into_row(),
        (
            2i32,
            VectorValue::null(3, vector.base_type()).expect("vector null"),
            None::<JsonValue>,
        )
            .into_row(),
    ];
    let result = client
        .bulk_insert("#BridgeNativeTypes")
        .batch_size(1)
        .send(rows)
        .await
        .expect("native JSON/vector bulk serialization");
    assert_eq!(result.rows_affected, 2);
    let rows = client
        .simple_query("SELECT embedding, document FROM #BridgeNativeTypes ORDER BY id")
        .await
        .expect("read native bulk values")
        .into_first_result();
    assert_eq!(rows.len(), 2);
    let first = rows.first().expect("populated row");
    assert_eq!(first.get::<VectorValue, _>("embedding"), Some(vector));
    assert_eq!(first.get::<JsonValue, _>("document"), Some(document));
    let second = rows.get(1).expect("nullable row");
    assert_eq!(second.get::<VectorValue, _>("embedding"), None);
    assert_eq!(second.get::<JsonValue, _>("document"), None);
}

#[tokio::test]
async fn float16_parameters_and_typed_nulls_require_negotiated_v2() {
    let Some(config) = test_config() else {
        return;
    };
    for version in [VectorVersion::Off, VectorVersion::V1] {
        let mut config = config.clone();
        config.vector_version(version);
        let mut client = Client::connect(&config)
            .await
            .expect("connect with requested version");
        for value in [
            VectorValue::try_from_f16(vec![1.0, 2.0, 3.0]).expect("float16"),
            VectorValue::null(3, VectorBaseType::Float16).expect("float16 null"),
        ] {
            let error = client
                .query("SELECT @P1", &[&value])
                .await
                .err()
                .expect("float16 must not be sent without V2");
            assert!(matches!(
                error,
                Error::Tds(mssql_tds::error::Error::UsageError(_))
            ));
            assert!(!client.is_connection_dead());
            client
                .simple_query("SELECT 1")
                .await
                .expect("rejected parameter preserves reuse");
        }
        if version == VectorVersion::V1 {
            let single = VectorValue::try_from_f32(vec![1.0]).expect("float32");
            let rows = client
                .query("SELECT @P1 AS embedding", &[&single])
                .await
                .expect("V1 still supports float32")
                .into_first_result();
            assert_eq!(
                rows.first()
                    .expect("one row")
                    .get::<VectorValue, _>("embedding"),
                Some(single)
            );
        }
    }
}

#[tokio::test]
async fn rejected_vector_bulk_does_not_leave_an_incomplete_response_on_a_live_client() {
    let Some(mut config) = test_config() else {
        return;
    };
    config.vector_version(VectorVersion::V1);
    let mut client = Client::connect(&config).await.expect("connect");
    client
        .execute(
            "CREATE TABLE #BridgeVectorRejection (embedding vector(3))",
            &[],
        )
        .await
        .expect("create float32 column");
    let half = VectorValue::try_from_f16(vec![1.0, 2.0, 3.0]).expect("float16");
    let error = client
        .bulk_insert("#BridgeVectorRejection")
        .send([half.into_row()])
        .await
        .expect_err("float16 cannot be written through a V1 connection");
    assert!(matches!(
        error,
        Error::Tds(mssql_tds::error::Error::TypeConversionError(_))
            | Error::Tds(mssql_tds::error::Error::UsageError(_))
    ));

    // Completed bulk failures may retire the connection or settle ATTENTION.
    // Neither outcome may expose a partially written response to the next query.
    if client.is_connection_dead() {
        assert!(matches!(
            client.simple_query("SELECT 1").await,
            Err(Error::Tds(mssql_tds::error::Error::ConnectionClosed(_)))
        ));
    } else {
        let rows = client
            .simple_query("SELECT COUNT(*) AS remaining FROM #BridgeVectorRejection")
            .await
            .expect("reuse only after native cleanup")
            .into_first_result();
        assert_eq!(
            rows.first().expect("count row").get::<i32, _>("remaining"),
            Some(0)
        );
    }
}

#[tokio::test]
async fn server_diagnostics_preserve_numbers_states_and_info_messages() {
    let Some(config) = test_config() else {
        return;
    };
    let mut client = Client::connect(&config).await.expect("connect");
    let error = client
        .simple_query("PRINT 'before error'; RAISERROR ('bridge diagnostic', 16, 7)")
        .await
        .err()
        .expect("server error");
    assert_eq!(error.code(), Some(50000));
    let diagnostic = error.sql_errors().first().expect("server diagnostic");
    assert_eq!(diagnostic.state, 7);
    assert_eq!(diagnostic.class, 16);
    assert_eq!(diagnostic.message, "bridge diagnostic");
    assert!(diagnostic.line_number.is_some_and(|line| line > 0));
    assert!(diagnostic
        .server_name
        .as_ref()
        .is_some_and(|name| !name.is_empty()));
    assert!(client
        .info_messages()
        .iter()
        .any(|message| message.message == "before error"));
    let messages = client.take_info_messages();
    assert!(messages
        .iter()
        .any(|message| message.message == "before error"));
    assert!(client.info_messages().is_empty());
    client
        .simple_query("SELECT 1")
        .await
        .expect("reuse after a drained SQL error");
}
