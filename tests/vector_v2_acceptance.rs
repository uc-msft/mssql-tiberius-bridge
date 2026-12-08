//! Opt-in tests for an endpoint that actually acknowledges vector V2.
//! TEST_DB_NAME must identify an owned disposable database. Run serially.
//! PREVIEW_FEATURES is toggled only with TEST_ALLOW_PREVIEW_TOGGLE=1.

#[path = "support/traffic.rs"]
mod traffic;

use mssql_tiberius_bridge::{
    AuthMethod, Client, ColumnType, Config, EncryptionLevel, IntoRow, VectorBaseType, VectorValue,
    VectorVersion,
};
use traffic::{tds_messages, Traffic};

fn config(version: VectorVersion) -> Config {
    let mut config = Config::new();
    config
        .host(std::env::var("TEST_DB_HOST").expect("TEST_DB_HOST"))
        .port(
            std::env::var("TEST_DB_PORT")
                .unwrap_or_else(|_| "1433".into())
                .parse()
                .expect("port"),
        )
        .database(std::env::var("TEST_DB_NAME").expect("owned TEST_DB_NAME"))
        .authentication(AuthMethod::sql_server(
            std::env::var("TEST_DB_USER").unwrap_or_else(|_| "sa".into()),
            std::env::var("TEST_DB_PASSWORD").expect("TEST_DB_PASSWORD"),
        ))
        .vector_version(version)
        .trust_cert();
    config
}

#[tokio::test]
#[ignore = "requires an owned endpoint acknowledging vector V2 and permitting plaintext data capture"]
async fn rpc_and_bulk_float16_have_golden_wire_values() {
    let host = std::env::var("TEST_DB_HOST").expect("TEST_DB_HOST");
    let port = std::env::var("TEST_DB_PORT")
        .unwrap_or_else(|_| "1433".into())
        .parse()
        .expect("port");
    let relay = Traffic::start(host, port).await.expect("traffic relay");
    let mut config = config(VectorVersion::V2);
    config
        .host("127.0.0.1")
        .port(relay.port)
        .encryption(EncryptionLevel::Off);
    let mut client = Client::connect(&config).await.expect("connect");
    let value = VectorValue::try_from_f16(vec![1.0, -2.0, 0.5]).expect("half vector");
    let null = VectorValue::null(3, VectorBaseType::Float16).expect("typed null");
    // USHORT length, A9/01 layout, dimensions, float16 tag, reserved bytes,
    // and independently specified IEEE binary16 values 3C00/C000/3800.
    let golden = [
        0x0e, 0, 0xa9, 1, 3, 0, 1, 0, 0, 0, 0, 0x3c, 0, 0xc0, 0, 0x38,
    ];
    for (parameter, body) in [(&value, golden.as_slice()), (&null, &[0xff, 0xff])] {
        relay.start_capture();
        client
            .query("SELECT @P1 AS v", &[parameter])
            .await
            .expect("RPC");
        let (wire, _) = relay.finish_capture();
        let messages = tds_messages(&wire);
        let rpc = &messages
            .iter()
            .find(|(kind, _)| *kind == 3)
            .expect("RPC message")
            .1;
        let expected = [&[0xf5, 0x0e, 0, 1][..], body].concat();
        assert!(rpc.ends_with(&expected), "RPC vector suffix: {rpc:02x?}");
        println!("rpc_vector_suffix={expected:02x?}");
    }
    client
        .simple_query("CREATE TABLE #VectorGolden (v vector(3,float16) NULL)")
        .await
        .expect("table");
    relay.start_capture();
    client
        .bulk_insert("#VectorGolden")
        .send([value.into_row(), null.into_row()])
        .await
        .expect("bulk");
    let (wire, _) = relay.finish_capture();
    let messages = tds_messages(&wire);
    let bulk = &messages
        .iter()
        .find(|(kind, _)| *kind == 7)
        .expect("bulk message")
        .1;
    let suffix = [
        &[0xd1][..],
        golden.as_slice(),
        &[0xd1, 0xff, 0xff],
        &[0xfd, 0, 0, 0, 0, 0, 0, 0, 0],
    ]
    .concat();
    assert!(
        bulk.windows(4).any(|bytes| bytes == [0xf5, 0x0e, 0, 1]),
        "vector TYPE_INFO"
    );
    assert!(bulk.ends_with(&suffix), "bulk rows: {bulk:02x?}");
    println!("bulk_row_suffix={suffix:02x?}");
    drop(client);
    relay.finish().await.expect("relay shutdown");
}

#[tokio::test]
#[ignore = "requires vector V2, not merely float16 SQL storage"]
async fn maximum_dimensions_rounding_distance_and_versions() {
    let mut client = Client::connect(&config(VectorVersion::V2))
        .await
        .expect("connect V2");
    let input: Vec<f32> = (0..3996).map(|i| ((i % 23) as f32 - 11.0) / 7.0).collect();
    let half = VectorValue::try_from_f16(input.clone()).expect("3996 dimensions");
    VectorValue::try_from_f16(vec![0.0; 3997]).expect_err("oversized value");
    VectorValue::null(3997, VectorBaseType::Float16).expect_err("oversized NULL");
    client
        .simple_query("CREATE TABLE #VectorLimit (v vector(3996,float16))")
        .await
        .expect("3996 column");
    client
        .execute("INSERT #VectorLimit VALUES (@P1)", &[&half])
        .await
        .expect("3996 RPC");
    client
        .bulk_insert("#VectorLimit")
        .send([half.into_row()])
        .await
        .expect("3996 bulk");
    let rows = client
        .simple_query("SELECT v FROM #VectorLimit")
        .await
        .expect("read vectors")
        .into_first_result();
    assert_eq!(rows.len(), 2);
    let mut maximum_error = 0.0_f32;
    for row in rows {
        let actual = row.get::<VectorValue, _>("v").expect("float16 vector");
        assert_eq!(actual.base_type(), VectorBaseType::Float16);
        assert_eq!(actual.dimension_count(), 3996);
        for (original, rounded) in input.iter().zip(actual.as_f32().expect("elements")) {
            let error = (original - rounded).abs();
            maximum_error = maximum_error.max(error);
            assert!(error <= original.abs() * 0.0005 + 0.00000006);
        }
    }
    let error = client
        .simple_query("CREATE TABLE #TooWide (v vector(3997,float16))")
        .await
        .err()
        .expect("server rejects 3997");
    assert_eq!(error.code(), Some(2717));
    println!("dimension_3997_sql_error={error}; max_roundtrip_abs_error={maximum_error}");
    let a = vec![0.1234_f32, -0.75, 0.3333, 1.125];
    let b = vec![-0.2_f32, 0.5, 1.2345, 0.25];
    let ah = VectorValue::try_from_f16(a.clone()).expect("half");
    let bh = VectorValue::try_from_f16(b.clone()).expect("half");
    let af = VectorValue::try_from_f32(a).expect("single");
    let bf = VectorValue::try_from_f32(b).expect("single");
    client.simple_query("CREATE TABLE #Distances (ah vector(4,float16),bh vector(4,float16),af vector(4),bf vector(4))")
        .await.expect("distance columns");
    client
        .execute(
            "INSERT #Distances VALUES (@P1,@P2,@P3,@P4)",
            &[&ah, &bh, &af, &bf],
        )
        .await
        .expect("insert distance values");
    for metric in ["cosine", "euclidean", "dot"] {
        let rows = client.simple_query(format!(
            "SELECT VECTOR_DISTANCE('{metric}',ah,bh) AS half_distance, VECTOR_DISTANCE('{metric}',af,bf) AS single_distance FROM #Distances"
        )).await.expect("distance").into_first_result();
        let row = rows.first().expect("distance row");
        let h = row.get::<f64, _>("half_distance").expect("half distance");
        let f = row
            .get::<f64, _>("single_distance")
            .expect("single distance");
        assert!((h - f).abs() <= 0.002, "{metric}: {h} versus {f}");
        println!("distance_metric={metric}; float16={h}; float32={f}");
    }
    for version in [VectorVersion::V1, VectorVersion::V2] {
        let mut reader = Client::connect(&config(version))
            .await
            .expect("version connection");
        let rows = reader.simple_query(
            "SELECT CAST('[1,-2,0.5]' AS vector(3,float16)) AS half_value, CAST('[1,-2,0.5]' AS vector(3)) AS single_value"
        ).await.expect("version representation").into_first_result();
        let row = rows.first().expect("representation row");
        let column = row.columns().first().expect("half column");
        println!(
            "requested={version:?}; half_column={:?}; half_value={:?}; single_value={:?}",
            column.column_type(),
            row.raw_value(0),
            row.raw_value(1)
        );
        assert_eq!(
            row.get::<VectorValue, _>("single_value")
                .expect("float32")
                .base_type(),
            VectorBaseType::Float32
        );
        if version == VectorVersion::V2 {
            assert_eq!(column.column_type(), ColumnType::Vector);
            assert_eq!(
                row.get::<VectorValue, _>("half_value")
                    .expect("float16")
                    .base_type(),
                VectorBaseType::Float16
            );
        } else {
            assert_eq!(column.column_type(), ColumnType::Varchar);
            let text = row
                .get::<&str, _>("half_value")
                .expect("V1 textual fallback");
            let values: Vec<f32> = serde_json::from_str(text).expect("JSON vector");
            assert_eq!(values, [1.0, -2.0, 0.5]);
        }
    }
}

#[tokio::test]
#[ignore = "explicitly toggles PREVIEW_FEATURES in an owned disposable database"]
async fn preview_off_behavior_is_reported_and_restored() {
    let database = std::env::var("TEST_DB_NAME")
        .expect("owned database")
        .trim()
        .to_ascii_lowercase();
    assert!(
        !database.is_empty(),
        "a disposable user database is required"
    );
    assert!(!["master", "model", "msdb", "tempdb"].contains(&database.as_str()));
    assert_eq!(
        std::env::var("TEST_ALLOW_PREVIEW_TOGGLE").as_deref(),
        Ok("1")
    );
    let mut client = Client::connect(&config(VectorVersion::V2))
        .await
        .expect("connect");
    let rows = client.simple_query(
        "SELECT CAST(value AS int) AS enabled FROM sys.database_scoped_configurations WHERE name='PREVIEW_FEATURES'"
    ).await.expect("scoped configuration").into_first_result();
    if rows.is_empty() {
        println!("preview_features_setting=unsupported");
        return;
    }
    let before = rows
        .first()
        .expect("setting row")
        .get::<i32, _>("enabled")
        .expect("setting");
    client
        .simple_query("ALTER DATABASE SCOPED CONFIGURATION SET PREVIEW_FEATURES=OFF")
        .await
        .expect("disable preview in owned database");
    let half = VectorValue::try_from_f16(vec![1.0, -2.0, 0.5]).expect("half");
    let rpc = client.query("SELECT @P1 AS v", &[&half]).await;
    let ddl = client
        .simple_query("CREATE TABLE #PreviewOff (v vector(3,float16))")
        .await;
    let fresh_rpc = async {
        let mut fresh = Client::connect(&config(VectorVersion::V2)).await?;
        fresh.query("SELECT @P1 AS v", &[&half]).await
    }
    .await;
    let rows = client.simple_query(
        "SELECT CAST(value AS int) AS enabled FROM sys.database_scoped_configurations WHERE name='PREVIEW_FEATURES'"
    ).await.expect("read OFF").into_first_result();
    let during = rows
        .first()
        .expect("setting row")
        .get::<i32, _>("enabled")
        .expect("setting");
    client
        .simple_query(format!(
            "ALTER DATABASE SCOPED CONFIGURATION SET PREVIEW_FEATURES={}",
            if before == 0 { "OFF" } else { "ON" }
        ))
        .await
        .expect("restore preview");
    let rows = client.simple_query(
        "SELECT CAST(value AS int) AS enabled FROM sys.database_scoped_configurations WHERE name='PREVIEW_FEATURES'"
    ).await.expect("read restored").into_first_result();
    let after = rows
        .first()
        .expect("setting row")
        .get::<i32, _>("enabled")
        .expect("setting");
    assert_eq!(during, 0);
    assert_eq!(before, after);
    println!(
        "preview_before={before}; during={during}; after={after}; rpc={}; ddl={}; fresh_rpc={}",
        rpc.map(|_| "accepted".to_string())
            .unwrap_or_else(|error| error.to_string()),
        ddl.map(|_| "accepted".to_string())
            .unwrap_or_else(|error| error.to_string()),
        fresh_rpc
            .map(|_| "accepted".to_string())
            .unwrap_or_else(|error| error.to_string())
    );
}
