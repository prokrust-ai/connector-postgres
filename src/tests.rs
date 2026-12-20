use super::*;
use arrow::array::{Array, Decimal128Array, Int64Array, TimestampMicrosecondArray, UInt64Array};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};

fn spec() -> Value {
    let mut value: Value = serde_json::from_str(include_str!("../examples/retail.json")).unwrap();
    value["spec"].take()
}
fn provider(config: Value) -> Result<Postgres> {
    Postgres::new(serde_json::from_value(config).map_err(|_| invalid_config())?)
}
fn table(name: &str) -> Table {
    Table {
        schema: "retail".into(),
        table: name.into(),
    }
}

#[test]
fn schema_and_selector_are_bounded_and_scoped() {
    let source = provider(spec()).unwrap();
    let selector: Value =
        serde_json::from_str(include_str!("../examples/invoices-selector.json")).unwrap();
    let selector = make_selector("v1", &selector["config"]).unwrap();
    Postgres::schemas().unwrap().validate(&selector).unwrap();
    assert!(source.table(&selector).unwrap() == table("invoices"));
    for invalid in [
        json!({"kind":"table","schema":"other","table":"invoices"}),
        json!({"kind":"schema","schema":"retail"}),
        json!({"kind":"table","schema":"retail","table":"a\"; --"}),
        json!({"kind":"table","schema":"retail","table":"a.b"}),
        json!({"kind":"table","schema":"retail","table":"a".repeat(64)}),
        json!({"kind":"table","schema":"retail","table":"invoices","sql":"query"}),
    ] {
        assert!(
            source
                .table(&make_selector("v1", &invalid).unwrap())
                .is_err()
        );
    }
    for (field, value) in [
        ("schemas", json!(["pg_catalog"])),
        ("schemas", json!(["retail", "retail"])),
        ("host", json!("127.0.0.1")),
        ("host", json!("host.example:5432")),
        ("host", json!("db.example\n")),
        ("port", json!(0)),
        ("port", json!(65536)),
        ("authMode", json!("none")),
        ("password", json!("inline")),
        ("credentialsSecretRef", json!({"name":"connector-private"})),
        ("credentialsSecretRef", Value::Null),
    ] {
        let mut config = spec();
        config[field] = value;
        assert!(provider(config).is_err(), "accepted invalid {field}");
    }
}

#[test]
fn only_postgresql_snapshot_ids_are_interpolated() {
    assert!(snapshot::valid_id("00000003-0000F4FE-1"));
    for id in [
        "",
        "00000003-0000F4FE-1'",
        "a-b-c",
        "00000003-0000F4FE-1-2",
        "00000003-0000F4FE-1; SELECT 1",
        "00000003-0000F4FE-1\n",
    ] {
        assert!(!snapshot::valid_id(id));
    }
}

#[tokio::test]
async fn secret_must_match_the_scope_and_use_one_generation_and_auth_mode() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("first");
    std::fs::create_dir(&dir).unwrap();
    std::os::unix::fs::symlink("first", root.path().join("..data")).unwrap();
    let mut spec = spec();
    spec["authMode"] = json!("password");
    for key in ["role", "port", "host", "database"] {
        std::fs::write(dir.join(key), spec[key].as_str().unwrap_or("5432")).unwrap();
    }
    let mut source = provider(spec).unwrap();
    std::fs::write(dir.join("password"), "fixture").unwrap();
    assert!(auth::credentials(&source.config, root.path()).await.is_ok());
    std::fs::write(dir.join("tls.key"), "conflicting").unwrap();
    assert!(
        auth::credentials(&source.config, root.path())
            .await
            .is_err()
    );
    std::fs::remove_file(dir.join("tls.key")).unwrap();
    source.config.host = "other.example".into();
    assert!(
        auth::credentials(&source.config, root.path())
            .await
            .is_err()
    );
    source.config.host = "reader.db.example.org".into();
    std::fs::remove_file(root.path().join("..data")).unwrap();
    std::os::unix::fs::symlink("../first", root.path().join("..data")).unwrap();
    assert!(
        auth::credentials(&source.config, root.path())
            .await
            .is_err()
    );
}

#[derive(Default)]
struct Count {
    requests: AtomicU64,
    bytes: AtomicU64,
    rows: AtomicU64,
}
impl Meter for Count {
    fn request(&self) -> Result<()> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn payload(&self, bytes: usize, rows: u64) -> Result<()> {
        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        self.rows.fetch_add(rows, Ordering::Relaxed);
        Ok(())
    }
}

fn fixture(root: &std::path::Path, role: &str) -> Postgres {
    let mut config = spec();
    config["role"] = json!(role);
    config["port"] = json!(
        std::fs::read_to_string(root.join(role).join("generation/port"))
            .unwrap()
            .parse::<u16>()
            .unwrap()
    );
    config["database"] = json!("postgres");
    if role != "reader_cert" {
        config["authMode"] = json!("password");
    }
    let mut source = provider(config).unwrap();
    // This disposable server is published only to loopback. Runtime
    // connections normally require a fully qualified hostname.
    source.config.host = "localhost".into();
    source.root = root.join(role);
    source
}

#[tokio::test]
#[ignore = "run scripts/check-postgres.sh to provision an isolated TLS database"]
async fn live_postgres() -> Result<()> {
    let root = PathBuf::from(std::env::var_os("PROKRUST_POSTGRES_FIXTURE").unwrap());
    let meter = Count::default();
    let cert = fixture(&root, "reader_cert");
    let owner = fixture(&root, "reader_pw");
    let second = fixture(&root, "reader_pw");
    for source in [&cert, &owner] {
        source
            .connection(None, &meter)
            .await?
            .probe(&source.config.schemas, &meter)
            .await?;
    }
    let folder = make_selector("v1", &json!({"kind":"schema","schema":"retail"}))?;
    let mut token = vec![];
    let mut listed = vec![];
    loop {
        let page = owner.list(Some(&folder), 2, &token, &meter).await?;
        listed.extend(page.entries.into_iter().map(|e| e.display_name));
        token = page.next_page_token;
        if token.is_empty() {
            break;
        }
    }
    assert!(listed.iter().any(|n| n == "demo"));
    assert!(!listed.iter().any(|n| n == "denied" || n == "secured"));
    let inspect = owner.connection(None, &meter).await?;
    for name in ["complex", "secured", "denied"] {
        assert!(inspect.describe(&table(name), &[], &meter).await.is_err());
    }
    assert!(
        inspect
            .describe(&table("complex"), &["id".into()], &meter)
            .await
            .is_ok()
    );
    assert!(
        inspect
            .describe(&table("demo"), &["unknown".into()], &meter)
            .await
            .is_err()
    );
    drop(inspect);
    let (view, metadata) = owner
        .freeze(table("demo"), &[], None, ("run", "plan"), &meter)
        .await?;
    assert_eq!(metadata.schema().fields.len(), 9);
    assert_eq!(meter.rows.load(Ordering::Relaxed), 0);
    let mut tampered = view.clone();
    tampered.snapshot_descriptor.push(b' ');
    assert!(Frozen::parse(&second, &tampered).is_err());
    assert!(Frozen::parse(&cert, &view).is_err());
    let mut expired = view.clone();
    expired.expires_at = Default::default();
    assert!(Frozen::parse(&owner, &expired).is_err());
    let admin = fixture(&root, "postgres");
    let (mut pg, tls) = auth::credentials(&admin.config, &admin.root).await?;
    pg.options("-cdefault_transaction_read_only=off");
    let (client, connection) = pg.connect(tls).await.unwrap();
    let runner = tokio::spawn(connection);
    client
        .execute("INSERT INTO retail.demo(id) VALUES (3)", &[])
        .await
        .unwrap();
    drop(client);
    runner.await.unwrap().unwrap();
    for _ in 0..2 {
        let frozen = Frozen::parse(&second, &view)?;
        let (session, meta) = frozen.resume(&second, &meter).await?;
        let mut scan = session.read(&frozen.table, meta, &meter).await?;
        let batch = scan.next(&meter).await?.unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert!(scan.next(&meter).await?.is_none());
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1, 2]
        );
        assert!(batch.column(1).is_null(1));
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0),
            946684800123456
        );
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0),
            -1
        );
        assert_eq!(
            batch
                .column(6)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0),
            -12345
        );
        let (data, lineage) = data::logical_pair(&batch, "test", 17)?;
        let read = |bytes: Bytes| {
            ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
        };
        assert_eq!(read(data), batch);
        assert_eq!(
            read(lineage)
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values(),
            &[17, 18]
        );
    }
    owner.leases.release(("run", "plan"))?;
    owner.leases.release(("run", "plan"))?;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        Frozen::parse(&second, &view)?
            .resume(&second, &meter)
            .await
            .is_err()
    );
    for name in ["empty", "oversize"] {
        let table = table(name);
        let session = owner.connection(None, &meter).await?;
        let metadata = session.describe(&table, &[], &meter).await?;
        let mut scan = session.read(&table, metadata, &meter).await?;
        let batch = scan.next(&meter).await;
        if name == "empty" {
            assert!(batch?.is_none())
        } else {
            assert_eq!(batch.unwrap_err().reason(), "SOURCE_ROW_TOO_LARGE")
        }
    }
    if root.join("import.sql").exists() {
        for (name, count) in [
            ("customers", 5852),
            ("products", 4619),
            ("invoices", 36594),
            ("invoice_lines", 766079),
        ] {
            let (view, _) = owner
                .freeze(table(name), &[], None, ("retail", name), &meter)
                .await?;
            let frozen = Frozen::parse(&second, &view)?;
            let (session, meta) = frozen.resume(&second, &meter).await?;
            let mut scan = session.read(&frozen.table, meta, &meter).await?;
            let mut rows = 0;
            while let Some(batch) = scan.next(&meter).await? {
                let (data, _) = data::logical_pair(&batch, name, rows)?;
                std::fs::write(root.join(format!("{name}-{rows}.parquet")), data).unwrap();
                rows += batch.num_rows() as u64;
            }
            assert_eq!(rows, count);
            owner.leases.release(("retail", name))?;
        }
    }
    assert!(meter.requests.load(Ordering::Relaxed) > 0);
    assert!(meter.bytes.load(Ordering::Relaxed) > 0);
    Ok(())
}
