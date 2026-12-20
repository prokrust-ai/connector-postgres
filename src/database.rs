use std::pin::Pin;
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use connectrpc::ErrorCode;
use futures_util::TryStreamExt;
use prokrust_connector_sdk::{Failure, Result};
use tokio::task::JoinHandle;
use tokio_postgres::types::{FromSqlOwned, ToSql, Type};
use tokio_postgres::{Client, Row, RowStream};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::data::{Column, Metadata};
use crate::{Config, Meter, Table, changed, identifier};

pub(crate) struct Session {
    client: Client,
    driver: JoinHandle<()>,
    pub fingerprint: String,
    locked: Option<Table>,
}

// Closing the socket rolls back the read-only transaction, even on timeout
// or cancellation. Never return a connection to a pool with an open snapshot.
impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

fn error(err: tokio_postgres::Error) -> Failure {
    // Server details can contain row values, query text or credentials.
    match err.code().map(|code| code.code()) {
        Some("28P01" | "28000" | "42501") => Failure::new(
            ErrorCode::PermissionDenied,
            "SOURCE_ACCESS_DENIED",
            "PostgreSQL authentication or read access denied",
        ),
        Some("42P01" | "3F000" | "42703" | "3D000") => changed(),
        Some("57014" | "55P03") => {
            Failure::unavailable("SOURCE_TIMEOUT", "PostgreSQL statement timed out")
        }
        Some("53300" | "57P01" | "57P02" | "57P03" | "40001") | None => Failure::unavailable(
            "SOURCE_UNAVAILABLE",
            "PostgreSQL TLS connection or request failed",
        ),
        _ => Failure::new(
            ErrorCode::FailedPrecondition,
            "SOURCE_QUERY_FAILED",
            "PostgreSQL rejected the read or returned an unsupported value",
        ),
    }
}

pub fn get<T: FromSqlOwned>(row: &Row, index: usize) -> Result<T> {
    row.try_get(index)
        .map_err(|_| Failure::corrupted("unexpected PostgreSQL field encoding"))
}

const RELATION: &str = r#"
    FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n ON n.oid=c.relnamespace
    WHERE n.nspname::text=$1
      AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity
      AND NOT c.relispartition
      AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits WHERE inhparent=c.oid OR inhrelid=c.oid)
      AND has_schema_privilege(n.oid,'USAGE') AND has_table_privilege(c.oid,'SELECT')
"#;

impl Session {
    pub async fn begin(
        config: tokio_postgres::Config,
        tls: MakeRustlsConnect,
        source: &Config,
        snapshot: Option<&str>,
        lock_first: Option<&Table>,
        meter: &dyn Meter,
    ) -> Result<Self> {
        if snapshot.is_some_and(|s| !crate::snapshot::valid_id(s)) {
            return Err(changed());
        }
        meter.request()?;
        let (client, connection) =
            tokio::time::timeout(Duration::from_secs(15), config.connect(tls))
                .await
                .map_err(|_| {
                    Failure::unavailable("SOURCE_TIMEOUT", "PostgreSQL connection timed out")
                })?
                .map_err(error)?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut session = Session {
            client,
            driver,
            fingerprint: String::new(),
            locked: lock_first.cloned(),
        };
        session
            .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", meter)
            .await?;
        // PostgreSQL requires this command before the first query. It does
        // not accept a parameter placeholder here. Only parse its exact ID.
        if let Some(id) = snapshot {
            meter.request()?;
            session
                .client
                .batch_execute(&format!("SET TRANSACTION SNAPSHOT '{id}'"))
                .await
                .map_err(|err| {
                    if err.code().is_some() {
                        changed()
                    } else {
                        error(err)
                    }
                })?;
        }
        if let Some(table) = lock_first {
            session.lock(table, meter).await?;
        }
        let row = session.one(
            "SELECT current_database()::text, current_user::text, current_setting('transaction_read_only'), \
             current_setting('transaction_isolation'), \
             encode(sha256(convert_to(pg_current_snapshot()::text || ':' || pg_postmaster_start_time()::text, 'UTF8')), 'hex'), current_setting('server_version_num')::integer",
            &[], meter,
        ).await?;
        if get::<i32>(&row, 5)? < 140000 {
            return Err(Failure::invalid(
                "SOURCE_VERSION_UNSUPPORTED",
                "PostgreSQL 14 or later required",
            ));
        }
        if get::<String>(&row, 0)? != source.database
            || get::<String>(&row, 1)? != source.role
            || get::<String>(&row, 2)? != "on"
            || get::<String>(&row, 3)? != "repeatable read"
        {
            return Err(Failure::new(
                ErrorCode::FailedPrecondition,
                "SOURCE_IDENTITY_MISMATCH",
                "PostgreSQL database, role or transaction settings differ from the connection",
            ));
        }
        session.fingerprint = get(&row, 4)?;
        Ok(session)
    }

    async fn execute(&self, sql: &str, meter: &dyn Meter) -> Result<()> {
        meter.request()?;
        self.client.batch_execute(sql).await.map_err(error)
    }

    async fn one(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
        meter: &dyn Meter,
    ) -> Result<Row> {
        meter.request()?;
        let row = self
            .client
            .query_typed_one(sql, params)
            .await
            .map_err(error)?;
        meter.payload(row.raw_size_bytes(), 0)?;
        Ok(row)
    }

    pub async fn export(&self, meter: &dyn Meter) -> Result<String> {
        let row = self.one("SELECT pg_export_snapshot()", &[], meter).await?;
        let id: String = get(&row, 0)?;
        if !crate::snapshot::valid_id(&id) {
            return Err(changed());
        }
        Ok(id)
    }

    pub async fn probe(&self, schemas: &[String], meter: &dyn Meter) -> Result<()> {
        let row = self.one("SELECT count(*) FROM pg_namespace WHERE nspname::text=ANY($1) AND has_schema_privilege(oid,'USAGE')",
            &[(&schemas, Type::TEXT_ARRAY)], meter).await?;
        if get::<i64>(&row, 0)? != schemas.len() as i64 {
            return Err(Failure::new(
                ErrorCode::PermissionDenied,
                "SOURCE_ACCESS_DENIED",
                "PostgreSQL schema is missing or inaccessible",
            ));
        }
        self.export(meter).await?;
        Ok(())
    }

    pub async fn list(
        &self,
        schema: &str,
        after: &str,
        limit: i64,
        meter: &dyn Meter,
    ) -> Result<Vec<String>> {
        let sql = format!(
            "SELECT c.relname::text {RELATION} \
                AND c.relname::text COLLATE \"C\" > $2 AND c.relname::text COLLATE \"C\" ~ '^[A-Za-z_][A-Za-z0-9_]*$' \
                ORDER BY c.relname::text COLLATE \"C\" LIMIT $3"
        );
        meter.request()?;
        let rows = self
            .client
            .query_typed(
                &sql,
                &[
                    (&schema, Type::TEXT),
                    (&after, Type::TEXT),
                    (&limit, Type::INT8),
                ],
            )
            .await
            .map_err(error)?;
        rows.iter()
            .map(|row| {
                meter.payload(row.raw_size_bytes(), 0)?;
                let name: String = get(row, 0)?;
                if !identifier(&name) {
                    return Err(changed());
                }
                Ok(name)
            })
            .collect()
    }

    async fn lock(&self, table: &Table, meter: &dyn Meter) -> Result<()> {
        // Freeze the physical table while exporting and consuming its snapshot.
        // AccessShare still permits normal writes. ONLY excludes inherited rows.
        self.execute(
            &format!("LOCK TABLE ONLY {} IN ACCESS SHARE MODE", table.sql()?),
            meter,
        )
        .await
    }

    pub async fn describe(
        &self,
        table: &Table,
        projection: &[String],
        meter: &dyn Meter,
    ) -> Result<Metadata> {
        if self.locked.as_ref() != Some(table) {
            self.lock(table, meter).await?;
        }
        let sql = format!(
            "SELECT c.oid, c.relfilenode, c.reltuples::bigint {RELATION} AND c.relname::text=$2"
        );
        meter.request()?;
        let Some(row) = self
            .client
            .query_typed_opt(
                &sql,
                &[(&table.schema, Type::TEXT), (&table.table, Type::TEXT)],
            )
            .await
            .map_err(error)?
        else {
            return Err(Failure::new(
                ErrorCode::FailedPrecondition,
                "SOURCE_TABLE_UNAVAILABLE",
                "Expected a readable, permanent, non-inherited PostgreSQL table without row security",
            ));
        };
        meter.payload(row.raw_size_bytes(), 0)?;
        let oid: u32 = get(&row, 0)?;
        let node: u32 = get(&row, 1)?;
        let estimated_rows = u64::try_from(get::<i64>(&row, 2)?).ok();
        meter.request()?;
        let rows = self.client.query_typed("SELECT attname::text, atttypid, atttypmod, attnotnull, attgenerated::text \
            FROM pg_catalog.pg_attribute WHERE attrelid=$1 AND attnum>0 AND NOT attisdropped ORDER BY attnum LIMIT 1601", &[(&oid, Type::OID)])
            .await.map_err(error)?;
        let mut columns = vec![];
        for row in rows {
            meter.payload(row.raw_size_bytes(), 0)?;
            let name: String = get(&row, 0)?;
            if !projection.is_empty() && !projection.contains(&name) {
                continue;
            }
            if !identifier(&name) || get::<String>(&row, 4)? == "v" || columns.len() >= 128 {
                return Err(Failure::invalid(
                    "SOURCE_SCHEMA_UNSUPPORTED",
                    "PostgreSQL requires up to 128 non-virtual fields with simple identifiers",
                ));
            }
            columns.push(Column::new(
                name,
                get(&row, 1)?,
                get(&row, 2)?,
                !get::<bool>(&row, 3)?,
            )?);
        }
        if columns.is_empty()
            || (!projection.is_empty()
                && (columns.len() != projection.len()
                    || projection.windows(2).any(|p| p[0] >= p[1])))
        {
            return Err(Failure::invalid(
                "SOURCE_PROJECTION_INVALID",
                "Select distinct existing PostgreSQL fields in sorted order",
            ));
        }
        Ok(Metadata {
            oid,
            node,
            estimated_rows,
            columns,
        })
    }

    pub async fn read(self, table: &Table, metadata: Metadata, meter: &dyn Meter) -> Result<Scan> {
        let sql = metadata.sql(table)?;
        meter.request()?;
        let rows = self
            .client
            .query_typed_raw(&sql, std::iter::empty::<(&str, Type)>())
            .await
            .map_err(error)?;
        Ok(Scan {
            _session: self,
            metadata,
            rows: Box::pin(rows),
            count: 0,
            done: false,
        })
    }
}

pub(crate) struct Scan {
    _session: Session,
    metadata: Metadata,
    rows: Pin<Box<RowStream>>,
    count: u64,
    done: bool,
}

impl Scan {
    pub async fn next(&mut self, meter: &dyn Meter) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        let mut rows = vec![];
        let mut bytes = 0;
        while rows.len() < 4096 && bytes < 2 * 1024 * 1024 {
            let Some(row) = self.rows.try_next().await.map_err(error)? else {
                self.done = true;
                if self.rows.rows_affected() != Some(self.count) {
                    return Err(changed());
                }
                break;
            };
            bytes += row.raw_size_bytes();
            meter.payload(row.raw_size_bytes(), 1)?;
            if !get::<bool>(&row, 0)? {
                return Err(Failure::invalid(
                    "SOURCE_ROW_TOO_LARGE",
                    "PostgreSQL variable-width fields exceed one MiB per row",
                ));
            }
            self.count = self.count.checked_add(1).ok_or_else(changed)?;
            rows.push(row);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        self.metadata.batch(&rows).map(Some)
    }
}
