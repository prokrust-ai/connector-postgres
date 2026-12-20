//! One PostgreSQL table per pinned, read-only MVCC snapshot.
mod auth;
mod data;
mod database;
mod snapshot;
#[cfg(test)]
mod tests;

use async_trait::async_trait;
use bytes::Bytes;
use connectrpc::ErrorCode;
use database::Session;
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition,
    Result, SelectorSchemas, SourceDiscovery, make_selector,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use snapshot::{Frozen, Leases};
use std::path::PathBuf;

pub const CAPABILITIES: &[&str] = &[
    "probe",
    "browse",
    "inspect",
    "logical-rows",
    "atomic-source-snapshot",
    "source-byte-budget",
    "source-row-budget",
    "staged-byte-budget",
    "source-request-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    host: String,
    port: u16,
    database: String,
    role: String,
    schemas: Vec<String>,
    auth_mode: AuthMode,
    credentials_secret_ref: SecretRef,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SecretRef {
    name: String,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum AuthMode {
    Password,
    ClientCertificate,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Selection {
    Schema { schema: String },
    Table { schema: String, table: String },
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(deny_unknown_fields)]
struct Table {
    schema: String,
    table: String,
}

impl Table {
    fn sql(&self) -> Result<String> {
        if !identifier(&self.schema) || !identifier(&self.table) {
            return Err(invalid_selection());
        }
        Ok(format!(r#""{}"."{}""#, self.schema, self.table))
    }
}

fn identifier(value: &str) -> bool {
    (1..=63).contains(&value.len())
        && value
            .bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || (i > 0 && b.is_ascii_digit()))
}

pub struct Postgres {
    config: Config,
    root: PathBuf,
    leases: Leases,
}

impl Postgres {
    pub fn new(mut config: Config) -> Result<Self> {
        let validator = SelectorSchemas::new([("config-v1", CONNECTION_SCHEMA)])?;
        let spec = serde_json::to_value(&config).map_err(|_| invalid_config())?;
        let secret = &config.credentials_secret_ref.name;
        if validator
            .validate(&make_selector("config-v1", &spec)?)
            .is_err()
            || config.host.contains(char::is_control)
            || config.database.contains(char::is_control)
            || config.role.contains(char::is_control)
            || secret.contains(char::is_control)
            || secret.starts_with("connector-")
            || secret.starts_with("prokrust-connector-runtime-artifact-")
            || matches!(
                secret.as_str(),
                "prokrust-connector-planner-tls" | "prokrust-connector-executor-tls"
            )
            || config
                .schemas
                .iter()
                .any(|s| !identifier(s) || s.starts_with("pg_") || s == "information_schema")
        {
            return Err(invalid_config());
        }
        config.schemas.sort();
        Ok(Self {
            config,
            root: "/etc/prokrust/connector/source".into(),
            leases: Leases::default(),
        })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn selection(&self, selector: &Selector) -> Result<Selection> {
        let selection: Selection =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selection())?;
        let schema = match &selection {
            Selection::Schema { schema } => schema,
            Selection::Table { schema, table } if identifier(table) => schema,
            _ => return Err(invalid_selection()),
        };
        if !self.config.schemas.contains(schema) {
            return Err(invalid_selection());
        }
        Ok(selection)
    }

    fn table(&self, selector: &Selector) -> Result<Table> {
        let Selection::Table { schema, table } = self.selection(selector)? else {
            return Err(invalid_selection());
        };
        Ok(Table { schema, table })
    }

    fn locator(&self, table: &Table) -> String {
        format!(
            "postgresql://{}:{}/{}/{}/{}",
            self.config.host, self.config.port, self.config.database, table.schema, table.table
        )
    }

    async fn connection(&self, snapshot: Option<&str>, meter: &dyn Meter) -> Result<Session> {
        let (config, tls) = auth::credentials(&self.config, &self.root).await?;
        Session::begin(config, tls, &self.config, snapshot, None, meter).await
    }

    async fn list(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: &[u8],
        meter: &dyn Meter,
    ) -> Result<BrowseSourcesResponse> {
        let after = std::str::from_utf8(cursor).map_err(|_| invalid_selection())?;
        if (!cursor.is_empty() && !identifier(after)) || page_size == 0 {
            return Err(invalid_selection());
        }
        let parent = parent.map(|p| self.selection(p)).transpose()?;
        let entries = match &parent {
            None => self
                .config
                .schemas
                .iter()
                .filter(|s| s.as_str() > after)
                .cloned()
                .collect(),
            Some(Selection::Schema { schema }) => {
                self.connection(None, meter)
                    .await?
                    .list(schema, after, i64::from(page_size) + 1, meter)
                    .await?
            }
            Some(Selection::Table { .. }) => return Ok(BrowseSourcesResponse::default()),
        };
        let mut response = BrowseSourcesResponse::default();
        for name in entries {
            if response.entries.len() == page_size as usize {
                response.next_page_token = response
                    .entries
                    .last()
                    .ok_or_else(invalid_selection)?
                    .display_name
                    .as_bytes()
                    .to_vec();
                break;
            }
            let selector = if let Some(Selection::Schema { schema }) = &parent {
                json!({"kind":"table","schema":schema,"table":name})
            } else {
                json!({"kind":"schema","schema":name})
            };
            response.entries.push(SourceEntry {
                display_name: name,
                selector: make_selector("v1", &selector)?.into(),
                category: if parent.is_some() { "table" } else { "schema" }.into(),
                selectable: parent.is_some(),
                ..Default::default()
            });
        }
        Ok(response)
    }
}

// Charge each database operation and DataRow payload to its SDK invocation.
// The test fixture uses the same interface against a disposable server.
trait Meter: Send + Sync {
    fn request(&self) -> Result<()>;
    fn payload(&self, bytes: usize, rows: u64) -> Result<()>;
}
impl Meter for AttemptContext {
    fn request(&self) -> Result<()> {
        self.source_request()
    }
    fn payload(&self, bytes: usize, rows: u64) -> Result<()> {
        self.source_bytes(bytes as u64)?;
        self.source_rows(rows)
    }
}

#[async_trait]
impl SourceDiscovery for Postgres {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        context.source_rows(0)?;
        let session = self.connection(None, context).await?;
        session.probe(&self.config.schemas, context).await?;
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        context.source_rows(0)?;
        self.list(parent, page_size, &cursor, context).await
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        context.source_rows(0)?;
        let table = self.table(selector)?;
        let session = self.connection(None, context).await?;
        let metadata = session.describe(&table, &[], context).await?;
        Ok(InspectSourceResponse {
            schema: metadata.schema().into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                basis: "postgres-pg-class".into(),
                estimated_rows: metadata.estimated_rows,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    }
}

#[async_trait]
impl PartitionedSource for Postgres {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        context.source_rows(0)?;
        let options = &input.planning_options;
        if !options
            .accepted_consistency
            .contains(&Consistency::AtomicSourceSnapshot.into())
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "PostgreSQL requires an atomic snapshot",
            ));
        }
        let table = self.table(&input.selector)?;
        let fields = &options.projected_source_fields;
        let (view, metadata) = self
            .freeze(
                table,
                fields,
                options.required_source_view.as_option(),
                (&input.run_uid, &input.planning_attempt_id),
                context,
            )
            .await?;
        partitions
            .append(
                sha256_hex(&view.snapshot_descriptor).into_bytes(),
                None,
                metadata.estimated_rows,
            )
            .await?;
        Ok(PlanDefinition {
            source_view: view,
            schema: Some(metadata.schema()),
            output_kind: OutputKind::LogicalRows,
            max_parallelism: 1,
            projected_source_fields: fields.clone(),
            release_descriptor: Bytes::new(),
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        context.source_rows(0)?;
        let view = &plan.source_view;
        let frozen = Frozen::parse(self, view)?;
        let digest = sha256_hex(&view.snapshot_descriptor);
        if partition.ordinal != 0
            || plan.partition_count != 1
            || partition.read_descriptor != digest.as_bytes()
            || plan.projected_source_fields != frozen.projection
        {
            return Err(changed());
        }
        let (session, metadata) = frozen.resume(self, context).await?;
        if plan.schema.as_option() != Some(&metadata.schema()) {
            return Err(changed());
        }
        let source = SourceObject {
            source_id: sha256_hex(&canonical(&(&view.source_identity, &digest))?),
            original_locator: self.locator(&frozen.table),
            version: digest,
            ..Default::default()
        };
        let mut scan = session.read(&frozen.table, metadata, context).await?;
        let mut offset = 0;
        while let Some(batch) = scan.next(context).await? {
            context.check()?;
            let count = batch.num_rows() as u64;
            let (data, lineage) = data::logical_pair(&batch, &source.source_id, offset)?;
            output
                .logical(
                    data,
                    lineage,
                    SourceInventory {
                        sources: vec![source.clone()],
                        ..Default::default()
                    },
                    count,
                )
                .await?;
            offset = offset.checked_add(count).ok_or_else(changed)?;
        }
        Ok(())
    }

    async fn release(&self, input: &ExecutionInput, _plan: Option<&ScanPlan>) -> Result<()> {
        self.leases
            .release((&input.run_uid, &input.planning_attempt_id))
    }
}

fn canonical(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|_| changed())?;
    if bytes.len() > 65536 {
        return Err(Failure::invalid(
            "SOURCE_SNAPSHOT_LIMIT",
            "PostgreSQL snapshot metadata is too large",
        ));
    }
    Ok(bytes)
}

fn invalid_config() -> Failure {
    Failure::invalid(
        "SOURCE_CONFIG_INVALID",
        "invalid PostgreSQL connection configuration",
    )
}
fn invalid_selection() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "expected a PostgreSQL source within the admitted schema scope",
    )
}
fn changed() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CHANGED",
        "PostgreSQL snapshot expired or the pinned source changed",
    )
}
