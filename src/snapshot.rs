//! The exporting transaction owns the snapshot. Other runtime replicas use
//! PostgreSQL's native snapshot import, never a fresh SELECT on a lost plan.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prokrust_connector_sdk::now;

use super::*;

const LIFETIME: i64 = 300;
const MAX_LEASES: usize = 16;
type Attempt<'a> = (&'a str, &'a str);
type Owners = HashMap<(String, String), (String, Session)>;

#[derive(Default)]
pub(crate) struct Leases(Arc<Mutex<Owners>>);

impl Leases {
    fn retain(&self, attempt: Attempt<'_>, id: String, session: Session) -> Result<()> {
        let key = (attempt.0.to_owned(), attempt.1.to_owned());
        let mut owners = self.0.lock().map_err(|_| changed())?;
        if owners.len() >= MAX_LEASES || owners.contains_key(&key) {
            return Err(Failure::unavailable(
                "RUNTIME_OVERLOADED",
                "PostgreSQL snapshot lease unavailable for this planning attempt",
            ));
        }
        owners.insert(key.clone(), (id.clone(), session));
        // A release may reach a different replica, or the plan may be
        // abandoned. PostgreSQL independently expires an idle owner at 310s.
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(LIFETIME as u64)).await;
            if let Some(owners) = weak.upgrade()
                && let Ok(mut owners) = owners.lock()
                && owners.get(&key).is_some_and(|pair| pair.0 == id)
            {
                owners.remove(&key);
            }
        });
        Ok(())
    }

    pub fn release(&self, attempt: Attempt<'_>) -> Result<()> {
        self.0
            .lock()
            .map_err(|_| changed())?
            .remove(&(attempt.0.to_owned(), attempt.1.to_owned()));
        Ok(())
    }
}

pub(crate) fn valid_id(id: &str) -> bool {
    let mut parts = id.split('-');
    let hex = |s: &str| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit());
    parts.next().is_some_and(hex)
        && parts.next().is_some_and(hex)
        && parts
            .next()
            .is_some_and(|s| (1..=10).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()))
        && parts.next().is_none()
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Frozen {
    version: u32,
    pub table: Table,
    pub projection: Vec<String>,
    snapshot: String,
    fingerprint: String,
    metadata_hash: String,
    expiry: i64,
}

impl Frozen {
    fn identity(&self, source: &Postgres) -> Result<String> {
        let locator = source.locator(&self.table);
        let digest = sha256_hex(&canonical(&(
            &source.config,
            &self.table,
            &self.metadata_hash,
        ))?);
        Ok(format!("{locator}#source={digest}"))
    }

    pub fn parse(source: &Postgres, view: &SourceView) -> Result<Self> {
        if view.snapshot_descriptor.len() > 65536 {
            return Err(changed());
        }
        let frozen: Self =
            serde_json::from_slice(&view.snapshot_descriptor).map_err(|_| changed())?;
        if frozen.version != 1
            || frozen.expiry <= now().seconds
            || view.consistency.as_known() != Some(Consistency::AtomicSourceSnapshot)
            || view
                .expires_at
                .as_option()
                .is_none_or(|t| t.seconds != frozen.expiry || t.nanos != 0)
            || !valid_id(&frozen.snapshot)
            || !source.config.schemas.contains(&frozen.table.schema)
            || !identifier(&frozen.table.table)
            || frozen.identity(source)? != view.source_identity
            || canonical(&frozen)? != view.snapshot_descriptor
        {
            return Err(changed());
        }
        Ok(frozen)
    }

    pub async fn resume(
        &self,
        source: &Postgres,
        meter: &dyn Meter,
    ) -> Result<(Session, data::Metadata)> {
        let session = source.connection(Some(&self.snapshot), meter).await?;
        if session.fingerprint != self.fingerprint {
            return Err(changed());
        }
        let metadata = session
            .describe(&self.table, &self.projection, meter)
            .await?;
        if metadata.digest()? != self.metadata_hash {
            return Err(changed());
        }
        Ok((session, metadata))
    }
}

impl Postgres {
    pub(crate) async fn freeze(
        &self,
        table: Table,
        projected: &[String],
        required: Option<&SourceView>,
        attempt: Attempt<'_>,
        meter: &dyn Meter,
    ) -> Result<(SourceView, data::Metadata)> {
        if let Some(view) = required {
            let frozen = Frozen::parse(self, view)?;
            if frozen.table != table || frozen.projection != projected {
                return Err(changed());
            }
            let (_, metadata) = frozen.resume(self, meter).await?;
            return Ok((view.clone(), metadata));
        }
        // Acquire ACCESS SHARE before resolving the MVCC snapshot. TRUNCATE
        // must not race between snapshot creation and the first table lock.
        let (config, tls) = auth::credentials(&self.config, &self.root).await?;
        let session = Session::begin(config, tls, &self.config, None, Some(&table), meter).await?;
        let metadata = session.describe(&table, projected, meter).await?;
        let snapshot = session.export(meter).await?;
        let resolved = now();
        let mut expires = resolved.clone();
        expires.seconds += LIFETIME;
        expires.nanos = 0;
        let frozen = Frozen {
            version: 1,
            table,
            projection: projected.to_vec(),
            snapshot,
            fingerprint: session.fingerprint.clone(),
            metadata_hash: metadata.digest()?,
            expiry: expires.seconds,
        };
        let view = SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity: frozen.identity(self)?,
            snapshot_descriptor: canonical(&frozen)?,
            resolved_at: resolved.into(),
            expires_at: expires.into(),
            ..Default::default()
        };
        self.leases.retain(attempt, frozen.snapshot, session)?;
        Ok((view, metadata))
    }
}
