//! Load exactly one Kubernetes Secret generation for each new TLS connection.
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use connectrpc::ErrorCode;
use prokrust_connector_sdk::{Failure, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use rustls::{ClientConfig, RootCertStore};
use tokio::fs;
use tokio::io::AsyncReadExt;
use tokio_postgres::config::SslMode;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{AuthMode, Config};

async fn generation(root: &Path) -> Result<PathBuf> {
    let link = fs::read_link(root.join("..data"))
        .await
        .map_err(|_| invalid())?;
    let mut parts = link.components();
    if !matches!(parts.next(), Some(Component::Normal(name)) if name == link.as_os_str())
        || parts.next().is_some()
    {
        return Err(invalid());
    }
    let path = root.join(link);
    if !fs::symlink_metadata(&path)
        .await
        .map_err(|_| invalid())?
        .is_dir()
    {
        return Err(invalid());
    }
    Ok(path)
}

async fn field(dir: &Path, name: &str, limit: usize) -> Result<Option<String>> {
    let path = dir.join(name);
    match fs::symlink_metadata(&path).await {
        Ok(meta) if meta.is_file() && meta.len() <= (limit + 2) as u64 => {}
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        _ => return Err(invalid()),
    }
    let mut raw = String::new();
    fs::File::open(path)
        .await
        .map_err(|_| invalid())?
        .take((limit + 3) as u64)
        .read_to_string(&mut raw)
        .await
        .map_err(|_| invalid())?;
    if raw.ends_with('\n') {
        raw.pop();
        if raw.ends_with('\r') {
            raw.pop();
        }
    }
    if raw.is_empty() || raw.len() > limit || raw.contains('\0') {
        return Err(invalid());
    }
    Ok(Some(raw))
}

fn certificates(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let items = CertificateDer::pem_slice_iter(bytes)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    if items.is_empty() {
        return Err(invalid());
    }
    Ok(items)
}

pub(crate) async fn credentials(
    config: &Config,
    root: &Path,
) -> Result<(tokio_postgres::Config, MakeRustlsConnect)> {
    let dir = generation(root).await?;
    for (name, expected) in [
        ("host", config.host.as_str()),
        ("port", &config.port.to_string()),
        ("database", config.database.as_str()),
        ("role", config.role.as_str()),
    ] {
        if field(&dir, name, 253).await?.as_deref() != Some(expected) {
            return Err(invalid());
        }
    }
    let mut roots = RootCertStore::empty();
    if let Some(ca) = field(&dir, "ca.crt", 65536).await? {
        for cert in certificates(ca.as_bytes())? {
            roots.add(cert).map_err(|_| invalid())?;
        }
    } else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    if roots.is_empty() {
        return Err(invalid());
    }
    let tls =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|_| invalid())?
            .with_root_certificates(roots);
    let mut pg = tokio_postgres::Config::new();
    pg.host(&config.host).port(config.port).dbname(&config.database).user(&config.role)
        .ssl_mode(SslMode::Require).connect_timeout(Duration::from_secs(10))
        .application_name("prokrust-postgres")
        .options("-csearch_path=pg_catalog -cdefault_transaction_read_only=on -cstatement_timeout=120000 -clock_timeout=5000 -cidle_in_transaction_session_timeout=310000 -cTimeZone=UTC");
    let password = field(&dir, "password", 16384).await?;
    let cert = field(&dir, "tls.crt", 65536).await?;
    let key = field(&dir, "tls.key", 16384).await?;
    let client = match (config.auth_mode, password, cert, key) {
        (AuthMode::Password, Some(password), None, None) => {
            pg.password(password);
            tls.with_no_client_auth()
        }
        (AuthMode::ClientCertificate, None, Some(cert), Some(key)) => {
            let chain = certificates(cert.as_bytes())?;
            let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).map_err(|_| invalid())?;
            tls.with_client_auth_cert(chain, key)
                .map_err(|_| invalid())?
        }
        _ => return Err(invalid()),
    };
    if generation(root).await? != dir {
        return Err(invalid());
    }
    Ok((pg, MakeRustlsConnect::new(client)))
}

fn invalid() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CREDENTIALS_UNAVAILABLE",
        "PostgreSQL Secret is missing, invalid or bound to a different connection",
    )
}
