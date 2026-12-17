//! TLS from the first byte, with ALPN `sprig/1`.

use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::TcpStream;

use crate::config::{Config, Tls};
use crate::connection::Io;
use crate::error::{Error, Result};

/// The protocol's ALPN name.
pub const ALPN: &[u8] = b"sprig/1";

fn read(p: &Path) -> Result<Vec<u8>> {
    std::fs::read(p).map_err(|e| Error::Config(format!("{}: {e}", p.display())))
}

fn client_config(tls: &Tls) -> Result<rustls::ClientConfig> {
    let Tls::Required {
        ca_file,
        client_cert,
        ..
    } = tls
    else {
        return Err(Error::Config("TLS is off".into()));
    };
    let mut roots = rustls::RootCertStore::empty();
    for c in rustls_native_certs::load_native_certs().certs {
        let _ = roots.add(c);
    }
    if let Some(p) = ca_file {
        let pem = read(p)?;
        for c in CertificateDer::pem_slice_iter(&pem) {
            let c = c.map_err(|e| Error::Config(format!("{}: {e}", p.display())))?;
            roots
                .add(c)
                .map_err(|e| Error::Config(format!("{}: {e}", p.display())))?;
        }
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Tls(e.to_string()))?
        .with_root_certificates(roots);
    let mut cfg = match client_cert {
        Some((cert, key)) => {
            let pem = read(cert)?;
            let chain = CertificateDer::pem_slice_iter(&pem)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| Error::Config(format!("{}: {e}", cert.display())))?;
            let key = PrivateKeyDer::from_pem_slice(&read(key)?)
                .map_err(|e| Error::Config(format!("{}: {e}", key.display())))?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| Error::Tls(e.to_string()))?
        }
        None => builder.with_no_client_auth(),
    };
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    Ok(cfg)
}

/// TLS over `tcp` to the listener at `addr`, one of `cfg`'s.
pub(crate) async fn connect(cfg: &Config, addr: &str, tcp: TcpStream) -> Result<Box<dyn Io>> {
    let name = match &cfg.tls {
        Tls::Required {
            server_name: Some(n),
            ..
        } => n.clone(),
        _ => crate::config::host_of(addr).to_owned(),
    };
    let name =
        ServerName::try_from(name).map_err(|e| Error::Config(format!("server name: {e}")))?;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config(&cfg.tls)?));
    let s = connector
        .connect(name, tcp)
        .await
        .map_err(|e| Error::Tls(e.to_string()))?;
    Ok(Box::new(s))
}
