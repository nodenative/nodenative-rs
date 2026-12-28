//! The TLS of an https listener: its certificate, and the authorities of the clients' certificates. And the TLS of a
//! client, the plugin OAuth when it reads the keys of its issuer.

use std::path::Path;
use std::sync::Arc;

use nodenative_config::{ConfigError, Value};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

/// The files of a listener, each with its value for errors
pub(crate) struct TlsFiles<'a> {
    pub cert: &'a Value,
    pub key: &'a Value,
    /// The authorities of the clients' certificates, and whether a client needs one
    pub client_ca: Option<(&'a Value, bool)>,
}

/// The config of rustls of a listener: for https HTTP/2 or HTTP/1.1, chosen by ALPN; for h3 HTTP/3, whose QUIC uses
/// TLS 1.3
pub(crate) fn server_config(files: &TlsFiles<'_>, h3: bool) -> Result<Arc<ServerConfig>, ConfigError> {
    let chain = certificates(files.cert)?;
    let key = file(files.key, |path| PrivateKeyDer::from_pem_file(path).map_err(|e| e.to_string()))?;
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| files.cert.error(format!("TLS: {e}")))?;
    let builder = match files.client_ca {
        Some((ca, required)) => {
            let mut roots = RootCertStore::empty();
            for certificate in certificates(ca)? {
                roots.add(certificate).map_err(|e| ca.error(format!("clientCa: {e}")))?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider());
            let verifier = if required { verifier } else { verifier.allow_unauthenticated() };
            builder
                .with_client_cert_verifier(verifier.build().map_err(|e| ca.error(format!("clientCa: {e}")))?)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config =
        builder.with_single_cert(chain, key).map_err(|e| files.cert.error(format!("cert and key: {e}")))?;
    config.alpn_protocols = match h3 {
        true => vec![b"h3".to_vec()],
        false => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
    };
    Ok(Arc::new(config))
}

/// The config of rustls of a client of HTTP/1.1: the authorities of `ca` (a PEM file, its key in the errors), else
/// those of the system (an error at `at` when there are none)
pub(crate) fn client_config(
    ca: Option<&Value>,
    at: &Value,
    key: &str,
) -> Result<Arc<ClientConfig>, ConfigError> {
    let mut roots = RootCertStore::empty();
    match ca {
        Some(ca) => {
            for certificate in certificates(ca)? {
                roots.add(certificate).map_err(|e| ca.error(format!("{key}: {e}")))?;
            }
        }
        None => {
            let found = rustls_native_certs::load_native_certs();
            if roots.add_parsable_certificates(found.certs).0 == 0 {
                let why = found.errors.first().map_or_else(|| "none found".into(), ToString::to_string);
                return Err(at.error(format!("the authorities of the system: {why}")));
            }
        }
    }
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| at.error(format!("TLS: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// The cryptography of rustls: aws-lc-rs, named rather than the process default, which another crate may choose
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Reads the file a value names, relative to its config file: an error names the file and why
fn file<T>(value: &Value, read: impl FnOnce(&Path) -> Result<T, String>) -> Result<T, ConfigError> {
    let path = value.path()?;
    read(&path).map_err(|reason| value.error(format!("{}: {reason}", path.display())))
}

/// The certificates of a PEM file, at least one
fn certificates(value: &Value) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    file(value, |path| {
        let chain = CertificateDer::pem_file_iter(path)
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        if chain.is_empty() {
            return Err("no certificate in it".into());
        }
        Ok(chain)
    })
}
