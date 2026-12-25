//! TLS on the TCP nodes: the `tls` params, and the configs of rustls they make. The same params and checks as the C++
//! nodenative (`src/engine/NetTls.cpp`).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nodenative_config::{ConfigError, Kind, Value};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

/// The protocol the handshake agrees on (ALPN): a peer that offers others only is refused
pub(crate) const PROTOCOL: &[u8] = b"nn-engine";

/// The TLS of a subscriber: its config, and the name the publisher's certificate must have
#[derive(Clone, Debug)]
pub(crate) struct ClientTls {
    pub config: Arc<ClientConfig>,
    pub server_name: ServerName<'static>,
}

/// `tls` of a publisher, or its `quic` (`name`): `{cert, key, clientCa}`. With `clientCa`, a subscriber needs a
/// certificate that one of these authorities signed. A file that can't be used is an error at its key.
pub(crate) fn server_config(tls: &Value, name: &str) -> Result<Arc<ServerConfig>, ConfigError> {
    let expected = format!("{name} of a publisher: {{cert, key, clientCa}}");
    let files = Files::read(tls, name, &["cert", "key", "clientCa"], &expected)?;
    let (Some(cert), Some(key)) = (files.get("cert"), files.get("key")) else {
        return Err(tls.error(format!("{name} needs cert and key")));
    };
    let chain = certificates(cert)?;
    let key = private_key(key)?;
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| tls.error(format!("{name}: {e}")))?;
    let builder = match files.get("clientCa") {
        Some(ca) => {
            let roots = Arc::new(roots(ca)?);
            let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider())
                .build()
                .map_err(|e| ca.value.error(format!("clientCa: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config =
        builder.with_single_cert(chain, key).map_err(|e| cert.value.error(format!("cert and key: {e}")))?;
    config.alpn_protocols = vec![PROTOCOL.to_vec()];
    Ok(Arc::new(config))
}

/// `tls` of a subscriber, or its `quic` (`key`): `true` (the system's authorities), or `{ca, cert, key, serverName}`:
/// the authorities of the publisher's certificate, the subscriber's own certificate for a publisher with `clientCa`,
/// and the name the publisher's certificate must have (`host`, of its address, by default). `None` for `false`.
pub(crate) fn client_config(tls: &Value, host: &str, key: &str) -> Result<Option<ClientTls>, ConfigError> {
    let expected = format!("{key} of a subscriber: true, or {{ca, cert, key, serverName}}");
    let (roots, own, name) = match &tls.kind {
        Kind::Bool(false) => return Ok(None),
        Kind::Bool(true) => (system_roots(tls, key)?, None, host.to_string()),
        Kind::Map(_) => {
            let files = Files::read(tls, key, &["ca", "cert", "key", "serverName"], &expected)?;
            let roots = match files.get("ca") {
                Some(ca) => roots(ca)?,
                None => system_roots(tls, key)?,
            };
            let own = match (files.get("cert"), files.get("key")) {
                (Some(cert), Some(key)) => Some((certificates(cert)?, private_key(key)?)),
                (None, None) => None,
                _ => return Err(tls.error(format!("{key} needs both cert and key, or neither"))),
            };
            let name = files.text("serverName").map_or_else(|| host.to_string(), str::to_string);
            (roots, own, name)
        }
        _ => return Err(tls.error(expected)),
    };
    let server_name = ServerName::try_from(name.clone())
        .map_err(|_| tls.error(format!("{key}: {name} is neither a host name nor an IP address")))?;
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| tls.error(format!("{key}: {e}")))?
        .with_root_certificates(roots);
    let mut config = match own {
        Some((chain, key)) => {
            builder.with_client_auth_cert(chain, key).map_err(|e| tls.error(format!("cert and key: {e}")))?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![PROTOCOL.to_vec()];
    Ok(Some(ClientTls { config: Arc::new(config), server_name }))
}

/// The host of `host:port`, `[v6]:port` too: the name a publisher's certificate must have by default
pub(crate) fn host_of(address: &str) -> &str {
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
    host.strip_prefix('[').and_then(|host| host.strip_suffix(']')).unwrap_or(host)
}

/// The cryptography of rustls: aws-lc-rs, named rather than the process default, which another crate may choose
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A file of the params: its value, for errors, and its path, relative to the config file it is in
struct File<'a> {
    value: &'a Value,
    path: PathBuf,
}

/// The keys of a `tls` map, each checked
struct Files<'a> {
    entries: Vec<(&'a str, File<'a>)>,
    texts: Vec<(&'a str, String)>,
}

impl<'a> Files<'a> {
    /// Refuses another kind than a map, keys other than `keys`, and values that aren't text. `serverName` is a text,
    /// the others files.
    fn read(tls: &'a Value, name: &str, keys: &[&str], expected: &str) -> Result<Self, ConfigError> {
        let Kind::Map(entries) = &tls.kind else { return Err(tls.error(expected)) };
        let mut files = Self { entries: Vec::new(), texts: Vec::new() };
        for entry in entries {
            if !keys.contains(&entry.key.as_str()) {
                let message = format!("unknown key {} in {name}: {}", entry.key, keys.join(", "));
                return Err(entry.value.error(message));
            }
            let text: String = entry.value.to()?;
            if entry.key == "serverName" {
                files.texts.push((&entry.key, text));
            } else {
                let path = match entry.value.location.as_ref() {
                    Some(location) => {
                        Path::new(&*location.file).parent().unwrap_or(Path::new("")).join(&text)
                    }
                    None => PathBuf::from(&text),
                };
                files.entries.push((&entry.key, File { value: &entry.value, path }));
            }
        }
        Ok(files)
    }

    fn get(&self, key: &str) -> Option<&File<'a>> {
        self.entries.iter().find(|(name, _)| *name == key).map(|(_, file)| file)
    }

    fn text(&self, key: &str) -> Option<&str> {
        self.texts.iter().find(|(name, _)| *name == key).map(|(_, text)| text.as_str())
    }
}

/// The certificates of a PEM file, at least one
fn certificates(file: &File<'_>) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    let error = |reason: String| file.value.error(format!("{}: {reason}", file.path.display()));
    let chain = CertificateDer::pem_file_iter(&file.path)
        .map_err(|e| error(e.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| error(e.to_string()))?;
    if chain.is_empty() {
        return Err(error("no certificate in it".into()));
    }
    Ok(chain)
}

/// The private key of a PEM file
fn private_key(file: &File<'_>) -> Result<PrivateKeyDer<'static>, ConfigError> {
    PrivateKeyDer::from_pem_file(&file.path)
        .map_err(|e| file.value.error(format!("{}: {e}", file.path.display())))
}

/// The authorities of a PEM file
fn roots(file: &File<'_>) -> Result<RootCertStore, ConfigError> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(file)? {
        roots.add(certificate).map_err(|e| file.value.error(format!("{}: {e}", file.path.display())))?;
    }
    Ok(roots)
}

/// The authorities of the system, for `tls` (`key`)
fn system_roots(tls: &Value, key: &str) -> Result<RootCertStore, ConfigError> {
    let found = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    let (added, _) = roots.add_parsable_certificates(found.certs);
    if added == 0 {
        let why = found.errors.first().map_or_else(|| "none found".into(), ToString::to_string);
        return Err(tls.error(format!("{key}: the authorities of the system: {why}")));
    }
    Ok(roots)
}
