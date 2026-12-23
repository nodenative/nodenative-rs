//! What the tests of the HttpServer share: a client of hyper (HTTP/1.1, HTTP/2 with prior knowledge, both over TLS),
//! test certificates, and engines with an HttpServer

#![allow(dead_code, reason = "each test file uses a part")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, StatusCode, Version};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use nodenative::config::parse_yaml;
use nodenative::http::{HttpServer, add_nodes};
use nodenative::{Engine, Registry};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    SanType,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::TcpStream;

/// What the client got
#[derive(Debug)]
pub struct Reply {
    pub status: StatusCode,
    pub version: Version,
    pub headers: HeaderMap,
    pub body: String,
}

/// The TLS of the client: ALPN, and its own certificate
#[derive(Clone, Copy)]
pub struct Tls<'a> {
    pub alpn: &'a [u8],
    pub client: Option<&'a str>,
}

pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap())
}

/// A connection of the client: HTTP/1.1 or HTTP/2, maybe over TLS
pub enum Sender {
    One(hyper::client::conn::http1::SendRequest<Full<Bytes>>),
    Two(hyper::client::conn::http2::SendRequest<Full<Bytes>>),
}

/// Connects; the task ends when the connection closes
pub async fn connect(
    address: SocketAddr,
    http2: bool,
    tls: Option<Tls<'_>>,
) -> Result<(Sender, tokio::task::JoinHandle<()>), String> {
    let stream = TcpStream::connect(address).await.map_err(|e| e.to_string())?;
    match tls {
        None => handshake(TokioIo::new(stream), http2).await,
        Some(tls) => {
            let connector = tokio_rustls::TlsConnector::from(client_config(tls));
            let name = ServerName::try_from("localhost").unwrap();
            let stream = connector.connect(name, stream).await.map_err(|e| e.to_string())?;
            let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
            handshake(TokioIo::new(stream), http2).await
        }
    }
}

pub async fn handshake<I>(io: I, http2: bool) -> Result<(Sender, tokio::task::JoinHandle<()>), String>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    if http2 {
        let (sender, connection) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
            .await
            .map_err(|e| e.to_string())?;
        Ok((Sender::Two(sender), tokio::spawn(async move { drop(connection.await) })))
    } else {
        let (sender, connection) =
            hyper::client::conn::http1::handshake(io).await.map_err(|e| e.to_string())?;
        Ok((Sender::One(sender), tokio::spawn(async move { drop(connection.with_upgrades().await) })))
    }
}

impl Sender {
    /// Sends a request once the connection is ready: it may still be busy with the last response, and hyper refuses a
    /// request until then. The error has its cause: "operation was canceled" alone doesn't say why.
    pub async fn send_request(
        &mut self,
        request: http::Request<Full<Bytes>>,
    ) -> Result<http::Response<hyper::body::Incoming>, String> {
        match self {
            Sender::One(sender) => match sender.ready().await {
                Ok(()) => sender.send_request(request).await,
                Err(e) => Err(e),
            },
            Sender::Two(sender) => match sender.ready().await {
                Ok(()) => sender.send_request(request).await,
                Err(e) => Err(e),
            },
        }
        .map_err(|e| format!("{e:?}"))
    }

    pub async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Result<Reply, String> {
        let mut request = http::Request::builder().method(method).uri(path).header("host", "localhost");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Full::new(Bytes::from(body.to_string()))).unwrap();
        let response = self.send_request(request).await?;
        let (head, body) = response.into_parts();
        let body = body.collect().await.map_err(|e| e.to_string())?.to_bytes();
        let body = String::from_utf8(body.to_vec()).unwrap();
        Ok(Reply { status: head.status, version: head.version, headers: head.headers, body })
    }
}

/// One request on a connection of its own
pub fn send(
    address: SocketAddr,
    http2: bool,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Reply {
    runtime().block_on(async {
        let (mut sender, _) = connect(address, http2, None).await.unwrap();
        sender.send(method, path, headers, body).await.unwrap()
    })
}

pub fn get(address: SocketAddr, path: &str) -> Reply {
    send(address, false, "GET", path, &[], "")
}

/// Sends text over a plain socket, and reads until the server closes it, or for one second
pub fn raw(address: SocketAddr, request: &str) -> String {
    let mut stream = StdStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    String::from_utf8_lossy(&answer).into_owned()
}

/// An engine with an HttpServer `web` of these params, started
pub fn engine(params: &str) -> Engine {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!("nodes:\n  - {{ type: HttpServer, name: web, params: {{ {params} }} }}\n");
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The address of the listener `index` of `web`
pub fn address(engine: &mut Engine, index: usize) -> SocketAddr {
    engine.with_node("web", move |server: &HttpServer| server.addresses()[index]).unwrap()
}

pub const HTTP: &str = "listeners: [{ http: '127.0.0.1:0' }]";

/// The test certificates, made once: `ca.pem` signs `cert.pem` (localhost), `client-ca.pem` signs `client-cert.pem`,
/// `ann-cert.pem` (CN=ann, the e-mail ann@example.com) and `bob-cert.pem` (CN=bob), and `ann-chain-cert.pem` and
/// `bob-chain-cert.pem` with the authority after them; each key is in `x-key.pem`
pub fn certificates() -> &'static Path {
    static FOLDER: OnceLock<PathBuf> = OnceLock::new();
    FOLDER.get_or_init(|| {
        let folder = std::env::temp_dir().join(format!("nodenative-http-tls-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let write = |name: &str, text: &str| std::fs::write(folder.join(name), text).unwrap();
        let authority = |name: &str, file: &str| {
            let mut params = CertificateParams::new(Vec::new()).unwrap();
            params.distinguished_name.push(DnType::CommonName, name);
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::DigitalSignature];
            let key = KeyPair::generate().unwrap();
            write(file, &params.self_signed(&key).unwrap().pem());
            Issuer::new(params, key)
        };
        let leaf = |names: &[&str], issuer: &Issuer<'_, KeyPair>, prefix: &str| {
            let params =
                CertificateParams::new(names.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap();
            let key = KeyPair::generate().unwrap();
            write(&format!("{prefix}cert.pem"), &params.signed_by(&key, issuer).unwrap().pem());
            write(&format!("{prefix}key.pem"), &key.serialize_pem());
        };
        leaf(&["localhost"], &authority("test servers", "ca.pem"), "");
        let clients = authority("test clients", "client-ca.pem");
        let clients_pem = std::fs::read_to_string(folder.join("client-ca.pem")).unwrap();
        leaf(&[], &clients, "client-");
        let person = |name: &str, email: Option<&str>| {
            let mut params = CertificateParams::new(Vec::new()).unwrap();
            params.distinguished_name = DistinguishedName::new();
            params.distinguished_name.push(DnType::CommonName, name);
            params.subject_alt_names =
                email.map(|email| SanType::Rfc822Name(email.try_into().unwrap())).into_iter().collect();
            let key = KeyPair::generate().unwrap();
            let certificate = params.signed_by(&key, &clients).unwrap().pem();
            write(&format!("{name}-cert.pem"), &certificate);
            write(&format!("{name}-key.pem"), &key.serialize_pem());
            // The same with the authority after it: a chain
            write(&format!("{name}-chain-cert.pem"), &(certificate + &clients_pem));
            write(&format!("{name}-chain-key.pem"), &key.serialize_pem());
        };
        person("ann", Some("ann@example.com"));
        person("bob", None);
        folder
    })
}

pub fn client_config(tls: Tls<'_>) -> Arc<rustls::ClientConfig> {
    let folder = certificates();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(folder.join("ca.pem")).unwrap()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let mut config = match tls.client {
        Some(prefix) => {
            let chain = CertificateDer::pem_file_iter(folder.join(format!("{prefix}cert.pem")))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let key = PrivateKeyDer::from_pem_file(folder.join(format!("{prefix}key.pem"))).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![tls.alpn.to_vec()];
    Arc::new(config)
}

/// The error of a config with an HttpServer of these params, and the column of `at` in its line
pub fn config_error(params: &str, at: &str) -> (String, String) {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!("nodes:\n  - {{ type: HttpServer, name: web, params: {{ {params} }} }}\n");
    let error = match engine.configure(&parse_yaml(&config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().map_or_else(|e| e.to_string(), |()| "no error".into()),
        Err(error) => error.to_string(),
    };
    let line = config.lines().nth(1).unwrap();
    let column = line.find(at).unwrap_or_else(|| panic!("{at} is not in {line}")) + 1;
    (error, format!("node web, new: a.yaml:2:{column}: "))
}

/// A WebSocket of the client, over HTTP/1.1 or HTTP/2
pub type ClientSocket = tokio_tungstenite::WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

/// Opens a WebSocket: on HTTP/1.1 a GET with `Upgrade`, on HTTP/2 an extended CONNECT (RFC 8441). The head of the
/// answer, and the WebSocket if the server accepted it. `headers` replace those of the handshake.
pub async fn web_socket(
    address: SocketAddr,
    http2: bool,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(http::response::Parts, Option<ClientSocket>), String> {
    let (mut sender, _) = connect(address, http2, None).await?;
    web_socket_on(&mut sender, address, http2, path, headers).await
}

/// Opens a WebSocket on a connection: on HTTP/2 it may still send requests
pub async fn web_socket_on(
    sender: &mut Sender,
    address: SocketAddr,
    http2: bool,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(http::response::Parts, Option<ClientSocket>), String> {
    let mut request = http::Request::builder().uri(path).header("sec-websocket-version", "13");
    if http2 {
        request = request.method("CONNECT").uri(format!("http://{address}{path}"));
    } else {
        request = request
            .header("host", "localhost")
            .header("upgrade", "websocket")
            .header("connection", "Upgrade")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
    }
    let mut request = request.body(Full::new(Bytes::new())).unwrap();
    for (name, value) in headers {
        let name = http::HeaderName::from_bytes(name.as_bytes()).unwrap();
        request.headers_mut().insert(name, http::HeaderValue::from_str(value).unwrap());
    }
    if http2 {
        request.extensions_mut().insert(hyper::ext::Protocol::from_static("websocket"));
    }
    let response = sender.send_request(request).await?;
    let accepted = response.status() == if http2 { StatusCode::OK } else { StatusCode::SWITCHING_PROTOCOLS };
    let (head, body) = response.into_parts();
    if !accepted {
        return Ok((head, None));
    }
    let upgraded = hyper::upgrade::on(http::Response::from_parts(head.clone(), body))
        .await
        .map_err(|e| e.to_string())?;
    let role = tokio_tungstenite::tungstenite::protocol::Role::Client;
    let socket =
        tokio_tungstenite::WebSocketStream::from_raw_socket(TokioIo::new(upgraded), role, None).await;
    Ok((head, Some(socket)))
}

/// A client of HTTP/3: one QUIC connection, whose requests go out one at a time
pub struct H3Client {
    pub quic: quinn::Connection,
    pub sender: h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    /// Ends with the connection: why it closed
    pub driver: tokio::task::JoinHandle<h3::error::ConnectionError>,
    /// Of the last response
    pub trailers: Option<HeaderMap>,
    /// Lives as long as the connection
    _endpoint: quinn::Endpoint,
}

impl H3Client {
    /// Connects to `localhost` at `address`, with a client certificate if `client` names one (`client-`)
    pub async fn connect(address: SocketAddr, client: Option<&str>) -> Result<Self, String> {
        let local: SocketAddr = if address.is_ipv4() { "127.0.0.1:0" } else { "[::1]:0" }.parse().unwrap();
        let mut endpoint = quinn::Endpoint::client(local).map_err(|e| e.to_string())?;
        let tls = client_config(Tls { alpn: b"h3", client });
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(|e| e.to_string())?;
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
        let connecting = endpoint.connect(address, "localhost").map_err(|e| e.to_string())?;
        let quic = connecting.await.map_err(|e| e.to_string())?;
        let connection = h3_quinn::Connection::new(quic.clone());
        let (mut driver, sender) = h3::client::new(connection).await.map_err(|e| e.to_string())?;
        let driver = tokio::spawn(async move { driver.wait_idle().await });
        Ok(Self { quic, sender, driver, trailers: None, _endpoint: endpoint })
    }

    pub async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Result<Reply, String> {
        let address = self.quic.remote_address();
        let mut request = http::Request::builder()
            .method(method)
            .uri(format!("https://localhost:{}{path}", address.port()));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(()).unwrap();
        let mut stream = self.sender.send_request(request).await.map_err(|e| e.to_string())?;
        if !body.is_empty() {
            stream.send_data(Bytes::from(body.to_string())).await.map_err(|e| e.to_string())?;
        }
        stream.finish().await.map_err(|e| e.to_string())?;
        let head = stream.recv_response().await.map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.recv_data().await.map_err(|e| e.to_string())? {
            bytes.extend_from_slice(bytes::Buf::chunk(&chunk));
        }
        self.trailers = stream.recv_trailers().await.map_err(|e| e.to_string())?;
        let (head, ()) = head.into_parts();
        let body = String::from_utf8(bytes).unwrap();
        Ok(Reply { status: head.status, version: head.version, headers: head.headers, body })
    }
}

/// The SETTINGS of an HTTP/3 server, the identifiers and their values: the first frame of its control stream, the
/// unidirectional stream of type 0 (RFC 9114, 6.2.1 and 7.2.4)
pub async fn h3_settings(address: SocketAddr) -> Result<Vec<(u64, u64)>, String> {
    let local: SocketAddr = if address.is_ipv4() { "127.0.0.1:0" } else { "[::1]:0" }.parse().unwrap();
    let mut endpoint = quinn::Endpoint::client(local).map_err(|e| e.to_string())?;
    let tls = client_config(Tls { alpn: b"h3", client: None });
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(|e| e.to_string())?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
    let quic = endpoint
        .connect(address, "localhost")
        .map_err(|e| e.to_string())?
        .await
        .map_err(|e| e.to_string())?;
    // The server opens its control stream and those of QPACK, in any order
    for _ in 0..3 {
        let mut stream = quic.accept_uni().await.map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        let mut chunk = [0; 256];
        loop {
            match control_settings(&bytes) {
                Some(Some(settings)) => return Ok(settings),
                Some(None) => break, // another stream
                None => {}
            }
            match stream.read(&mut chunk).await.map_err(|e| e.to_string())? {
                Some(length) => bytes.extend_from_slice(&chunk[..length]),
                None => break,
            }
        }
    }
    Err("no control stream".into())
}

/// The settings of a control stream, `Some(None)` for another stream, `None` until there are enough bytes
fn control_settings(bytes: &[u8]) -> Option<Option<Vec<(u64, u64)>>> {
    let (kind, mut at) = varint(bytes)?;
    if kind != 0 {
        return Some(None);
    }
    let (frame, length) = varint(&bytes[at..])?;
    at += length;
    assert_eq!(frame, 4, "SETTINGS first");
    let (size, length) = varint(&bytes[at..])?;
    at += length;
    let payload = bytes.get(at..at + size as usize)?;
    let mut settings = Vec::new();
    let mut at = 0;
    while at < payload.len() {
        let (id, length) = varint(&payload[at..]).expect("a whole frame");
        at += length;
        let (value, length) = varint(&payload[at..]).expect("a whole frame");
        at += length;
        settings.push((id, value));
    }
    Some(Some(settings))
}

/// A variable-length integer of QUIC (RFC 9000, 16): its value and its length, `None` if it is not all there
fn varint(bytes: &[u8]) -> Option<(u64, usize)> {
    let first = *bytes.first()?;
    let length = 1 << (first >> 6);
    let bytes = bytes.get(..length)?;
    let value = bytes[1..].iter().fold(u64::from(first & 0x3f), |value, &byte| value << 8 | u64::from(byte));
    Some((value, length))
}

/// A WebSocket of the client over HTTP/3: tungstenite on one end of a pipe, whose other end the stream of the
/// request carries
pub type H3ClientSocket = tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>;

impl H3Client {
    /// Opens a WebSocket with an extended CONNECT (RFC 9220): the head of the answer, and the WebSocket if the server
    /// accepted it. `headers` replace those of the handshake.
    pub async fn web_socket(
        &mut self,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<(http::response::Parts, Option<H3ClientSocket>), String> {
        use bytes::Buf;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let address = self.quic.remote_address();
        let request = http::Request::builder()
            .method("CONNECT")
            .uri(format!("https://localhost:{}{path}", address.port()))
            .header("sec-websocket-version", "13");
        let mut request = request.body(()).unwrap();
        for (name, value) in headers {
            let name = http::HeaderName::from_bytes(name.as_bytes()).unwrap();
            request.headers_mut().insert(name, http::HeaderValue::from_str(value).unwrap());
        }
        request.extensions_mut().insert(h3::ext::Protocol::WEBSOCKET);
        let mut stream = self.sender.send_request(request).await.map_err(|e| e.to_string())?;
        let (head, ()) = stream.recv_response().await.map_err(|e| e.to_string())?.into_parts();
        if head.status != StatusCode::OK {
            return Ok((head, None));
        }
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let (mut from_us, mut to_us) = tokio::io::split(theirs);
        let (mut send, mut recv) = stream.split();
        tokio::spawn(async move {
            let mut buffer = vec![0; 1 << 14];
            while let Ok(length) = from_us.read(&mut buffer).await {
                if length == 0 || send.send_data(Bytes::copy_from_slice(&buffer[..length])).await.is_err() {
                    break;
                }
            }
            let _ = send.finish().await;
        });
        tokio::spawn(async move {
            while let Ok(Some(mut data)) = recv.recv_data().await {
                if to_us.write_all(&data.copy_to_bytes(data.remaining())).await.is_err() {
                    break;
                }
            }
            // The end of the stream: the WebSocket reads the end of the pipe
            let _ = to_us.shutdown().await;
        });
        let role = tokio_tungstenite::tungstenite::protocol::Role::Client;
        Ok((head, Some(tokio_tungstenite::WebSocketStream::from_raw_socket(ours, role, None).await)))
    }
}

/// One request of HTTP/3, on a connection of its own
pub fn send_h3(address: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Reply {
    runtime().block_on(async {
        let mut client = H3Client::connect(address, None).await.unwrap();
        client.send(method, path, headers, body).await.unwrap()
    })
}

/// The cert and key of the test server, as keys of a listener
pub fn tls_files() -> String {
    let folder = certificates().display().to_string();
    format!("cert: '{folder}/cert.pem', key: '{folder}/key.pem'")
}
