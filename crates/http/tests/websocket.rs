//! WebSockets of the routes: the cases of `WebSocket_test.cpp` of the C++ nodenative, with frames written by hand on
//! HTTP/1.1, then HTTP/2 and HTTP/3, the subprotocols, and the stop of the server

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{H3Client, HTTP, address, runtime, web_socket};
use futures_util::{SinkExt, StreamExt};
use nodenative::config::parse_yaml;
use nodenative::http::{
    HttpPlugin, HttpPlugins, PluginContext, Request, Routes, StatusCode, WebSocket, WebSocketMessage,
    WebSocketOptions, add_server, text,
};
use nodenative::{Engine, NodeResult, Registry};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

/// How the echo server's WebSockets closed: code and reason
static CLOSES: Mutex<Vec<(u16, String)>> = Mutex::new(Vec::new());
/// The tests share CLOSES
static SERIAL: Mutex<()> = Mutex::new(());

/// Echoes the messages of `/ws` (1000 bytes at most, a close answered in 1 s) until `close`, which it answers with a
/// close (`close why` with the reason why); `drop` drops the WebSocket, `panic` panics, `ping` pings, `twice` comes back twice. Subprotocols json and v2.
struct Echo;

impl HttpPlugin for Echo {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/ws", |mut request: Request| async move {
            if !request.is_websocket() {
                return text(StatusCode::NOT_FOUND, "a WebSocket here");
            }
            let options = WebSocketOptions {
                max_message_size: 1000,
                protocols: vec!["json".into(), "v2".into()],
                close_timeout: Duration::from_secs(1),
            };
            WebSocket::accept(&mut request, &options, echo)
        })?;
        // 200 to all, without a WebSocket
        routes.get("/plain", |_| async { text(StatusCode::OK, "plain") })?;
        Ok(())
    }
}

async fn echo(mut socket: WebSocket) {
    if let Some(protocol) = socket.protocol() {
        let _ = socket.send(WebSocketMessage::Text(format!("protocol {protocol}"))).await;
    }
    while let Some(message) = socket.recv().await {
        match &message {
            WebSocketMessage::Text(text) if text == "close" => socket.close(WebSocket::NORMAL, "asked").await,
            WebSocketMessage::Text(text) if text.starts_with("close ") => {
                socket.close(4002, &text[6..]).await
            }
            WebSocketMessage::Text(text) if text == "drop" => {
                // Work after the drop, longer than the others: the server waits for it when it stops
                drop(socket);
                tokio::time::sleep(Duration::from_millis(400)).await;
                CLOSES.lock().unwrap().push((0, "dropped".into()));
                return;
            }
            WebSocketMessage::Text(text) if text == "panic" => panic!("asked"),
            WebSocketMessage::Text(text) if text == "ping" => socket.ping("p".into()).await.unwrap(),
            WebSocketMessage::Text(text) if text == "twice" => {
                socket.send_all([message.clone(), message]).await.unwrap()
            }
            _ => {
                if socket.send(message).await.is_err() {
                    break;
                }
            }
        }
    }
    assert!(!socket.is_open());
    let (code, reason) = socket.close_code().expect("closed");
    // Work after the close: the server waits for it when it stops
    tokio::time::sleep(Duration::from_millis(100)).await;
    CLOSES.lock().unwrap().push((code, reason.into()));
}

/// An engine with the echo server, its address, and CLOSES cleared
fn echo_server(params: &str) -> (Engine, SocketAddr, std::sync::MutexGuard<'static, ()>) {
    echo_server_on(HTTP, params)
}

/// The same with these listeners: the address is that of the first
fn echo_server_on(listeners: &str, params: &str) -> (Engine, SocketAddr, std::sync::MutexGuard<'static, ()>) {
    let serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    CLOSES.lock().unwrap().clear();
    let mut plugins = HttpPlugins::new();
    plugins.add_plugin::<Echo>("Echo").unwrap();
    let mut registry = Registry::new();
    add_server(&mut registry, plugins).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!(
        "nodes:\n  - {{ type: HttpServer, name: web, params: {{ {listeners}{params}, plugins: [{{ type: Echo }}] }} }}\n"
    );
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let web = address(&mut engine, 0);
    (engine, web, serial)
}

/// The closes the server saw, once there are `count`
fn seen_closes(count: usize) -> Vec<(u16, String)> {
    let start = Instant::now();
    while CLOSES.lock().unwrap().len() < count && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    CLOSES.lock().unwrap().clone()
}

/// A frame of the server
#[derive(Debug, PartialEq)]
struct Frame {
    opcode: u8,
    fin: bool,
    payload: Vec<u8>,
}

impl Frame {
    fn code(&self) -> u16 {
        u16::from_be_bytes([self.payload[0], self.payload[1]])
    }
}

/// A client of HTTP/1.1 that writes its frames by hand
struct RawClient {
    stream: TcpStream,
    /// Read, not used yet
    input: Vec<u8>,
}

const HANDSHAKE: &str = "GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n";

impl RawClient {
    fn new(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        Self { stream, input: Vec::new() }
    }

    fn write(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    /// Sends the handshake, with more headers, and bytes right after it; the head of the answer
    fn handshake(&mut self, headers: &str, after: &[u8]) -> String {
        let mut bytes = format!("{HANDSHAKE}{headers}\r\n").into_bytes();
        bytes.extend_from_slice(after);
        self.write(&bytes);
        self.head()
    }

    /// The head of an answer
    fn head(&mut self) -> String {
        loop {
            if let Some(end) = self.input.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8(self.input[..end + 4].to_vec()).unwrap();
                self.input.drain(..end + 4);
                return head;
            }
            self.fill();
        }
    }

    fn fill(&mut self) {
        let mut buffer = [0; 4096];
        let n = self.stream.read(&mut buffer).expect("an answer in 3 s");
        assert!(n > 0, "the server closed");
        self.input.extend_from_slice(&buffer[..n]);
    }

    /// A frame of the client, masked or not
    fn frame(first: u8, payload: &[u8], masked: bool) -> Vec<u8> {
        let mut frame = vec![first];
        let mask_bit = if masked { 0x80 } else { 0 };
        match payload.len() {
            n @ 0..126 => frame.push(mask_bit | n as u8),
            n @ 126..65536 => {
                frame.push(mask_bit | 126);
                frame.extend_from_slice(&(n as u16).to_be_bytes());
            }
            n => {
                frame.push(mask_bit | 127);
                frame.extend_from_slice(&(n as u64).to_be_bytes());
            }
        }
        let mask = [1, 2, 3, 4];
        if masked {
            frame.extend_from_slice(&mask);
        }
        let mut k = 0;
        for &byte in payload {
            frame.push(if masked { byte ^ mask[k] } else { byte });
            k = if k == 3 { 0 } else { k + 1 };
        }
        frame
    }

    fn send(&mut self, first: u8, payload: &[u8]) {
        self.write(&Self::frame(first, payload, true));
    }

    fn read(&mut self) -> Frame {
        loop {
            if self.input.len() >= 2 {
                let (first, length) = (self.input[0], self.input[1] & 0x7f);
                assert_eq!(self.input[1] & 0x80, 0, "the server doesn't mask");
                let (at, size) = match length {
                    126 if self.input.len() >= 4 => {
                        (4, u16::from_be_bytes([self.input[2], self.input[3]]) as usize)
                    }
                    127 if self.input.len() >= 10 => {
                        (10, u64::from_be_bytes(self.input[2..10].try_into().unwrap()) as usize)
                    }
                    126 | 127 => (usize::MAX, 0),
                    n => (2, n as usize),
                };
                if at != usize::MAX && self.input.len() >= at + size {
                    let payload = self.input[at..at + size].to_vec();
                    self.input.drain(..at + size);
                    return Frame { opcode: first & 0x0f, fin: first & 0x80 != 0, payload };
                }
            }
            self.fill();
        }
    }

    /// The server closed the connection
    fn ended(&mut self) -> bool {
        let mut buffer = [0; 64];
        matches!(self.stream.read(&mut buffer), Ok(0))
    }
}

fn code(code: u16) -> Vec<u8> {
    code.to_be_bytes().to_vec()
}

#[test]
fn handshake() {
    let (mut engine, web, _serial) = echo_server("");
    let mut client = RawClient::new(web);
    let head = client.handshake("", b"");
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"), "{head}");
    assert!(head.contains("sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"), "{head}");
    assert!(head.contains("upgrade: websocket\r\n"), "{head}");
    assert!(!head.contains("sec-websocket-protocol"), "{head}");
    client.send(0x81, b"hi");
    assert_eq!(client.read(), Frame { opcode: 1, fin: true, payload: b"hi".to_vec() });

    // Another version of the protocol, no key, a wrong key, HTTP/1.0, no Connection: upgrade
    let refused = |request: &str| {
        let mut client = RawClient::new(web);
        client.write(request.as_bytes());
        client.head()
    };
    let old = refused(&(HANDSHAKE.replace("Version: 13", "Version: 8") + "\r\n"));
    assert!(old.starts_with("HTTP/1.1 426"), "{old}");
    assert!(old.contains("sec-websocket-version: 13\r\n"), "{old}");
    let keyless = HANDSHAKE.replace("Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n", "") + "\r\n";
    assert!(refused(&keyless).starts_with("HTTP/1.1 400"));
    let wrong_key = HANDSHAKE.replace("dGhlIHNhbXBsZSBub25jZQ==", "c2hvcnQ=") + "\r\n";
    assert!(refused(&wrong_key).starts_with("HTTP/1.1 400"));
    let http10 = HANDSHAKE.replace("HTTP/1.1", "HTTP/1.0") + "\r\n";
    assert!(refused(&http10).starts_with("HTTP/1.0 400"));
    let no_connection = HANDSHAKE.replace("Connection: Upgrade\r\n", "") + "\r\n";
    assert!(refused(&no_connection).starts_with("HTTP/1.1 400"));
    // Not a WebSocket: the route decides
    assert!(refused("GET /ws HTTP/1.1\r\nHost: a\r\n\r\n").starts_with("HTTP/1.1 404"));
    engine.stop().unwrap();
}

#[test]
fn frames_after_the_handshake() {
    // In the packet of the handshake: the WebSocket gets them
    let (mut engine, web, _serial) = echo_server("");
    let mut client = RawClient::new(web);
    client.handshake("", &RawClient::frame(0x81, b"early", true));
    assert_eq!(client.read().payload, b"early");
    engine.stop().unwrap();
}

#[test]
fn fragments() {
    let (mut engine, web, _serial) = echo_server("");
    let mut client = RawClient::new(web);
    client.handshake("", b"");
    // A ping between the fragments of a message
    client.send(0x01, b"Hel");
    client.send(0x89, b"p");
    client.send(0x80, b"lo");
    assert_eq!(client.read(), Frame { opcode: 10, fin: true, payload: b"p".to_vec() });
    assert_eq!(client.read(), Frame { opcode: 1, fin: true, payload: b"Hello".to_vec() });
    // A UTF-8 character across two fragments, and binary data
    client.send(0x01, b"\xe2\x9c");
    client.send(0x80, b"\x93");
    assert_eq!(client.read().payload, "✓".as_bytes());
    client.send(0x82, b"\x00\xff");
    assert_eq!(client.read(), Frame { opcode: 2, fin: true, payload: b"\x00\xff".to_vec() });
    // A ping of the server, whose pong it takes; two messages in one write
    client.send(0x81, b"ping");
    assert_eq!(client.read(), Frame { opcode: 9, fin: true, payload: b"p".to_vec() });
    client.send(0x8a, b"p");
    client.send(0x81, b"twice");
    assert_eq!(client.read().payload, b"twice");
    assert_eq!(client.read().payload, b"twice");
    // 126 to 65535 bytes: a 16-bit length
    client.send(0x81, &[b'z'; 500]);
    assert_eq!(client.read().payload, [b'z'; 500]);
    engine.stop().unwrap();
}

#[test]
fn closes() {
    let (mut engine, web, _serial) = echo_server("");
    {
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x88, &[code(4000), b"bye".to_vec()].concat());
        let frame = client.read();
        assert_eq!((frame.opcode, frame.code()), (8, 4000), "the close comes back");
        assert!(client.ended());
    }
    {
        // The server closes, the client answers
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x81, b"close");
        let frame = client.read();
        assert_eq!((frame.opcode, frame.code(), &frame.payload[2..]), (8, 1000, &b"asked"[..]));
        client.send(0x88, &code(1000));
        assert!(client.ended());
    }
    {
        // A reason of more than 123 bytes, cut between two characters: a control frame has 125 bytes at most
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x81, format!("close {}", "é".repeat(100)).as_bytes());
        let frame = client.read();
        assert_eq!((frame.opcode, frame.code()), (8, 4002));
        assert_eq!(std::str::from_utf8(&frame.payload[2..]), Ok("é".repeat(61).as_str()));
        client.send(0x88, &code(4002));
        assert!(client.ended());
    }
    {
        // The client doesn't answer: closed after close_timeout
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x81, b"close");
        assert_eq!(client.read().opcode, 8);
        let start = Instant::now();
        assert!(client.ended());
        let waited = start.elapsed();
        assert!(waited > Duration::from_millis(500) && waited < Duration::from_secs(3), "{waited:?}");
    }
    {
        // The handler drops it: closed with 1000
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x81, b"drop");
        let frame = client.read();
        assert_eq!((frame.opcode, frame.code()), (8, 1000));
        client.send(0x88, &code(1000));
        assert!(client.ended());
    }
    {
        // The handler panics: closed with 1000 too
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x81, b"panic");
        let frame = client.read();
        assert_eq!((frame.opcode, frame.code()), (8, 1000));
    }
    {
        // A close without code
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.send(0x88, b"");
        let frame = client.read();
        assert_eq!((frame.opcode, frame.payload.len()), (8, 0), "answered without code");
        assert!(client.ended());
    }
    {
        // The connection ends without a close
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        drop(client);
    }
    let mut seen = seen_closes(7);
    seen.sort();
    let reason = |code: u16, reason: &str| (code, reason.to_string());
    let expected = [
        reason(0, "dropped"),
        reason(1000, "asked"),
        reason(1000, "asked"),
        reason(1005, ""),
        reason(1006, ""),
        reason(4000, "bye"),
        reason(4002, &"é".repeat(100)),
    ];
    assert_eq!(seen, expected);
    engine.stop().unwrap();
}

#[test]
fn protocol_errors() {
    let (mut engine, web, _serial) = echo_server("");
    let closed_with = |frames: &[u8]| {
        let mut client = RawClient::new(web);
        client.handshake("", b"");
        client.write(frames);
        let mut frame = client.read();
        while frame.opcode == 1 || frame.opcode == 2 {
            frame = client.read(); // echoes before the error
        }
        assert!(client.ended());
        if frame.opcode == 8 { frame.code() } else { 0 }
    };
    let frame = |first, payload: &[u8]| RawClient::frame(first, payload, true);
    assert_eq!(closed_with(&RawClient::frame(0x81, b"not masked", false)), 1002);
    assert_eq!(closed_with(&frame(0x81, b"\xc3\x28")), 1007);
    assert_eq!(closed_with(&frame(0x83, b"reserved opcode")), 1002);
    assert_eq!(closed_with(&frame(0xc1, b"reserved bit")), 1002);
    assert_eq!(closed_with(&frame(0x80, b"continuation without a message")), 1002);
    assert_eq!(closed_with(&[frame(0x01, b"a"), frame(0x81, b"new message")].concat()), 1002);
    assert_eq!(closed_with(&frame(0x09, b"fragmented ping")), 1002);
    assert_eq!(closed_with(&frame(0x89, &[b'p'; 126])), 1002);
    assert_eq!(closed_with(&frame(0x88, b"x")), 1002);
    assert_eq!(closed_with(&frame(0x88, &code(1005))), 1002);
    assert_eq!(closed_with(&frame(0x88, &[code(1000), b"\xff".to_vec()].concat())), 1007);
    assert_eq!(closed_with(&frame(0x81, &[b'x'; 1001])), 1009);
    assert_eq!(closed_with(&[frame(0x01, &[b'x'; 600]), frame(0x80, &[b'x'; 600])].concat()), 1009);
    engine.stop().unwrap();
}

/// The same server on HTTP/1.1 and HTTP/2, with tungstenite's client
#[test]
fn both_versions_and_subprotocols() {
    let (mut engine, web, _serial) = echo_server("");
    runtime().block_on(async {
        for http2 in [false, true] {
            let (head, socket) =
                web_socket(web, http2, "/ws", &[("sec-websocket-protocol", "v1, v2")]).await.unwrap();
            assert_eq!(head.headers["sec-websocket-protocol"], "v2", "{head:?}");
            let mut socket = socket.expect("accepted");
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("protocol v2"));
            socket.send(Message::text("hello")).await.unwrap();
            socket.send(Message::binary(vec![0, 1, 2])).await.unwrap();
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("hello"));
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::binary(vec![0, 1, 2]));
            let frame = CloseFrame { code: 4001.into(), reason: "done".into() };
            socket.close(Some(frame)).await.unwrap();
            while socket.next().await.is_some() {}

            // Not a WebSocket of this version
            let (head, socket) =
                web_socket(web, http2, "/ws", &[("sec-websocket-version", "12")]).await.unwrap();
            assert_eq!(head.status, StatusCode::UPGRADE_REQUIRED);
            assert!(socket.is_none());
        }
    });
    assert_eq!(seen_closes(2), [(4001, "done".into()), (4001, "done".into())]);
    engine.stop().unwrap();
}

/// On HTTP/3: an extended CONNECT (RFC 9220), several WebSockets and requests on one QUIC connection, the stop
#[test]
fn http3() {
    let listeners = format!("listeners: [{{ h3: '127.0.0.1:0', {} }}]", common::tls_files());
    let (mut engine, h3, _serial) = echo_server_on(&listeners, "");
    let mut sockets = runtime().block_on(async {
        // SETTINGS_ENABLE_CONNECT_PROTOCOL: a client may send an extended CONNECT (RFC 9220, 3)
        let settings = common::h3_settings(h3).await.unwrap();
        assert!(settings.contains(&(0x08, 1)), "{settings:?}");
        let mut client = H3Client::connect(h3, None).await.unwrap();
        let (head, socket) = client.web_socket("/ws", &[("sec-websocket-protocol", "v1, v2")]).await.unwrap();
        assert_eq!(head.headers["sec-websocket-protocol"], "v2", "{head:?}");
        assert!(!head.headers.contains_key("sec-websocket-accept"), "no key on HTTP/3");
        let mut socket = socket.expect("accepted");
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("protocol v2"));
        for message in
            [Message::text("hello"), Message::binary(vec![0, 1, 2]), Message::text("é".repeat(500))]
        {
            socket.send(message.clone()).await.unwrap();
            assert_eq!(socket.next().await.unwrap().unwrap(), message);
        }
        socket.send(Message::text("twice")).await.unwrap();
        for _ in 0..2 {
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("twice"));
        }
        let frame = CloseFrame { code: 4001.into(), reason: "done".into() };
        socket.close(Some(frame)).await.unwrap();
        while socket.next().await.is_some() {}

        // Over max_message_size
        let (_, socket) = client.web_socket("/ws", &[]).await.unwrap();
        let mut socket = socket.expect("accepted");
        socket.send(Message::text("x".repeat(1001))).await.unwrap();
        let close = socket.next().await.unwrap().unwrap();
        let Message::Close(Some(frame)) = close else { panic!("{close:?}") };
        assert_eq!(u16::from(frame.code), 1009);

        // The client ends the stream without a close
        let (_, socket) = client.web_socket("/ws", &[]).await.unwrap();
        let mut socket = socket.expect("accepted");
        socket.send(Message::text("bye")).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("bye"));
        drop(socket);

        // Not a WebSocket of this version; no route; a request: the connection goes on
        let (head, socket) = client.web_socket("/ws", &[("sec-websocket-version", "12")]).await.unwrap();
        assert_eq!((head.status, socket.is_none()), (StatusCode::UPGRADE_REQUIRED, true));
        assert_eq!(head.headers["sec-websocket-version"], "13");
        let (head, socket) = client.web_socket("/none", &[]).await.unwrap();
        assert_eq!((head.status, socket.is_none()), (StatusCode::NOT_FOUND, true));
        // A 200 that is not a WebSocket: a response with its body
        let request = http::Request::builder()
            .method("CONNECT")
            .uri(format!("https://localhost:{}/plain", h3.port()))
            .header("sec-websocket-version", "13");
        let mut request = request.body(()).unwrap();
        request.extensions_mut().insert(h3::ext::Protocol::WEBSOCKET);
        let mut stream = client.sender.send_request(request).await.unwrap();
        assert_eq!(stream.recv_response().await.unwrap().status(), StatusCode::OK);
        let mut body = Vec::new();
        while let Some(chunk) = stream.recv_data().await.unwrap() {
            body.extend_from_slice(bytes::Buf::chunk(&chunk));
        }
        assert_eq!(body, b"plain");
        let reply = client.send("GET", "/ws", &[], "").await.unwrap();
        assert_eq!((reply.status, reply.body.as_str()), (StatusCode::NOT_FOUND, "a WebSocket here"));

        // Two at once on the connection, and a request between their messages
        let mut sockets = Vec::new();
        for _ in 0..2 {
            sockets.push(client.web_socket("/ws", &[]).await.unwrap().1.expect("accepted"));
        }
        for (index, socket) in sockets.iter_mut().enumerate() {
            socket.send(Message::text(format!("socket {index}"))).await.unwrap();
        }
        let reply = client.send("GET", "/ws", &[], "").await.unwrap();
        assert_eq!(reply.status, StatusCode::NOT_FOUND);
        for (index, socket) in sockets.iter_mut().enumerate() {
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::text(format!("socket {index}")));
        }
        (sockets, client)
    });
    let start = Instant::now();
    engine.stop().unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    runtime().block_on(async {
        for socket in &mut sockets.0 {
            let close = socket.next().await.unwrap().unwrap();
            let Message::Close(Some(frame)) = close else { panic!("{close:?}") };
            assert_eq!((u16::from(frame.code), frame.reason.as_str()), (1001, "the server stops"));
        }
    });
    let mut seen = seen_closes(5);
    seen.sort();
    let stops = (1001, "the server stops".to_string());
    assert_eq!(seen[..2], [stops.clone(), stops]);
    assert_eq!(seen[2], (1006, String::new()), "the end of the stream");
    assert_eq!(seen[3].0, 1009);
    assert_eq!(seen[4], (4001, "done".into()));
}

/// A WebSocket keeps its connection from being idle; the stop of the server closes it with 1001, at once
#[test]
fn idle_connections_and_the_stop() {
    let (mut engine, web, _serial) = echo_server(", idleTimeout: 200ms");
    let (mut sockets, mut dropped) = runtime().block_on(async {
        let mut sockets = Vec::new();
        sockets.push(web_socket(web, false, "/ws", &[]).await.unwrap().1.unwrap());
        let dropped = web_socket(web, false, "/ws", &[]).await.unwrap().1.unwrap();
        // On HTTP/2 the connection takes requests besides the WebSocket
        let (mut sender, _) = common::connect(web, true, None).await.unwrap();
        sockets.push(common::web_socket_on(&mut sender, web, true, "/ws", &[]).await.unwrap().1.unwrap());
        tokio::time::sleep(Duration::from_millis(500)).await;
        for socket in &mut sockets {
            socket.send(Message::text("still")).await.unwrap();
            assert_eq!(socket.next().await.unwrap().unwrap(), Message::text("still"));
        }
        let reply = sender.send("GET", "/ws", &[], "").await.expect("not closed as idle");
        assert_eq!((reply.status, reply.body.as_str()), (StatusCode::NOT_FOUND, "a WebSocket here"));
        (sockets, dropped)
    });
    // Its handler drops it, then works while the server stops
    runtime().block_on(async {
        dropped.send(Message::text("drop")).await.unwrap();
        assert!(matches!(dropped.next().await, Some(Ok(Message::Close(_)))));
        // The answer to the close: the close task of the server ends
        while dropped.next().await.is_some() {}
    });
    let start = Instant::now();
    engine.stop().unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    runtime().block_on(async {
        for socket in &mut sockets {
            let close = socket.next().await.unwrap().unwrap();
            let Message::Close(Some(frame)) = close else { panic!("{close:?}") };
            assert_eq!((u16::from(frame.code), frame.reason.as_str()), (1001, "the server stops"));
        }
    });
    let mut seen = seen_closes(3);
    seen.sort();
    let stops = (1001, "the server stops".to_string());
    assert_eq!(seen, [(0, "dropped".into()), stops.clone(), stops]);
}

/// A request that didn't come from a connection can't become a WebSocket, nor one that is not a GET
#[test]
fn without_connection() {
    let post = http::Request::builder().method("POST").uri("/ws").header("upgrade", "websocket");
    assert!(!Request::new(post.body(bytes::Bytes::new()).unwrap()).is_websocket());
    let request = http::Request::builder()
        .uri("/ws")
        .header("upgrade", "websocket")
        .header("connection", "upgrade")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(bytes::Bytes::new())
        .unwrap();
    let mut request = Request::new(request);
    assert!(request.is_websocket());
    let response = WebSocket::accept(&mut request, &WebSocketOptions::default(), |_| async {});
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}
