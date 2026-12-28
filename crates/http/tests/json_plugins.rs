//! The JSON plugins MsgPublisher, Lvc and Symbols: the cases of `HttpServer_test.cpp` of the C++ nodenative

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Mutex;
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use common::{Reply, address, send};
use nodenative::config::parse_yaml;
use nodenative::http::{HttpServer, add_nodes};
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Registry, SymbolId, SymbolIdOf, element,
    message, symbol,
};

#[message("trading.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    qty: u32,
    _pad0: u32,
}

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    #[timestamp]
    time: i64,
    price: i64,
}

#[element]
struct BookLevel {
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[message("md.Book", version = 1, arrays(levels: BookLevel))]
struct BookMsg {
    instrument_id: u64,
}

#[element]
struct Listing {
    venue: u32,
    lot: u32,
}

#[symbol("test.Stock", version = 1, arrays(listings: Listing))]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

/// Names the symbol it hedges with
#[message("test.Hedge", version = 1)]
struct HedgeMsg {
    with: SymbolIdOf<MainSymbol>,
    qty: i64,
}

/// A symbol that names another
#[symbol("test.Leg", version = 1)]
struct LegSym {
    #[parent]
    h: MainSymbol,
    of: SymbolIdOf<MainSymbol>,
}

/// A symbol type without fields: no JSON
#[symbol("test.Bare", version = 1)]
#[derive(PartialEq, Eq, Hash)]
struct BareSym {
    _id: u64,
}

/// The tests share ORDERS, and the engines' logs
static SERIAL: Mutex<()> = Mutex::new(());
/// What the recorders got: symbol, order ID, quantity, thread
static ORDERS: Mutex<Vec<(SymbolId, u64, u32, ThreadId)>> = Mutex::new(Vec::new());

/// Records the Orders
struct Recorder;

impl Node for Recorder {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Orders", |_: &Self, symbol, order: &OrderMsg| {
            let thread = std::thread::current().id();
            ORDERS.lock().unwrap().push((symbol.id, order.order_id, order.qty, thread));
        })?;
        Ok(Self)
    }
}

fn serial() -> std::sync::MutexGuard<'static, ()> {
    let serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    ORDERS.lock().unwrap().clear();
    serial
}

/// With DuckDB, for the queries of SQL
fn registry() -> Registry {
    let mut registry = registry_without_duckdb();
    nodenative::duckdb::add_to(&mut registry).unwrap();
    registry
}

fn registry_without_duckdb() -> Registry {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    registry.add_message::<OrderMsg>().unwrap().add_message::<QuoteMsg>().unwrap();
    registry.add_message::<Flex<BookMsg>>().unwrap().add_node::<Recorder>("OrderRecorder").unwrap();
    registry.add_symbol::<Flex<StockSym>>().unwrap().add_symbol::<BareSym>().unwrap();
    registry.add_message::<HedgeMsg>().unwrap().add_symbol::<LegSym>().unwrap();
    registry
}

/// An engine of the config, whose table `main` has these symbols
fn engine(config: &str, symbols: &[&str]) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    if !symbols.is_empty() {
        let table = engine.symbol_table::<MainSymbol>().unwrap();
        for name in symbols {
            table.get_index(&MainSymbol::new(name).unwrap()).unwrap();
        }
    }
    engine.start().unwrap();
    engine
}

/// The error of a config, at its configuration or its start
fn error(config: &str) -> String {
    error_in(registry(), config)
}

fn error_in(registry: Registry, config: &str) -> String {
    let mut engine = Engine::new(registry);
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Err(error) => error.to_string(),
        Ok(()) => engine.start().err().map_or_else(|| "no error".into(), |error| error.to_string()),
    }
}

fn post(address: SocketAddr, path: &str, body: &str) -> Reply {
    send(address, false, "POST", path, &[("content-type", "application/json")], body)
}

fn get(address: SocketAddr, path: &str) -> Reply {
    common::get(address, path)
}

/// A POST of bytes that may not be UTF-8: the whole answer
fn post_bytes(address: SocketAddr, path: &str, body: &[u8]) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    String::from_utf8(answer).unwrap()
}

#[track_caller]
fn expect(reply: Reply, status: u16, body: &str) {
    assert_eq!((reply.status.as_u16(), reply.body.as_str()), (status, format!("{body}\n").as_str()));
    assert_eq!(reply.headers["content-type"], "application/json");
}

const PUBLISHING: &str = "
symbols:
  - { type: main, capacity: 16 }
nodes:
  - type: LVC
    name: latest
    params: { symbols: main, messages: [Quotes] }
  - { type: OrderRecorder, name: recorder, thread: web }
  - type: HttpServer
    name: web
    thread: web
    params:
      threads: 3
      listeners: [{ http: '127.0.0.1:0' }]
      plugins:
        - type: MsgPublisher
          path: /publish
          symbols: main
          messages:
            Quotes: md.Quote
            Orders: trading.Order
            Book: { type: md.Book, capacities: [2] }
        - { type: Lvc, path: /latest, messages: [Quotes], symbols: main }
        - { type: MsgPublisher, path: /plain, messages: { Orders: trading.Order } }
";

/// Publishes from WebSockets on both versions, each message answered in order
#[test]
fn msg_publisher_web_sockets() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let _serial = serial();
    let mut engine = engine(PUBLISHING, &["AAPL", "MSFT"]);
    let web = address(&mut engine, 0);
    let refused = r#"{"error":"POST a message to its name, or open a WebSocket here"}"#;
    expect(get(web, "/publish"), 404, refused);

    let messages = [
        r#"{"id":1,"message":"Quotes","symbol":"AAPL","data":{"price":6}}"#,
        r#"{"id":"b","message":"Quotes","symbol":"MSFT","data":[{"price":7},{"price":8}]}"#,
        r#"{"message":"Trades","data":{}}"#,
        "nope",
        r#"{"id":[1],"message":"Quotes","symbol":"IBM","data":{}}"#,
        r#"{"id":2,"message":"Quotes","data":{"price":"x"}}"#,
        r#"{"id":3,"message":"Quotes"}"#,
        r#"{"id":4,"message":"Orders","symbol":7,"data":{}}"#,
    ];
    let open = common::runtime().block_on(async {
        for http2 in [false, true] {
            let mut socket =
                common::web_socket(web, http2, "/publish", &[]).await.unwrap().1.expect("accepted");
            // All at once: the answers come in order
            for message in messages {
                socket.feed(Message::text(message)).await.unwrap();
            }
            socket.flush().await.unwrap();
            let mut answers = Vec::new();
            for _ in messages {
                answers.push(socket.next().await.unwrap().unwrap().into_text().unwrap().to_string());
            }
            assert_eq!(answers[0], r#"{"id":1,"published":1}"#);
            assert_eq!(answers[1], r#"{"id":"b","published":2}"#);
            assert_eq!(answers[2], r#"{"error":"no message Trades here","status":404}"#);
            let not_an_object =
                r#"{"error":"a message is a JSON object: {\"message\": ..., \"data\": ...}","status":400}"#;
            assert_eq!(answers[3], not_an_object);
            assert_eq!(answers[4], r#"{"id":[1],"error":"unknown symbol IBM","status":404}"#);
            assert_eq!(
                answers[5],
                r#"{"id":2,"error":"price: the text \"x\" is not an integer","status":400}"#
            );
            assert_eq!(
                answers[6],
                r#"{"id":3,"error":"a message needs message (its name) and data","status":400}"#
            );
            assert_eq!(answers[7], r#"{"id":4,"error":"symbol is the text of a symbol","status":400}"#);
            socket.close(None).await.unwrap();
            while socket.next().await.is_some() {}
        }
        // Without symbols
        let mut socket = common::web_socket(web, false, "/plain", &[]).await.unwrap().1.expect("accepted");
        socket.send(Message::text(r#"{"id":5,"message":"Orders","symbol":"AAPL","data":{}}"#)).await.unwrap();
        let answer = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(answer.as_str(), r#"{"id":5,"error":"no symbols here","status":400}"#);
        socket.send(Message::text(r#"{"id":6,"message":"Orders","data":{"qty":3}}"#)).await.unwrap();
        let answer = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(answer.as_str(), r#"{"id":6,"published":1}"#);
        common::web_socket(web, false, "/publish", &[]).await.unwrap().1.expect("accepted")
    });
    expect(
        get(web, "/latest/Quotes/MSFT"),
        200,
        r#"{"symbol":"MSFT","version":4,"message":{"time":"1970-01-01T00:00:00Z","price":8}}"#,
    );

    // An open WebSocket doesn't keep the server from stopping
    let start = Instant::now();
    engine.stop().unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    drop(open);
}

#[test]
fn msg_publisher_and_lvc() {
    let _serial = serial();
    let mut engine = engine(PUBLISHING, &["AAPL", "MSFT", "BRK B"]);
    let web = address(&mut engine, 0);

    // Every thread of the server takes requests: all are published on the node's thread, HTTP/2 too
    for i in 0..9 {
        let body = format!(r#"{{"order_id": {i}, "qty": 5}}"#);
        let reply = send(web, i % 2 == 1, "POST", "/publish/Orders/MSFT", &[], &body);
        expect(reply, 200, r#"{"published":1}"#);
    }
    let two = r#"[{"order_id": 100}, {"order_id": 101, "qty": 2}]"#;
    expect(post(web, "/publish/Orders", two), 200, r#"{"published":2}"#);
    expect(post(web, "/publish/Orders", "[]"), 200, r#"{"published":0}"#);
    {
        let orders = ORDERS.lock().unwrap();
        assert_eq!(orders.len(), 11);
        assert!(orders.iter().all(|order| order.3 == orders[0].3), "one thread");
        assert_ne!(orders[0].3, std::thread::current().id());
        let order = |at: usize| (orders[at].0, orders[at].1, orders[at].2);
        assert_eq!(order(0), (SymbolId(1), 0, 5));
        assert_eq!(order(8), (SymbolId(1), 8, 5));
        assert_eq!(order(10), (SymbolId::UNDEFINED, 101, 2));
    }
    let book = r#"{"instrument_id": 1, "levels": [{"price": 10, "qty": 1}, {"price": 9, "qty": 2}]}"#;
    expect(post(web, "/publish/Book/AAPL", book), 200, r#"{"published":1}"#);

    // Through the LVC node: the latest quote of each symbol
    expect(post(web, "/publish/Quotes/AAPL", r#"{"price": 100}"#), 200, r#"{"published":1}"#);
    expect(post(web, "/publish/Quotes/AAPL", r#"{"price": 101}"#), 200, r#"{"published":1}"#);
    expect(post(web, "/publish/Quotes/BRK%20B", r#"{"price": 7}"#), 200, r#"{"published":1}"#);
    let aapl = r#"{"symbol":"AAPL","version":2,"message":{"time":"1970-01-01T00:00:00Z","price":101}}"#;
    expect(get(web, "/latest/Quotes/AAPL"), 200, aapl);
    let brk = r#"{"symbol":"BRK B","version":1,"message":{"time":"1970-01-01T00:00:00Z","price":7}}"#;
    expect(get(web, "/latest/Quotes/BRK%20B"), 200, brk);
    expect(get(web, "/latest/Quotes"), 200, &format!("[{aapl},{brk}]"));
    expect(get(web, "/latest/Quotes/MSFT"), 404, r#"{"error":"no message Quotes of MSFT"}"#);
    expect(get(web, "/latest/Quotes/IBM"), 404, r#"{"error":"no message Quotes of IBM"}"#);
    expect(get(web, "/latest/Orders/AAPL"), 404, r#"{"error":"no message Orders here"}"#);
    expect(get(web, "/latest/Orders"), 404, r#"{"error":"no message Orders here"}"#);
    // By the ID of the symbol: only in a table that MainSymbol doesn't tell apart
    expect(get(web, "/latest/Quotes/0"), 404, r#"{"error":"no message Quotes of 0"}"#);

    // What is refused, and nothing of it published
    expect(post(web, "/publish/Trades/AAPL", "{}"), 404, r#"{"error":"no message Trades here"}"#);
    expect(post(web, "/publish/Orders/IBM", "{}"), 404, r#"{"error":"unknown symbol IBM"}"#);
    let not_json =
        |why: &str| format!(r#"{{"error":"the body is the JSON of a message, or an array of them: {why}"}}"#);
    expect(post(web, "/publish/Orders/AAPL", "[1"), 400, &not_json("wrong JSON at 2: expected , or ]"));
    expect(post(web, "/publish/Orders/AAPL", "7"), 400, &not_json("7 is neither an object nor an array"));
    expect(post(web, "/publish/Orders/AAPL", "[{}, 1]"), 400, &not_json("[1]: 1 is not an object"));
    let reply = post_bytes(web, "/publish/Orders/AAPL", b"{\"order_id\": \"\xff\"}");
    assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
    let utf8 = not_json("invalid utf-8 sequence of 1 bytes from index 14");
    assert!(reply.ends_with(&format!("{utf8}\n")), "{reply}");
    let reply = post(web, "/publish/Orders/AAPL", r#"{"order_id": 1, "size": 2}"#);
    expect(reply, 400, r#"{"error":"size: no such field in trading.Order"}"#);
    let reply = post(web, "/publish/Orders/AAPL", r#"[{"order_id": 1}, {"qty": -1}]"#);
    expect(reply, 400, r#"{"error":"[1] qty: -1 is not an unsigned integer"}"#);
    let three = r#"{"levels": [{}, {}, {}]}"#;
    expect(
        post(web, "/publish/Book/AAPL", three),
        400,
        r#"{"error":"levels: 3 elements, the capacity is 2"}"#,
    );
    expect(get(web, "/publish"), 404, r#"{"error":"POST a message to its name, or open a WebSocket here"}"#);
    assert_eq!(ORDERS.lock().unwrap().len(), 11);
    engine.stop().unwrap();
}

#[test]
fn many_clients_at_once() {
    let _serial = serial();
    let mut engine = engine(PUBLISHING, &["AAPL"]);
    let web = address(&mut engine, 0);
    const CLIENTS: u64 = 4;
    const EACH: u64 = 50;
    let clients: Vec<_> = (0..CLIENTS)
        .map(|client| {
            std::thread::spawn(move || {
                for i in 0..EACH {
                    let body = format!(r#"{{"order_id": {}, "qty": {client}}}"#, client * 1000 + i);
                    expect(post(web, "/publish/Orders/AAPL", &body), 200, r#"{"published":1}"#);
                }
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
    let orders = ORDERS.lock().unwrap();
    assert_eq!(orders.len() as u64, CLIENTS * EACH);
    // The requests of a client come in its order
    for client in 0..CLIENTS {
        let ids: Vec<u64> =
            orders.iter().filter(|order| u64::from(order.2) == client).map(|order| order.1).collect();
        assert_eq!(ids, (0..EACH).map(|i| client * 1000 + i).collect::<Vec<_>>());
    }
    drop(orders);
    engine.stop().unwrap();
}

/// On the engine's thread, the server publishes when the program polls it, and when it closes
#[test]
fn on_the_engine_thread() {
    let _serial = serial();
    let config = "
symbols: [{ type: main, capacity: 8 }] # those of the recorder
nodes:
  - { type: OrderRecorder, name: recorder }
  - type: HttpServer
    name: web
    params:
      listeners: [{ http: '127.0.0.1:0' }]
      plugins: [{ type: MsgPublisher, path: /, messages: { Orders: trading.Order } }]
";
    let mut engine = engine(config, &[]);
    let web = address(&mut engine, 0);
    let client = std::thread::spawn(move || post(web, "/Orders", r#"{"order_id": 1}"#));
    while !client.is_finished() {
        engine.poll();
    }
    expect(client.join().unwrap(), 200, r#"{"published":1}"#);

    // The messages of a WebSocket are read while the first waits: one turn of the thread publishes them all
    let socket = std::thread::spawn(move || {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        common::runtime().block_on(async move {
            let mut socket = common::web_socket(web, false, "/", &[]).await.unwrap().1.expect("accepted");
            for id in 3..6 {
                let message = format!(r#"{{"message":"Orders","data":{{"order_id":{id}}}}}"#);
                socket.send(Message::text(message)).await.unwrap();
            }
            let mut answers = Vec::new();
            for _ in 0..3 {
                answers.push(socket.next().await.unwrap().unwrap().into_text().unwrap().to_string());
            }
            answers
        })
    });
    std::thread::sleep(Duration::from_millis(300));
    engine.poll();
    assert_eq!(ORDERS.lock().unwrap().len(), 4);
    while !socket.is_finished() {
        engine.poll();
    }
    assert_eq!(socket.join().unwrap(), [r#"{"published":1}"#; 3]);

    // Nobody polls: the request waits until the server closes
    let client = std::thread::spawn(move || post(web, "/Orders", r#"{"order_id": 2}"#));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(ORDERS.lock().unwrap().len(), 4);
    let start = Instant::now();
    engine.stop().unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    expect(client.join().unwrap(), 200, r#"{"published":1}"#);
    let ids: Vec<u64> = ORDERS.lock().unwrap().iter().map(|order| order.1).collect();
    assert_eq!(ids, [1, 3, 4, 5, 2]);
}

/// The column of the first `part` in the line `line` of a config, from 1
fn column(config: &str, line: usize, part: &str) -> usize {
    config.lines().nth(line - 1).unwrap().find(part).unwrap() + 1
}

#[test]
fn errors_of_msg_publisher_and_lvc() {
    let _serial = serial();
    let config = |plugin: &str| {
        format!(
            "symbols: [{{type: main, capacity: 4}}]\nnodes:\n  - type: HttpServer\n    name: web\n    thread: web\n    \
             params: {{listeners: [{{http: '127.0.0.1:0'}}], plugins: [{plugin}]}}"
        )
    };
    let at = |plugin: &str, part: &str, message: &str| {
        let config = config(plugin);
        format!("node web, new: a.yaml:6:{}: {message}", column(&config, 6, part))
    };
    let cases = [
        (
            "{type: MsgPublisher}",
            "{type",
            "MsgPublisher needs messages: the names it publishes and their types",
        ),
        (
            "{type: MsgPublisher, messages: {}}",
            "{}}",
            "messages: give the names it publishes, e.g. Orders: trading.Order",
        ),
        (
            "{type: MsgPublisher, messages: [Orders]}",
            "[Orders]",
            "messages: a map from message names to their types",
        ),
        (
            "{type: MsgPublisher, messages: {Orders: trading.Nope}}",
            "trading.Nope",
            "unknown message type trading.Nope",
        ),
        (
            "{type: MsgPublisher, messages: {Orders: trading.Order}, symbols: nope}",
            "nope",
            "unknown symbol type nope",
        ),
        (
            "{type: MsgPublisher, messages: {Orders: trading.Order}, symbol: main}",
            "main",
            "unknown key symbol in a plugin MsgPublisher: type, path, roles, messages, symbols",
        ),
        (
            "{type: Lvc, symbols: main}",
            "{type",
            "Lvc needs messages: a list of the names that LVC nodes keep",
        ),
        (
            "{type: Lvc, messages: [], symbols: main}",
            "[]",
            "Lvc needs messages: a list of the names that LVC nodes keep",
        ),
        (
            "{type: Lvc, messages: Quotes, symbols: main}",
            "Quotes",
            "Lvc needs messages: a list of the names that LVC nodes keep",
        ),
        ("{type: Lvc, messages: [Quotes]}", "{type", "Lvc needs symbols: the symbol type of the LVC nodes"),
        (
            "{type: Lvc, messages: [Quotes, Quotes], symbols: main}",
            "Quotes]",
            "the message Quotes is there twice",
        ),
    ];
    for (plugin, part, message) in cases {
        assert_eq!(error(&config(plugin)), at(plugin, part, message), "{plugin}");
    }
    // At the start
    let book = config("{type: MsgPublisher, messages: {Book: md.Book}}");
    let no_capacity =
        "message Book has no capacity for its array levels: give it in the config or to the publisher";
    assert_eq!(error(&book), no_capacity);
    let lvc = config("{type: Lvc, messages: [Quotes], symbols: main}");
    assert_eq!(error(&lvc), "node web reads Quotes from an LVC: no LVC of the config keeps it");
}

#[test]
fn symbols_plugin() {
    let _serial = serial();
    let config = "
symbols:
  - { type: main, capacity: 3 }
  - { type: test.Stock, capacity: 4, maxDims: [2] }
nodes:
  - type: HttpServer
    name: web
    params:
      threads: 2
      listeners: [{ http: '127.0.0.1:0' }]
      plugins:
        - { type: Symbols, path: /symbols, symbols: [main, test.Stock], maxList: 2 }
        - { type: Symbols, path: /admin, symbols: test.Stock, operations: [create] }
        - { type: Symbols, path: /names, symbols: main, operations: create }
";
    let mut engine = engine(config, &["AAPL", "MSFT"]);
    let web = address(&mut engine, 0);

    // info
    expect(
        get(web, "/symbols"),
        200,
        concat!(
            r#"[{"type":"main","version":1,"parents":[],"identity":"main","size":2,"capacity":3,"arrays":{}},"#,
            r#"{"type":"test.Stock","version":1,"parents":["main"],"identity":"main","size":0,"capacity":4,"#,
            r#""arrays":{"listings":2}}]"#
        ),
    );
    expect(
        get(web, "/symbols/test.Stock"),
        200,
        concat!(
            r#"{"type":"test.Stock","version":1,"parents":["main"],"identity":"main","size":0,"capacity":4,"#,
            r#""arrays":{"listings":2}}"#
        ),
    );
    expect(get(web, "/symbols/nope"), 404, r#"{"error":"no symbol table nope here"}"#);

    // list, get, find
    expect(
        get(web, "/symbols/main/symbols"),
        200,
        r#"{"size":2,"symbols":[{"id":0,"symbol":{"name":"AAPL"}},{"id":1,"symbol":{"name":"MSFT"}}]}"#,
    );
    expect(
        get(web, "/symbols/main/symbols?limit=1"),
        200,
        r#"{"size":2,"symbols":[{"id":0,"symbol":{"name":"AAPL"}}],"next":1}"#,
    );
    expect(
        get(web, "/symbols/main/symbols?from=1&limit=5"),
        200,
        r#"{"size":2,"symbols":[{"id":1,"symbol":{"name":"MSFT"}}]}"#,
    );
    expect(get(web, "/symbols/main/symbols?from=7"), 200, r#"{"size":2,"symbols":[]}"#);
    let numbers = r#"{"error":"from and limit are numbers"}"#;
    expect(get(web, "/symbols/main/symbols?limit=x"), 400, numbers);
    expect(get(web, "/symbols/main/symbols?from=-1"), 400, numbers);
    expect(get(web, "/symbols/main/symbols?from="), 400, numbers);
    expect(get(web, "/symbols/main/symbols/MSFT"), 200, r#"{"id":1,"symbol":{"name":"MSFT"}}"#);
    expect(get(web, "/symbols/main/ids/0"), 200, r#"{"id":0,"symbol":{"name":"AAPL"}}"#);
    expect(get(web, "/symbols/main/symbols/IBM"), 404, r#"{"error":"no symbol IBM in main"}"#);
    expect(get(web, "/symbols/main/ids/2"), 404, r#"{"error":"no symbol 2 in main"}"#);
    expect(get(web, "/symbols/main/ids/x"), 404, r#"{"error":"no symbol x in main"}"#);
    expect(get(web, "/symbols/main/ids/+1"), 404, r#"{"error":"no symbol +1 in main"}"#);
    expect(post(web, "/symbols/main/find", r#"{"name": "MSFT"}"#), 200, r#"{"id":1}"#);
    let two = r#"[{"name": "IBM"}, {"name": "AAPL"}]"#;
    expect(post(web, "/symbols/main/find", two), 200, r#"[{"id":null},{"id":0}]"#);
    expect(
        post(web, "/symbols/main/find", r#"{"name": "IBM"}"#),
        404,
        r#"{"error":"no such symbol in main"}"#,
    );
    assert_eq!(post(web, "/symbols/main/symbols", r#"{"name": "IBM"}"#).status, 404, "create is not on");
    assert_eq!(get(web, "/admin/test.Stock").status, 404, "info is not on");

    // create: with the arrays, once
    let stocks = concat!(
        r#"[{"h": {"name": "AAPL"}, "currency": 840, "listings": [{"venue": 3, "lot": 100}]}, "#,
        r#"{"h": {"name": "AAPL"}, "currency": 1}]"#
    );
    let created = r#"[{"id":0,"created":true},{"id":0,"created":false}]"#;
    expect(post(web, "/admin/test.Stock/symbols", stocks), 200, created);
    let aapl = r#"{"id":0,"symbol":{"h":{"name":"AAPL"},"currency":840,"listings":[{"venue":3,"lot":100}]}}"#;
    expect(get(web, "/symbols/test.Stock/symbols/AAPL"), 200, aapl);
    let msft = r#"{"h": {"name": "MSFT"}}"#;
    expect(post(web, "/admin/test.Stock/symbols", msft), 200, r#"{"id":1,"created":true}"#);
    let msft = r#"{"h": {"name": "MSFT"}, "currency": 5}"#;
    expect(post(web, "/symbols/test.Stock/find", msft), 200, r#"{"id":1}"#);
    // The levels of the fields it names are filled: MSFT has its name only
    let stocks = engine.symbol_table::<Flex<StockSym>>().unwrap();
    assert_eq!((stocks.filled(SymbolId(0)), stocks.filled(SymbolId(1))), (true, false));

    // Room for one more: all or none
    let room = |n: u64, of: u64| {
        format!(r#"{{"error":"the symbol table main has room for {n} symbols, not {of}"}}"#)
    };
    expect(post(web, "/names/main/symbols", r#"[{"name": "IBM"}, {"name": "ORCL"}]"#), 507, &room(1, 2));
    expect(
        post(web, "/names/main/symbols", r#"[{"name": "MSFT"}, {"name": "IBM"}, {"name": "IBM"}]"#),
        200,
        r#"[{"id":1,"created":false},{"id":2,"created":true},{"id":2,"created":false}]"#,
    );
    expect(post(web, "/names/main/symbols", r#"{"name": "ORCL"}"#), 507, &room(0, 1));
    expect(
        get(web, "/symbols/main/symbols?from=1"),
        200,
        r#"{"size":3,"symbols":[{"id":1,"symbol":{"name":"MSFT"}},{"id":2,"symbol":{"name":"IBM"}}]}"#,
    );
    // At most maxList
    expect(
        get(web, "/symbols/main/symbols?limit=5"),
        200,
        r#"{"size":3,"symbols":[{"id":0,"symbol":{"name":"AAPL"}},{"id":1,"symbol":{"name":"MSFT"}}],"next":2}"#,
    );

    // Bodies that are not symbols add none
    let not_json =
        |why: &str| format!(r#"{{"error":"the body is the JSON of a symbol, or an array of them: {why}"}}"#);
    expect(post(web, "/names/main/symbols", "7"), 400, &not_json("7 is neither an object nor an array"));
    expect(post(web, "/names/main/symbols", "[1]"), 400, &not_json("[0]: 1 is not an object"));
    let reply = post_bytes(web, "/names/main/symbols", b"{\"name\": \"\xff\"}");
    assert!(reply.starts_with("HTTP/1.1 400 "), "{reply}");
    assert!(reply.ends_with("{\"error\":\"the body is the JSON of a symbol: not UTF-8\"}\n"), "{reply}");
    let reply =
        post(web, "/admin/test.Stock/symbols", r#"[{"h": {"name": "X"}}, {"h": {"name": "Y"}, "size": 1}]"#);
    expect(reply, 400, r#"{"error":"[1] size: no such field in test.Stock"}"#);
    let three = r#"{"h": {"name": "Z"}, "listings": [{}, {}, {}]}"#;
    expect(
        post(web, "/admin/test.Stock/symbols", three),
        400,
        r#"{"error":"listings: 3 elements, the capacity is 2"}"#,
    );
    expect(
        get(web, "/symbols/test.Stock/symbols"),
        200,
        concat!(
            r#"{"size":2,"symbols":[{"id":0,"symbol":{"h":{"name":"AAPL"},"currency":840,"listings":[{"venue":3,"#,
            r#""lot":100}]}},{"id":1,"symbol":{"h":{"name":"MSFT"},"currency":0,"listings":[]}}]}"#
        ),
    );
    // A node that knows its currency fills it
    let key = StockSym { h: MainSymbol::new("MSFT").unwrap(), currency: 5, ..bytemuck::Zeroable::zeroed() };
    assert_eq!(stocks.get_index(&key), Ok(SymbolId(1)));
    assert_eq!((stocks.filled(SymbolId(1)), stocks.at(SymbolId(1)).currency), (true, 5));
    engine.stop().unwrap();
}

#[test]
fn errors_of_symbols() {
    let _serial = serial();
    let config = |plugin: &str| {
        format!(
            "symbols: [{{type: main, capacity: 4}}, {{type: test.Bare, capacity: 4}}]\nnodes:\n  - type: HttpServer\n    \
             name: web\n    params: {{listeners: [{{http: '127.0.0.1:0'}}], plugins: [{plugin}]}}"
        )
    };
    let at = |plugin: &str, part: &str, message: &str| {
        let config = config(plugin);
        format!("node web, new: a.yaml:5:{}: {message}", column(&config, 5, part))
    };
    let cases = [
        ("{type: Symbols}", "{type", "Symbols needs symbols: the symbol types whose tables it serves"),
        ("{type: Symbols, symbols: nope}", "nope", "unknown symbol type nope"),
        ("{type: Symbols, symbols: test.Stock}", "test.Stock", "symbol type test.Stock is not activated"),
        (
            "{type: Symbols, symbols: test.Bare}",
            "test.Bare",
            "the symbol type test.Bare has no fields: its symbols have no JSON",
        ),
        ("{type: Symbols, symbols: [main, main]}", "main]", "the symbol type main is there twice"),
        (
            "{type: Symbols, symbols: main, operations: [get, delete]}",
            "delete",
            "unknown operation delete: info, list, get, find or create",
        ),
        ("{type: Symbols, symbols: main, maxList: 0}", "0}", "maxList is at least 1"),
        (
            "{type: Symbols, symbols: main, maxlist: 3}",
            "3}",
            "unknown key maxlist in a plugin Symbols: type, path, roles, symbols, operations, maxList",
        ),
    ];
    for (plugin, part, message) in cases {
        assert_eq!(error(&config(plugin)), at(plugin, part, message), "{plugin}");
    }
    assert_eq!(
        error(&config("{type: Symbols, symbols: main, operations: [info, create], maxList: 10}")),
        "no error"
    );
}

/// The SymbolIdOf fields of messages and symbols are the names of their symbols, both ways
#[test]
fn symbol_ids_as_text() {
    let _serial = serial();
    let mut engine = engine(
        "
tables:
  - { name: stocks, rows: [{ name: AAPL }, { name: MSFT }] }
symbols:
  - { type: main, capacity: 8, table: stocks }
  - { type: test.Leg, capacity: 8 }
nodes:
  - { type: LVC, name: latest, params: { symbols: main, messages: [Hedges] } }
  - type: HttpServer
    name: web
    thread: web
    params:
      listeners: [{ http: '127.0.0.1:0' }]
      plugins:
        - { type: MsgPublisher, path: /publish, symbols: main, messages: { Hedges: test.Hedge } }
        - { type: Lvc, path: /latest, messages: [Hedges], symbols: main }
        - { type: Symbols, path: /symbols, symbols: test.Leg, operations: [create, get] }
  - type: HttpServer
    name: stream
    thread: stream
    params:
      listeners: [{ http: '127.0.0.1:0' }]
      plugins: [{ type: MsgSubscriber, path: /stream, messages: [Hedges], symbols: main }]
",
        &[],
    );
    let web = address(&mut engine, 0);
    let stream = engine.with_node("stream", |server: &HttpServer| server.addresses()[0]).unwrap();

    expect(post(web, "/publish/Hedges/AAPL", r#"{"with": "MSFT", "qty": 5}"#), 200, r#"{"published":1}"#);
    let latest = r#"{"symbol":"AAPL","version":1,"message":{"with":"MSFT","qty":5}}"#;
    expect(get(web, "/latest/Hedges/AAPL"), 200, latest);
    let mut reply = get(stream, "/stream/poll?after=0&timeout=1");
    for _ in 0..50 {
        if reply.body.contains("\"seq\":1,") {
            break;
        }
        reply = get(stream, "/stream/poll?after=0&timeout=1");
    }
    let event = r#"{"seq":1,"message":"Hedges","symbol":"AAPL","data":{"with":"MSFT","qty":5}}"#;
    assert_eq!(reply.body, format!("{{\"seq\":1,\"events\":[{event}]}}\n"));
    let reply = post(web, "/publish/Hedges/AAPL", r#"{"with": "IBM", "qty": 6}"#);
    expect(reply, 400, r#"{"error":"with: no symbol IBM in the table main"}"#);

    let leg = r#"{"h": {"name": "L1"}, "of": "AAPL"}"#;
    expect(post(web, "/symbols/test.Leg/symbols", leg), 200, r#"{"id":0,"created":true}"#);
    assert_eq!(engine.symbol_table::<LegSym>().unwrap().at(SymbolId(0)).of.id, SymbolId(0));
    let symbol = r#"{"id":0,"symbol":{"h":{"name":"L1"},"of":"AAPL"}}"#;
    expect(get(web, "/symbols/test.Leg/symbols/L1"), 200, symbol);
    engine.stop().unwrap();
}

/// The plugin Table: the cases of `HttpServer_test.cpp`, and a cell of each type
#[test]
fn table_plugin() {
    let _serial = serial();
    let config = r#"
tables:
  - name: venues
    rows:
      - { code: XNYS, name: NYSE, country: US, lot: 100 }
      - { code: XLON, name: "LSE \"main\"", country: GB }
      - { code: XNAS, name: Nasdaq, country: US, lot: 1 }
  - name: types
    rows:
      - { flag: true, int: -3, uint: 7, float: 0.25, at: '2025-12-20T10:00:00Z', window: 1500ms }
      - { flag: false, int: 0, uint: 0, float: 1e300, at: '1970-01-01T00:00:00Z', window: 0s }
      - { float: nan }
      - { float: -inf }
    types: { uint: uint, float: float, at: timestamp, window: duration }
  - { name: empty, rows: [] }
nodes:
  - type: HttpServer
    name: web
    params:
      listeners: [{ http: '127.0.0.1:0' }]
      plugins:
        - type: Table
          path: /ref
          queries:
            venues: venues
            byCountry: { table: venues, key: [country], columns: [code, lot] }
            one: { table: venues, key: [country, code], columns: name }
            types: types
            empty: empty
"#;
    let mut engine = engine(config, &[]);
    let web = address(&mut engine, 0);
    expect(
        get(web, "/ref/venues"),
        200,
        concat!(
            r#"[{"code":"XNYS","name":"NYSE","country":"US","lot":100},"#,
            r#"{"code":"XLON","name":"LSE \"main\"","country":"GB","lot":null},"#,
            r#"{"code":"XNAS","name":"Nasdaq","country":"US","lot":1}]"#
        ),
    );
    expect(
        get(web, "/ref/byCountry?country=US"),
        200,
        r#"[{"code":"XNYS","lot":100},{"code":"XNAS","lot":1}]"#,
    );
    expect(get(web, "/ref/byCountry?country=FR"), 200, "[]");
    expect(get(web, "/ref/one?code=XLON&country=GB"), 200, r#"[{"name":"LSE \"main\""}]"#);
    expect(get(web, "/ref/one?country=G%42&code=XL%4FN"), 200, r#"[{"name":"LSE \"main\""}]"#);
    expect(get(web, "/ref/byCountry"), 400, r#"{"error":"the query byCountry needs the parameter country"}"#);
    expect(get(web, "/ref/one?country=GB"), 400, r#"{"error":"the query one needs the parameter code"}"#);
    expect(get(web, "/ref/drop%20table"), 404, r#"{"error":"no query drop table here"}"#);
    expect(
        get(web, "/ref/types"),
        200,
        concat!(
            r#"[{"flag":true,"int":-3,"uint":7,"float":0.25,"at":"2025-12-20T10:00:00Z","#,
            r#""window":"1.5s"},"#,
            r#"{"flag":false,"int":0,"uint":0,"float":1e+300,"at":"1970-01-01T00:00:00Z","window":"0s"},"#,
            r#"{"flag":null,"int":null,"uint":null,"float":null,"at":null,"window":null},"#,
            r#"{"flag":null,"int":null,"uint":null,"float":null,"at":null,"window":null}]"#
        ),
    );
    expect(get(web, "/ref/empty"), 200, "[]");
    engine.stop().unwrap();
}

#[test]
fn errors_of_table() {
    let _serial = serial();
    let config = |plugin: &str| {
        format!(
            "tables: [{{name: t, rows: [{{a: 1}}]}}]\nnodes:\n  - type: HttpServer\n    name: web\n    params: \
             {{listeners: [{{http: '127.0.0.1:0'}}], plugins: [{plugin}]}}"
        )
    };
    let at = |plugin: &str, part: &str, message: &str| {
        let config = config(plugin);
        format!("node web, new: a.yaml:5:{}: {message}", column(&config, 5, part))
    };
    let needs = "Table needs queries: a map of names to a table, {table, key, columns} or {sql, params}";
    let not_a_query = "a query is a table, {table, key, columns} or {sql, params}";
    let cases = [
        ("{type: Table}", "{type", needs),
        ("{type: Table, queries: {}}", "{}", needs),
        ("{type: Table, queries: [t]}", "[t]", needs),
        ("{type: Table, queries: {a: nope}}", "nope", "no table nope: add it to tables"),
        ("{type: Table, queries: {a: {table: t, key: [b]}}}", "b]", "the table t has no column b"),
        ("{type: Table, queries: {a: {table: t, columns: [a, c]}}}", "c]", "the table t has no column c"),
        (
            "{type: Table, queries: {a: {table: t, where: x}}}",
            "x}",
            "unknown key where in a query of a table: table, key, columns",
        ),
        ("{type: Table, queries: {a: 1}}", "1}", not_a_query),
        ("{type: Table, queries: {a: [1]}}", "[1]", not_a_query),
        ("{type: Table, queries: {a: {key: a}}}", "{key", not_a_query),
        (
            "{type: Table, queries: {a: {sql: 'SELECT 1', params: [x], limit: 1}}}",
            "1}",
            "unknown key limit in a query of SQL: sql, params",
        ),
        (
            "{type: Table, queries: {a: {sql: 'SELECT 1', params: [[x]]}}}",
            "[x]",
            "invalid type: sequence, expected a string",
        ),
        (
            "{type: Table, querys: {a: t}}",
            "{a",
            "unknown key querys in a plugin Table: type, path, roles, queries",
        ),
    ];
    for (plugin, part, message) in cases {
        assert_eq!(error(&config(plugin)), at(plugin, part, message), "{plugin}");
    }
    assert_eq!(
        error(&config("{type: Table, queries: {a: t, b: {table: t, key: a, columns: a}}}")),
        "no error"
    );
    let sql = "{type: Table, queries: {a: {sql: 'SELECT $1', params: x}}}";
    assert_eq!(error(&config(sql)), "no error");
    let need = "sql needs DuckDB: a registry with its database, from nodenative::duckdb::add_to() or \
                Registry::collect() with the feature duckdb of nodenative";
    assert_eq!(error_in(registry_without_duckdb(), &config(sql)), at(sql, "'SELECT", need));
}

/// The plugin Table with SQL: the parameters of a request are the values of `$1`, `$2`..., never SQL; the files of a
/// query are relative to the folder of the config
#[test]
fn table_plugin_sql() {
    let _serial = serial();
    let dir = std::env::temp_dir().join(format!("nn-http-sql-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("ticks.csv"), "venue,tick\nXNYS,0.01\nXLON,0.5\n").unwrap();
    let config = r#"
tables:
  - name: fees
    rows:
      - { venue: XNYS, tier: 1, fee: 0.25 }
      - { venue: XNYS, tier: 2, fee: 0.5 }
      - { venue: XLON, tier: 1, fee: 1.5 }
nodes:
  - type: HttpServer
    name: web
    params:
      threads: 2
      listeners: [{ http: '127.0.0.1:0' }]
      plugins:
        - type: Table
          path: /ref
          queries:
            fees:
              sql: SELECT tier, fee FROM fees WHERE venue = $1 AND tier >= $2 ORDER BY tier
              params: [venue, tier]
            count: { sql: SELECT count(*) AS n FROM fees }
            venue: { sql: SELECT DISTINCT venue FROM fees WHERE venue = $1, params: venue }
            ticks: { sql: "SELECT * FROM read_csv('ticks.csv') ORDER BY venue" }
            types:
              sql: >-
                SELECT NULL::INTEGER AS none, true AS yes, 'nan'::DOUBLE AS nan,
                TIMESTAMP '2025-12-20 10:00:00' AS at, INTERVAL 1500 MILLISECONDS AS window, 'it''s' AS text
            two: { sql: "SELECT $1 AS a, $2 AS b", params: a }
"#;
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, &dir.join("a.yaml").to_string_lossy()).unwrap()).unwrap();
    engine.start().unwrap();
    let web = address(&mut engine, 0);
    let xnys = r#"[{"tier":1,"fee":0.25},{"tier":2,"fee":0.5}]"#;
    expect(get(web, "/ref/fees?venue=XNYS&tier=1"), 200, xnys);
    expect(get(web, "/ref/fees?tier=2&venue=XNYS"), 200, r#"[{"tier":2,"fee":0.5}]"#);
    expect(get(web, "/ref/fees?venue=it%27s&tier=1"), 200, "[]");
    // A value that isn't a number: not SQL
    let refused = get(web, "/ref/fees?venue=XNYS&tier=0%20OR%201%3D1");
    assert_eq!(refused.status.as_u16(), 400, "{}", refused.body);
    assert!(
        refused.body.starts_with(r#"{"error":"#) && refused.body.contains("0 OR 1=1"),
        "{}",
        refused.body
    );
    expect(get(web, "/ref/fees?venue=XNYS"), 400, r#"{"error":"the query fees needs the parameter tier"}"#);
    expect(get(web, "/ref/count"), 200, r#"[{"n":3}]"#);
    expect(get(web, "/ref/venue?venue=XLON"), 200, r#"[{"venue":"XLON"}]"#);
    expect(get(web, "/ref/ticks"), 200, r#"[{"venue":"XLON","tick":0.5},{"venue":"XNYS","tick":0.01}]"#);
    expect(
        get(web, "/ref/types"),
        200,
        r#"[{"none":null,"yes":true,"nan":null,"at":"2025-12-20T10:00:00Z","window":"1.5s","text":"it's"}]"#,
    );
    expect(
        get(web, "/ref/two?a=1"),
        400,
        r#"{"error":"the query has 2 parameters, and 1 values are given"}"#,
    );
    expect(get(web, "/ref/nope"), 404, r#"{"error":"no query nope here"}"#);
    // Clients at once: one query at a time, each its answer
    let clients: Vec<_> = (0..4)
        .map(|_| {
            std::thread::spawn(move || {
                for _ in 0..10 {
                    expect(get(web, "/ref/fees?venue=XNYS&tier=1"), 200, xnys);
                }
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
    engine.stop().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
