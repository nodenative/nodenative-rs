//! BasicAuth: the users of a table, their passwords, and the roles of the plugins after it

use std::sync::Arc;
use std::time::Instant;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http::StatusCode;
use nodenative::config::parse_yaml;
use nodenative::http::{
    HttpPlugin, PASSWORD_ITERATIONS, PluginContext, Routes, add_nodes, hash_password, text, token_hash,
};
use nodenative::{Engine, NodeResult, Registry};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

mod common;

use common::*;

/// Answers with the user: `name roles by scheme`, or `nobody`
struct WhoAmI;

impl HttpPlugin for WhoAmI {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/who", |request| async move {
            let who = match request.principal() {
                Some(user) => format!("{} {} by {}", user.name, user.roles.join(","), user.scheme),
                None => "nobody".into(),
            };
            text(StatusCode::OK, who)
        })?;
        Ok(())
    }
}

nodenative::http::register_http_plugin!(WhoAmI);

/// A config of these tables and an HttpServer `web` with these plugins
fn config(tables: &str, plugins: &str) -> String {
    config_with(tables, HTTP, plugins)
}

/// The same with these listeners
fn config_with(tables: &str, listeners: &str, plugins: &str) -> String {
    format!(
        "{tables}nodes:\n  - {{ type: HttpServer, name: web, params: {{ {listeners}, plugins: [{plugins}] }} }}\n"
    )
}

/// The users table: alice (admin, trader) and bob (sales) with passwords, carol without
fn users(alice: &str, bob: &str) -> String {
    format!(
        "tables:\n  - name: users\n    rows:\n\
         \x20     - {{ name: alice, roles: 'admin, trader', password: '{alice}' }}\n\
         \x20     - {{ name: bob, roles: sales, password: '{bob}' }}\n\
         \x20     - {{ name: carol }}\n"
    )
}

fn start(config: &str) -> Engine {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The error of a config, and where it says `at` is: `a.yaml:line:column` of its last line with `at`
fn error(config: &str, at: &str) -> (String, String) {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let error = Engine::new(registry)
        .configure(&parse_yaml(config, "a.yaml").unwrap())
        .expect_err(config)
        .to_string();
    // The last line: the node's, after the tables
    let (line, text) = config.lines().enumerate().filter(|(_, line)| line.contains(at)).last().unwrap();
    (error, format!("node web, new: a.yaml:{}:{}: ", line + 1, text.find(at).unwrap() + 1))
}

fn basic(credentials: &str) -> String {
    format!("Basic {}", STANDARD.encode(credentials))
}

const PLUGINS: &str = "{ type: BasicAuth }, { type: WhoAmI, path: /admin, roles: [admin] }, { type: WhoAmI }";

#[test]
fn users_and_passwords() {
    let mut engine =
        start(&config(&users(&hash_password(b"alice pw", 1000), &hash_password(b"bob:pw", 1000)), PLUGINS));
    let web = address(&mut engine, 0);
    let ask = |path: &str, authorization: Option<&str>| {
        let headers: Vec<(&str, &str)> =
            authorization.map(|value| ("authorization", value)).into_iter().collect();
        send(web, false, "GET", path, &headers, "")
    };
    let challenge = "Basic realm=\"web\", charset=\"UTF-8\"";
    // Without credentials: to the next plugins, and 401 where a role is needed
    assert_eq!(ask("/who", None).body, "nobody");
    let anonymous = ask("/admin/who", None);
    assert_eq!(
        (anonymous.status, anonymous.headers["www-authenticate"].to_str().unwrap()),
        (StatusCode::UNAUTHORIZED, challenge)
    );
    // The user and its roles, twice: the second from the cache
    let alice = basic("alice:alice pw");
    for _ in 0..2 {
        assert_eq!(ask("/admin/who", Some(&alice)).body, "alice admin,trader by Basic");
    }
    assert_eq!(ask("/who", Some(&alice)).body, "alice admin,trader by Basic");
    // The scheme's name in any case, the password after the first colon
    let bob = format!("bAsIc {}", STANDARD.encode("bob:bob:pw"));
    assert_eq!(ask("/who", Some(&bob)).body, "bob sales by Basic");
    // Without the role: 403
    let forbidden = ask("/admin/who", Some(&bob));
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    assert!(!forbidden.headers.contains_key("www-authenticate"));
    // Another scheme: not for BasicAuth
    assert_eq!(ask("/who", Some("Bearer abc")).body, "nobody");
    // Wrong credentials: 401 with the challenge, even where no role is needed
    let wrong = [
        basic("alice:bob:pw"),
        basic("alice:"),
        basic("dave:alice pw"),
        basic("carol:"),
        basic("carol:x"),
        basic("alice"),
        "Basic !!!".into(),
        format!("Basic {}", STANDARD.encode(b"\xff:alice pw")),
    ];
    for authorization in &wrong {
        let reply = ask("/who", Some(authorization));
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{authorization}");
        assert_eq!(reply.headers["www-authenticate"], challenge);
    }
    engine.stop().unwrap();
}

/// PBKDF2 once for a user, and as long for a user that is not there: the time doesn't tell which users exist
#[test]
fn checked_credentials_are_cached() {
    let slow = hash_password(b"pw", PASSWORD_ITERATIONS);
    let mut engine = start(&config(&users(&slow, &slow), PLUGINS));
    let web = address(&mut engine, 0);
    let ask = |credentials: &str, status: StatusCode| {
        let begin = Instant::now();
        let reply = send(web, false, "GET", "/who", &[("authorization", &basic(credentials))], "");
        assert_eq!(reply.status, status, "{credentials}");
        begin.elapsed()
    };
    // A request first, so that the times below are those of PBKDF2, not of the first connection
    assert_eq!(send(web, false, "GET", "/who", &[], "").status, StatusCode::OK);
    let (first, second) = (ask("alice:pw", StatusCode::OK), ask("alice:pw", StatusCode::OK));
    assert!(second * 4 < first, "PBKDF2 once: {first:?}, then {second:?}");
    // The faster of two known users: one of them may have waited for a busy machine
    let known = first.min(ask("bob:pw", StatusCode::OK));
    for unknown in ["dave:pw", "carol:pw", "alice:wrong", "alice:wrong"] {
        let time = ask(unknown, StatusCode::UNAUTHORIZED);
        assert!(time * 2 > known, "{unknown}: {time:?}, a known user {known:?}");
    }
    engine.stop().unwrap();
}

#[test]
fn realms_and_tables() {
    let hash = hash_password(b"pw", 1000);
    let staff = users(&hash, &hash).replace("name: users", "name: staff");
    let plugins =
        "{ type: BasicAuth, users: staff, realm: 'the \"desk\" \\ 2' }, { type: WhoAmI, roles: '*' }";
    let mut engine = start(&config(&staff, plugins));
    let web = address(&mut engine, 0);
    let reply = send(web, false, "GET", "/who", &[], "");
    assert_eq!(reply.headers["www-authenticate"], r#"Basic realm="the \"desk\" \\ 2", charset="UTF-8""#);
    assert_eq!(
        send(web, false, "GET", "/who", &[("authorization", &basic("bob:pw"))], "").body,
        "bob sales by Basic"
    );
    // Not only ASCII: on the 401 of the server and on the plugin's own
    let mut engine = start(&config(&staff, &plugins.replace("the \"desk\" \\ 2", "Börse")));
    let web = address(&mut engine, 0);
    let challenge = "Basic realm=\"Börse\", charset=\"UTF-8\"".as_bytes();
    assert_eq!(send(web, false, "GET", "/who", &[], "").headers["www-authenticate"].as_bytes(), challenge);
    let wrong = send(web, false, "GET", "/who", &[("authorization", &basic("bob:x"))], "");
    assert_eq!(wrong.headers["www-authenticate"].as_bytes(), challenge);
    engine.stop().unwrap();
}

#[test]
fn config_errors() {
    let hash = hash_password(b"pw", 1000);
    let check = |config: &str, at: &str, message: &str| {
        let (error, place) = error(config, at);
        assert_eq!(error, format!("{place}{message}"), "{config}");
    };
    check(&config("", "{ type: BasicAuth }"), "{ type: Basic", "no table users of users: add it to tables");
    check(
        &config(&users(&hash, &hash), "{ type: BasicAuth, users: staff }"),
        "staff",
        "no table staff of users: add it to tables",
    );
    check(
        &config(&users(&hash, &hash), "{ type: BasicAuth, users: [staff] }"),
        "[staff]",
        "invalid type: sequence, expected a string",
    );
    let table = |rows: &str| format!("tables:\n  - name: users\n    rows: [{rows}]\n");
    check(
        &config(&table("{ user: alice }"), "{ type: BasicAuth }"),
        "{ type: Basic",
        "the table users of users has no column name",
    );
    check(
        &config(&table("{ name: alice }, { name: alice }"), "{ type: BasicAuth }"),
        "{ type: Basic",
        "the table users has the user alice twice",
    );
    check(
        &config(&table("{ name: alice }, { name: bob, password: null }"), "{ type: BasicAuth }"),
        "{ type: Basic",
        "BasicAuth: no user of the table has a password",
    );
    for realm in ["\"a\\nb\"", "\"a\\x01b\"", "\"a\\x7fb\""] {
        check(
            &config(&users(&hash, &hash), &format!("{{ type: BasicAuth, realm: {realm} }}")),
            realm,
            "realm: a text without line breaks or control characters",
        );
    }
    check(
        &config(&users(&hash, &hash), "{ type: BasicAuth, realms: x }"),
        "realms",
        "unknown field `realms`, expected `users` or `realm`",
    );
}

/// A table `apiKeys` of these rows, after the users
fn tokens(rows: &str) -> String {
    format!("  - name: apiKeys\n    rows: [{rows}]\n")
}

const TOKEN_PLUGINS: &str = "{ type: WhoAmI, path: /admin, roles: [trader] }, { type: WhoAmI }";

#[test]
fn tokens_of_a_table() {
    let rows = format!(
        "{{ hash: {}, name: pricer, roles: 'trader, desk' }}, {{ hash: {}, name: robot }}",
        token_hash("t1"),
        token_hash("t2").to_uppercase()
    );
    let tables = format!("tables:\n{}", tokens(&rows));
    let mut engine =
        start(&config(&tables, &format!("{{ type: TokenAuth, tokens: apiKeys }}, {TOKEN_PLUGINS}")));
    let web = address(&mut engine, 0);
    let ask = |path: &str, headers: &[(&str, &str)]| send(web, false, "GET", path, headers, "");
    // Without a token: to the next plugins, and 401 where a role is needed
    assert_eq!(ask("/who", &[]).body, "nobody");
    let anonymous = ask("/admin/who", &[]);
    assert_eq!(
        (anonymous.status, anonymous.headers["www-authenticate"].to_str().unwrap()),
        (StatusCode::UNAUTHORIZED, "Bearer")
    );
    // The user of the token and its roles
    assert_eq!(ask("/admin/who", &[("authorization", "Bearer t1")]).body, "pricer trader,desk by Bearer");
    assert_eq!(ask("/who", &[("authorization", "bearer   t2")]).body, "robot  by Bearer");
    assert_eq!(ask("/admin/who", &[("authorization", "Bearer t2")]).status, StatusCode::FORBIDDEN);
    // Another scheme, or no token: not for TokenAuth
    assert_eq!(ask("/who", &[("authorization", "Basic dDE=")]).body, "nobody");
    assert_eq!(ask("/who", &[("authorization", "Bearer ")]).body, "nobody");
    // A wrong token: 401 at once
    for token in ["Bearer t3", "Bearer T1", "Bearer t1x"] {
        let wrong = ask("/who", &[("authorization", token)]);
        assert_eq!(wrong.status, StatusCode::UNAUTHORIZED, "{token}");
        assert_eq!(wrong.headers["www-authenticate"], "Bearer error=\"invalid_token\"");
    }
    // Bytes that are not ASCII: a wrong token too
    let answer = raw(
        web,
        "GET /who HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer t\u{e9}\r\nConnection: close\r\n\r\n",
    );
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    engine.stop().unwrap();
}

#[test]
fn tokens_in_a_header_of_their_own() {
    let hash = hash_password(b"pw", 1000);
    let rows = format!(
        "{{ hash: {}, name: bob }}, {{ hash: {}, name: alice, roles: ops }}",
        token_hash("t1"),
        token_hash("t2")
    );
    let tables = users(&hash, &hash) + &tokens(&rows);
    let plugins =
        format!("{{ type: TokenAuth, tokens: apiKeys, users: users, header: X-API-Key }}, {TOKEN_PLUGINS}");
    let mut engine = start(&config(&tables, &plugins));
    let web = address(&mut engine, 0);
    let ask = |path: &str, headers: &[(&str, &str)]| send(web, false, "GET", path, headers, "");
    // The roles of the users table, not of the tokens
    assert_eq!(ask("/who", &[("x-api-key", "t1")]).body, "bob sales by Bearer");
    assert_eq!(ask("/admin/who", &[("x-api-key", "t2")]).body, "alice admin,trader by Bearer");
    // Not in Authorization, and no challenge: Bearer is not a scheme of Authorization here
    assert_eq!(ask("/who", &[("authorization", "Bearer t1")]).body, "nobody");
    let anonymous = ask("/admin/who", &[]);
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);
    assert!(!anonymous.headers.contains_key("www-authenticate"));
    // The whole value is the token
    for token in ["Bearer t1", "t3"] {
        let wrong = ask("/who", &[("x-api-key", token)]);
        assert_eq!(
            (wrong.status, wrong.headers["www-authenticate"].to_str().unwrap()),
            (StatusCode::UNAUTHORIZED, "Bearer")
        );
    }
    engine.stop().unwrap();
    // `header: authorization` is the default
    let tables = format!("tables:\n{}", tokens(&rows));
    let plugins = format!("{{ type: TokenAuth, tokens: apiKeys, header: authorization }}, {TOKEN_PLUGINS}");
    let mut engine = start(&config(&tables, &plugins));
    let web = address(&mut engine, 0);
    assert_eq!(send(web, false, "GET", "/admin/who", &[], "").headers["www-authenticate"], "Bearer");
    assert_eq!(send(web, false, "GET", "/who", &[("authorization", "Bearer t1")], "").body, "bob  by Bearer");
    engine.stop().unwrap();
}

#[test]
fn token_config_errors() {
    let check = |config: &str, at: &str, message: &str| {
        let (error, place) = error(config, at);
        assert_eq!(error, format!("{place}{message}"), "{config}");
    };
    let good = format!("{{ hash: {}, name: pricer }}", token_hash("t1"));
    let table = |rows: &str| format!("tables:\n{}", tokens(rows));
    check(
        &config(&table(&good), "{ type: TokenAuth }"),
        "{ type: Token",
        "TokenAuth needs tokens: a table with the columns hash, name and roles",
    );
    check(
        &config(&table(&good), "{ type: TokenAuth, tokens: keys }"),
        "keys }",
        "no table keys: add it to tables",
    );
    let entry = "{ type: TokenAuth, tokens: apiKeys }";
    check(
        &config(&table("{ sha: x, name: a }"), entry),
        "apiKeys",
        "the table apiKeys needs the columns hash and name",
    );
    check(
        &config(&table("{ hash: x }"), entry),
        "apiKeys",
        "the table apiKeys needs the columns hash and name",
    );
    let not_hex = "the token of pricer in apiKeys is not a SHA-256 in hexadecimal: ";
    check(&config(&table("{ hash: abc, name: pricer }"), entry), "apiKeys", &format!("{not_hex}abc"));
    check(&config(&table(&format!("{good}, {{ name: pricer }}")), entry), "apiKeys", not_hex);
    let twice = format!("{good}, {{ hash: {}, name: other }}", token_hash("t1").to_uppercase());
    check(&config(&table(&twice), entry), "apiKeys", "the table apiKeys has a token twice");
    let hash = hash_password(b"pw", 1000);
    check(
        &config(
            &(users(&hash, &hash) + &tokens(&good)),
            "{ type: TokenAuth, tokens: apiKeys, users: users }",
        ),
        "users }",
        "the token of pricer has no user in users",
    );
    check(
        &config(&table(&good), "{ type: TokenAuth, tokens: apiKeys, users: staff }"),
        "staff",
        "no table staff of users: add it to tables",
    );
    check(
        &config(&table(&good), "{ type: TokenAuth, tokens: apiKeys, header: 'X Key' }"),
        "'X Key'",
        "header: the name of a header",
    );
    check(
        &config(&table(&good), "{ type: TokenAuth, token: apiKeys }"),
        "token:",
        "unknown field `token`, expected one of `tokens`, `users`, `header`",
    );
}

/// An https and an h3 listener that ask the clients for a certificate of `client-ca.pem`
fn asking_listeners() -> String {
    let ca = certificates().join("client-ca.pem").display().to_string();
    let files = tls_files();
    format!(
        "listeners: [{{ https: '127.0.0.1:0', {files}, clientCa: '{ca}' }}, {{ h3: '127.0.0.1:0', {files}, clientCa: '{ca}' }}]"
    )
}

/// Requests on one HTTP/2 connection with the certificate `client` (`ann-`...), if any
fn ask_tls(address: std::net::SocketAddr, client: Option<&str>, paths: &[&str]) -> Vec<Reply> {
    runtime().block_on(async {
        let (mut sender, _) = connect(address, true, Some(Tls { alpn: b"h2", client })).await.unwrap();
        let mut replies = Vec::new();
        for path in paths {
            replies.push(sender.send("GET", path, &[], "").await.unwrap());
        }
        replies
    })
}

fn bodies(replies: &[Reply]) -> Vec<&str> {
    replies.iter().map(|reply| reply.body.as_str()).collect()
}

#[test]
fn users_of_certificates() {
    let hash = hash_password(b"pw", 1000);
    let tables = format!(
        "tables:\n  - name: staff\n    rows: [{{ name: ann, roles: admin }}, {{ name: carol, password: '{hash}' }}]\n"
    );
    let plugins =
        "{ type: SslAuth, users: staff }, { type: WhoAmI, path: /admin, roles: [admin] }, { type: WhoAmI }";
    let mut engine = start(&config_with(&tables, &asking_listeners(), plugins));
    let (https, h3) = (address(&mut engine, 0), address(&mut engine, 1));
    // The user of the table, with its roles, for each request of the connection
    let ann = ask_tls(https, Some("ann-"), &["/who", "/admin/who", "/who"]);
    assert_eq!(bodies(&ann), ["ann admin by Certificate"; 3]);
    // A client that sends its chain: its own certificate is the first
    assert_eq!(ask_tls(https, Some("ann-chain-"), &["/who"])[0].body, "ann admin by Certificate");
    let reply = runtime().block_on(async {
        let mut client = H3Client::connect(h3, Some("ann-")).await.unwrap();
        client.send("GET", "/admin/who", &[], "").await.unwrap()
    });
    assert_eq!(reply.body, "ann admin by Certificate");
    // Not in the table, or no certificate: no user, and the next plugins decide
    for client in [Some("bob-"), Some("client-"), None] {
        let replies = ask_tls(https, client, &["/who", "/admin/who"]);
        assert_eq!(replies[0].body, "nobody", "{client:?}");
        assert_eq!(replies[1].status, StatusCode::UNAUTHORIZED);
        assert!(!replies[1].headers.contains_key("www-authenticate"), "SslAuth has no challenge");
    }
    engine.stop().unwrap();
}

#[test]
fn names_of_certificates() {
    let fingerprint = |client: &str| -> String {
        let der = CertificateDer::from_pem_file(certificates().join(format!("{client}-cert.pem"))).unwrap();
        let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &der);
        hash.as_ref().iter().map(|byte| format!("{byte:02x}")).collect()
    };
    let (ann_print, bob_print) = (fingerprint("ann"), fingerprint("bob"));
    for (name, ann, bob) in [
        ("", "ann", Some("bob")),
        ("name: commonName", "ann", Some("bob")),
        ("name: email", "ann@example.com", None),
        ("name: subject", "CN=ann", Some("CN=bob")),
        ("name: fingerprint", &ann_print, Some(&bob_print)),
    ] {
        let plugins = format!("{{ type: SslAuth, {name} }}, {{ type: WhoAmI, roles: '*' }}");
        let mut engine = start(&config_with("", &asking_listeners(), &plugins));
        let https = address(&mut engine, 0);
        // Without `users`: every certificate of the authorities, a user without roles
        assert_eq!(
            ask_tls(https, Some("ann-"), &["/who"])[0].body,
            format!("{ann}  by Certificate"),
            "{name}"
        );
        let reply = &ask_tls(https, Some("bob-"), &["/who"])[0];
        match bob {
            Some(bob) => assert_eq!(reply.body, format!("{bob}  by Certificate"), "{name}"),
            // Without the field: no user
            None => assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{name}"),
        }
        engine.stop().unwrap();
    }
}

#[test]
fn certificate_config_errors() {
    let check = |config: &str, at: &str, message: &str| {
        let (error, place) = error(config, at);
        assert_eq!(error, format!("{place}{message}"), "{config}");
    };
    let needs = "SslAuth needs a listener with clientCa: the authorities of the clients";
    check(&config("", "{ type: SslAuth }"), "{ type: Ssl", needs);
    let https = format!("listeners: [{{ https: '127.0.0.1:0', {} }}]", tls_files());
    check(&config_with("", &https, "{ type: SslAuth }"), "{ type: Ssl", needs);
    // One listener that asks is enough
    let mixed = asking_listeners().replace("listeners: [", "listeners: [{ http: '127.0.0.1:0' }, ");
    start(&config_with("", &mixed, "{ type: SslAuth }")).stop().unwrap();
    let asking = asking_listeners();
    check(
        &config_with("", &asking, "{ type: SslAuth, name: cn }"),
        "cn }",
        "name is the field of the certificate: commonName, email, subject or fingerprint",
    );
    check(
        &config_with("", &asking, "{ type: SslAuth, users: staff }"),
        "staff",
        "no table staff of users: add it to tables",
    );
    check(
        &config_with("", &asking, "{ type: SslAuth, names: x }"),
        "names",
        "unknown field `names`, expected `name` or `users`",
    );
}
