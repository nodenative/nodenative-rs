//! BasicAuth: the users of a table, their passwords, and the roles of the plugins after it

use std::sync::Arc;
use std::time::Instant;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http::StatusCode;
use nodenative::config::parse_yaml;
use nodenative::http::{
    HttpPlugin, PASSWORD_ITERATIONS, PluginContext, Routes, add_nodes, hash_password, text,
};
use nodenative::{Engine, NodeResult, Registry};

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
    format!(
        "{tables}nodes:\n  - {{ type: HttpServer, name: web, params: {{ {HTTP}, plugins: [{plugins}] }} }}\n"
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

/// The error of a config, and where it says `at` is: `a.yaml:line:column`
fn error(config: &str, at: &str) -> (String, String) {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let error = Engine::new(registry)
        .configure(&parse_yaml(config, "a.yaml").unwrap())
        .expect_err(config)
        .to_string();
    let (line, text) = config.lines().enumerate().find(|(_, line)| line.contains(at)).unwrap();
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
    let (first, second) = (ask("alice:pw", StatusCode::OK), ask("alice:pw", StatusCode::OK));
    assert!(second * 4 < first, "PBKDF2 once: {first:?}, then {second:?}");
    for unknown in ["dave:pw", "carol:pw", "alice:wrong", "alice:wrong"] {
        let time = ask(unknown, StatusCode::UNAUTHORIZED);
        assert!(time * 2 > first, "{unknown}: {time:?}, a known user {first:?}");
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
