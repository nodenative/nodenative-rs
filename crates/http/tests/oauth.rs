//! OAuth: tokens that are JWTs, the keys of their issuer from a file or a URL, and the roles of the plugins after it.
//! The cases of `HttpServer_test.cpp` of the C++ nodenative.

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{self, EcdsaKeyPair, Ed25519KeyPair, KeyPair};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use http::StatusCode;
use nodenative::config::parse_yaml;
use nodenative::http::{HttpPlugin, HttpServer, PluginContext, Routes, add_nodes, json, text};
use nodenative::{Engine, NodeResult, Registry};

mod common;

use common::{Reply, Tls, connect, runtime, send, send_h3, tls_files};

/// The tests share JWKS and READS
static SERIAL: Mutex<()> = Mutex::new(());
/// The key set that the plugin Jwks serves
static JWKS: Mutex<String> = Mutex::new(String::new());
/// The GETs of /jwks
static READS: AtomicUsize = AtomicUsize::new(0);
/// How long /jwks takes, in milliseconds
static DELAY: AtomicU64 = AtomicU64::new(0);

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The keys of an issuer: GET /jwks, and /gone, which answers them with 404
struct Jwks;

impl HttpPlugin for Jwks {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/jwks", |_| async {
            READS.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(DELAY.load(Ordering::SeqCst))).await;
            json(StatusCode::OK, JWKS.lock().unwrap().clone())
        })?;
        routes.get("/gone", |_| async { json(StatusCode::NOT_FOUND, JWKS.lock().unwrap().clone()) })?;
        Ok(())
    }
}

/// Answers with the user: `name roles by scheme`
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

nodenative::http::register_http_plugin!(Jwks);
nodenative::http::register_http_plugin!(WhoAmI);

/// A key that signs tokens
enum Key {
    Ec(EcdsaKeyPair),
    Ed(Ed25519KeyPair),
}

impl Key {
    fn p256() -> Self {
        Self::Ec(EcdsaKeyPair::generate(&signature::ECDSA_P256_SHA256_FIXED_SIGNING).unwrap())
    }

    /// Its public JWK, with its algorithm and kid
    fn jwk(&self, kid: &str) -> String {
        match self {
            Self::Ec(key) => {
                let point = key.public_key().as_ref();
                let (x, y) = (URL_SAFE_NO_PAD.encode(&point[1..33]), URL_SAFE_NO_PAD.encode(&point[33..]));
                format!(r#"{{"kty":"EC","crv":"P-256","x":"{x}","y":"{y}","alg":"ES256","kid":"{kid}"}}"#)
            }
            Self::Ed(key) => {
                let x = URL_SAFE_NO_PAD.encode(key.public_key().as_ref());
                format!(r#"{{"kty":"OKP","crv":"Ed25519","x":"{x}","alg":"EdDSA","kid":"{kid}"}}"#)
            }
        }
    }

    /// A token of these claims (`"sub":"ann"`), with this kid
    fn sign(&self, kid: &str, claims: &str) -> String {
        let alg = match self {
            Self::Ec(_) => "ES256",
            Self::Ed(_) => "EdDSA",
        };
        let header = serde_json::json!({"alg": alg, "typ": "JWT", "kid": kid}).to_string();
        let input =
            format!("{}.{}", URL_SAFE_NO_PAD.encode(header), URL_SAFE_NO_PAD.encode(format!("{{{claims}}}")));
        let signature = match self {
            Self::Ec(key) => key.sign(&SystemRandom::new(), input.as_bytes()).unwrap().as_ref().to_vec(),
            Self::Ed(key) => key.sign(input.as_bytes()).as_ref().to_vec(),
        };
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
    }
}

fn set_jwks(keys: &[String]) {
    *JWKS.lock().unwrap() = format!(r#"{{"keys":[{}]}}"#, keys.join(","));
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    registry
}

fn start(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The address of the listener `index` of the server `name`
fn address_of(engine: &mut Engine, name: &str, index: usize) -> SocketAddr {
    engine.with_node(name, move |server: &HttpServer| server.addresses()[index]).unwrap()
}

/// A GET with the token, over HTTP/1.1
fn get(address: SocketAddr, path: &str, token: &str) -> Reply {
    let bearer = format!("Bearer {token}");
    let headers: &[(&str, &str)] = if token.is_empty() { &[] } else { &[("authorization", &bearer)] };
    send(address, false, "GET", path, headers, "")
}

/// A folder of this test process for files of the config
fn folder() -> std::path::PathBuf {
    let folder = std::env::temp_dir().join(format!("nodenative-oauth-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

#[test]
fn oauth() {
    let _serial = serial();
    let (key_a, key_b, other) = (Key::p256(), Key::Ed(Ed25519KeyPair::generate().unwrap()), Key::p256());
    set_jwks(&[key_a.jwk("a")]);
    let file = folder().join("jwks.json");
    std::fs::write(&file, JWKS.lock().unwrap().as_str()).unwrap();
    let exp = format!(r#""exp":{}"#, now() + 300);
    let issuer = r#""iss":"https://issuer.test""#;
    let tls = tls_files();
    let config = format!(
        "
nodes:
  - type: HttpServer
    name: issuer
    params: {{ listeners: [{{ http: '127.0.0.1:0' }}], plugins: [{{ type: Jwks }}] }}
  - type: HttpServer
    name: web
    params:
      listeners: [{{ http: '127.0.0.1:0' }}, {{ https: '127.0.0.1:0', {tls} }}, {{ h3: '127.0.0.1:0', {tls} }}]
      plugins:
        - type: OAuth
          issuer: https://issuer.test
          audience: web
          jwks: '{}'
          rolesClaim: realm_access.roles
        - {{ type: WhoAmI, path: /admin, roles: [admin] }}
        - {{ type: WhoAmI, path: /users, roles: '*' }}
",
        file.display()
    );
    let mut engine = start(&config);
    let issuer_address = address_of(&mut engine, "issuer", 0);
    let fetching = format!(
        "
tables:
  - {{ name: staff, rows: [{{ name: ann@example.com, roles: admin }}] }}
nodes:
  - type: HttpServer
    name: fetched
    params:
      listeners: [{{ http: '127.0.0.1:0' }}]
      plugins:
        - type: OAuth
          issuer: https://issuer.test
          jwks: 'http://{issuer_address}/jwks'
          name: email
          users: staff
        - {{ type: WhoAmI, path: /admin, roles: [admin] }}
"
    );
    READS.store(0, Ordering::SeqCst);
    DELAY.store(300, Ordering::SeqCst);
    let mut fetched = start(&fetching);
    let fetched_address = address_of(&mut fetched, "fetched", 0);

    let admin = key_a.sign(
        "a",
        &format!(r#"{issuer},"aud":["web","other"],"sub":"ann","realm_access":{{"roles":["admin"]}},{exp}"#),
    );
    let bearer = format!("Bearer {admin}");
    let headers = [("authorization", bearer.as_str())];
    let (plain, secure) = (address_of(&mut engine, "web", 0), address_of(&mut engine, "web", 1));
    let h3 = address_of(&mut engine, "web", 2);
    for _ in 0..2 {
        // Checked, then remembered
        let replies = [
            send(plain, false, "GET", "/admin/who", &headers, ""),
            runtime().block_on(async {
                let (mut sender, _) =
                    connect(secure, true, Some(Tls { alpn: b"h2", client: None })).await.unwrap();
                sender.send("GET", "/admin/who", &headers, "").await.unwrap()
            }),
            send_h3(h3, "GET", "/admin/who", &headers, ""),
        ];
        for reply in replies {
            assert_eq!(
                (reply.status, reply.body.as_str()),
                (StatusCode::OK, "ann admin by Bearer"),
                "{reply:?}"
            );
        }
    }

    let rejected = |token: &str, why: &str| {
        let reply = get(plain, "/users/who", token);
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{why}");
        assert_eq!(
            reply.headers["www-authenticate"],
            format!("Bearer error=\"invalid_token\", error_description=\"{why}\"").as_str()
        );
    };
    let audience = r#","aud":"web","#;
    let claims = |rest: &str| format!("{issuer}{audience}{rest}");
    rejected(
        &key_a.sign("a", &claims(&format!(r#""sub":"ann","exp":{}"#, now() - 120))),
        "the token expired",
    );
    // The leeway of 60 s, and roles in a string, as a scope
    let late = key_a.sign(
        "a",
        &claims(&format!(r#""sub":"ann","realm_access":{{"roles":"admin, trader"}},"exp":{}"#, now() - 30)),
    );
    let reply = get(plain, "/admin/who", &late);
    assert_eq!((reply.status, reply.body.as_str()), (StatusCode::OK, "ann admin,trader by Bearer"));
    let early = key_a.sign("a", &claims(&format!(r#""sub":"ann","nbf":{},{exp}"#, now() + 30)));
    assert_eq!(get(plain, "/users/who", &early).status, StatusCode::OK);
    rejected(
        &key_a.sign("a", &claims(&format!(r#""sub":"ann","nbf":{},{exp}"#, now() + 300))),
        "the token is not valid yet",
    );
    rejected(
        &key_a.sign("a", &format!(r#""iss":"https://other.test"{audience}"sub":"ann",{exp}"#)),
        "the token is of another issuer",
    );
    rejected(
        &key_a.sign("a", &format!(r#"{issuer},"aud":"api","sub":"ann",{exp}"#)),
        "the token is for another audience",
    );
    rejected(&key_a.sign("a", &claims(&exp)), "the token has no sub");
    rejected(&key_a.sign("a", &claims(&format!(r#""sub":"",{exp}"#))), "the token has no sub");
    rejected(&key_a.sign("a", &claims(r#""sub":"ann""#)), "the token has no exp");
    rejected(
        &other.sign("a", &claims(&format!(r#""sub":"ann",{exp}"#))),
        "the signature of the JWT is wrong",
    );
    rejected(&other.sign("z", &claims(&format!(r#""sub":"ann",{exp}"#))), "no key z for ES256");
    let unsigned = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#),
        URL_SAFE_NO_PAD.encode(format!("{{{}}}", claims(&format!(r#""sub":"ann",{exp}"#))))
    );
    rejected(&unsigned, "the algorithm none is refused");
    rejected(&key_a.sign("a", &claims(r#""sub":"ann","exp":-1e300"#)), "the token expired");
    let far = get(plain, "/users/who", &key_a.sign("a", &claims(r#""sub":"ann","exp":1e300"#)));
    assert_eq!(far.status, StatusCode::OK);
    // The kid of a token goes into the error, without its control characters
    rejected(&other.sign("a\r\nb", &claims(&format!(r#""sub":"ann",{exp}"#))), "no key a??b for ES256");

    // A user without the role, and requests without a JWT: for the next plugins, here the check of the roles
    let viewer = key_a.sign("a", &claims(&format!(r#""sub":"bob",{exp}"#)));
    assert_eq!(get(plain, "/admin/who", &viewer).status, StatusCode::FORBIDDEN);
    assert_eq!(get(plain, "/users/who", &viewer).body, "bob  by Bearer");
    for token in ["abc", ""] {
        let reply = get(plain, "/users/who", token);
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.headers["www-authenticate"], "Bearer");
    }

    // Keys of a URL, read at the start: the first request waits for them. Users of a table.
    let since = Instant::now();
    while READS.load(Ordering::SeqCst) == 0 {
        assert!(since.elapsed() < Duration::from_secs(5), "the keys are read at the start");
        std::thread::sleep(Duration::from_millis(1));
    }
    let ann = key_a.sign("a", &format!(r#"{issuer},"email":"ann@example.com",{exp}"#));
    let reply = get(fetched_address, "/admin/who", &ann);
    assert_eq!((reply.status, reply.body.as_str()), (StatusCode::OK, "ann@example.com admin by Bearer"));
    assert_eq!(READS.load(Ordering::SeqCst), 1);
    DELAY.store(0, Ordering::SeqCst);
    let bob = key_a.sign("a", &format!(r#"{issuer},"email":"bob@example.com",{exp}"#));
    assert_eq!(
        get(fetched_address, "/admin/who", &bob).headers["www-authenticate"],
        "Bearer error=\"invalid_token\", error_description=\"unknown user\""
    );
    // A new key of the issuer: a token of it reads the keys again. The key a is gone: its tokens checked before stay
    // good until they expire, the others are refused.
    set_jwks(&[key_b.jwk("b")]);
    let new = key_b.sign("b", &format!(r#"{issuer},"email":"ann@example.com",{exp}"#));
    let reply = get(fetched_address, "/admin/who", &new);
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.headers);
    assert_eq!(READS.load(Ordering::SeqCst), 2);
    assert_eq!(get(fetched_address, "/admin/who", &ann).status, StatusCode::OK);
    let again = key_a.sign("a", &format!(r#"{issuer},"email":"ann@example.com","exp":{}"#, now() + 301));
    assert_eq!(
        get(fetched_address, "/admin/who", &again).headers["www-authenticate"],
        "Bearer error=\"invalid_token\", error_description=\"no key a for ES256\""
    );
    // ... but not again for the next unknown key at once
    let unknown = other.sign("c", &format!(r#"{issuer},"email":"ann@example.com",{exp}"#));
    assert_eq!(
        get(fetched_address, "/admin/who", &unknown).headers["www-authenticate"],
        "Bearer error=\"invalid_token\", error_description=\"no key c for ES256\""
    );
    assert_eq!(READS.load(Ordering::SeqCst), 2);
    fetched.stop().unwrap();
    engine.stop().unwrap();
}

/// Without the keys of the URL, a request with a JWT gets 503; the others go on. The issuer is down, or answers 404.
#[test]
fn an_issuer_that_is_down() {
    let _serial = serial();
    let key = Key::p256();
    set_jwks(&[key.jwk("a")]);
    let mut issuer = start(
        "nodes: [{ type: HttpServer, name: issuer, params: { listeners: [{ http: '127.0.0.1:0' }], plugins: [{ type: \
         Jwks }] } }]",
    );
    let issuer_address = address_of(&mut issuer, "issuer", 0);
    // A port where nobody listens
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let server = |name: &str, jwks: &str| {
        format!(
            "
  - type: HttpServer
    name: {name}
    params:
      listeners: [{{ http: '127.0.0.1:0' }}]
      plugins:
        - {{ type: OAuth, issuer: https://issuer.test, jwks: '{jwks}' }}
        - {{ type: WhoAmI, path: /open }}"
        )
    };
    let config = format!(
        "nodes:{}{}\n",
        server("down", &format!("http://127.0.0.1:{port}/jwks")),
        server("gone", &format!("http://{issuer_address}/gone"))
    );
    let mut engine = start(&config);
    let token = key.sign("a", r#""iss":"https://issuer.test","sub":"ann","exp":1e300"#);
    for name in ["down", "gone"] {
        let web = address_of(&mut engine, name, 0);
        let reply = get(web, "/open/who", &token);
        assert_eq!(
            (reply.status, reply.body.as_str()),
            (StatusCode::SERVICE_UNAVAILABLE, "The keys of the issuer of the tokens are not available\n"),
            "{name}"
        );
        assert_eq!(get(web, "/open/who", "").body, "nobody");
    }
    engine.stop().unwrap();
    issuer.stop().unwrap();
}

/// A server that never answers: the system accepts the connection, nobody reads it. The stop doesn't wait for the
/// reading of the keys, which would wait 10 s.
#[test]
fn oauth_stops_its_requests() {
    let _serial = serial();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = format!(
        "
nodes:
  - type: HttpServer
    name: web
    params:
      threads: 2
      listeners: [{{ http: '127.0.0.1:0' }}]
      plugins:
        - {{ type: OAuth, issuer: https://issuer.test, jwks: 'http://{}/jwks' }}
",
        silent.local_addr().unwrap()
    );
    let mut engine = start(&config);
    std::thread::sleep(Duration::from_millis(100));
    let stop = Instant::now();
    engine.stop().unwrap();
    assert!(stop.elapsed() < Duration::from_secs(2), "{:?}", stop.elapsed());
}

/// The error of a config with these plugins, and where it says `at` is
fn config_error(plugins: &str, at: &str) -> (String, String) {
    let config = format!(
        "tables: [{{ name: t, rows: [{{ name: a }}] }}]\nnodes:\n  - {{ type: HttpServer, name: web, params: {{ \
         listeners: [{{ http: '127.0.0.1:0' }}], plugins: [{plugins}] }} }}\n"
    );
    let error = Engine::new(registry())
        .configure(&parse_yaml(&config, "a.yaml").unwrap())
        .map_or_else(|error| error.to_string(), |()| "no error".into());
    let line = config.lines().nth(2).unwrap();
    (error, format!("node web, new: a.yaml:3:{}: ", line.find(at).unwrap() + 1))
}

#[test]
fn oauth_config_errors() {
    let _serial = serial();
    let folder = folder();
    std::fs::write(folder.join("empty.json"), r#"{"keys": []}"#).unwrap();
    std::fs::write(folder.join("wrong.json"), r#"{"keys": 1}"#).unwrap();
    let files = folder.display().to_string();
    let cases = [
        (
            "{ type: OAuth, jwks: a.json }".to_owned(),
            "{ type: OAuth".to_owned(),
            "OAuth needs issuer: the iss of the tokens, e.g. https://login.example.com".to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x }".to_owned(),
            "{ type: OAuth".to_owned(),
            "OAuth needs jwks: the keys of the issuer, a URL or a file".to_owned(),
        ),
        (
            format!("{{ type: OAuth, issuer: x, jwks: '{files}/empty.json' }}"),
            format!("'{files}"),
            format!("{files}/empty.json has no key that signs"),
        ),
        (
            format!("{{ type: OAuth, issuer: x, jwks: '{files}/wrong.json' }}"),
            format!("'{files}"),
            format!("{files}/wrong.json: a JWK set is a JSON object with an array keys"),
        ),
        (
            format!("{{ type: OAuth, issuer: x, jwks: '{files}/empty.json', jwksCa: ca.pem }}"),
            "ca.pem".to_owned(),
            "jwksCa is for a jwks of https: the file is read as it is".to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x, jwks: 'http://a/b', jwksCa: ca.pem }".to_owned(),
            "ca.pem".to_owned(),
            "jwksCa is for a jwks of https".to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x, jwks: 'https://a/b', users: nothing }".to_owned(),
            "nothing".to_owned(),
            "no table nothing of users: add it to tables".to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x, jwks: 'https://a/b', scope: x }".to_owned(),
            "x }".to_owned(),
            "unknown key scope in a plugin OAuth: type, path, roles, issuer, audience, jwks, jwksCa, refresh, \
             leeway, name, rolesClaim, users"
                .to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x, jwks: 'https://a/b', leeway: soon }".to_owned(),
            "soon".to_owned(),
            "leeway: wrong duration soon: expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d".to_owned(),
        ),
        (
            "{ type: OAuth, issuer: x, jwks: 'https://' }".to_owned(),
            "'https".to_owned(),
            "jwks: https:// is not a URL".to_owned(),
        ),
    ];
    for (plugins, at, message) in &cases {
        let (error, place) = config_error(plugins, at);
        assert_eq!(error, format!("{place}{message}"), "{plugins}");
    }
    let (missing, place) = config_error(
        &format!("{{ type: OAuth, issuer: x, jwks: '{files}/none.json' }}"),
        &format!("'{files}"),
    );
    assert!(missing.starts_with(&format!("{place}cannot read {files}/none.json: ")), "{missing}");
    let fine = "{ type: OAuth, issuer: x, jwks: 'https://a/b', refresh: 5m, leeway: 10s }";
    assert_eq!(config_error(fine, "{").0, "no error");
}
