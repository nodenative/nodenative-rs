//! The plugin StaticFile: the cases of the C++ `HttpServer.ServesPluginsOnEveryVersion` and `HttpServer.ConfigErrors`,
//! on HTTP/1.1 and HTTP/2, with and without TLS

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use nodenative::NodeResult;
use nodenative::http::{HttpPlugin, PluginContext, Request, Routes, StatusCode, Version, text};

mod common;

use common::*;

/// Answers `GET /hello`: the static files come after it
struct Api;

impl HttpPlugin for Api {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/hello", |request: Request| async move {
            text(StatusCode::OK, format!("api {}", request.values().str("version").unwrap_or("?")))
        })?;
        Ok(())
    }
}

nodenative::http::register_http_plugin!(Api);

const PAGE: &str = "<html>app</html>";
const BROWSER: &str = "text/html,application/xhtml+xml,*/*;q=0.8";

/// A folder of its own for a test, with these files
fn folder(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("nodenative-static-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    for (path, content) in files {
        let path = folder.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// The files of the C++ test, and a gzip one
fn application(name: &str) -> PathBuf {
    folder(
        name,
        &[
            ("index.html", PAGE),
            ("app.js", "let app = 1;"),
            ("app.js.br", "brotli bytes"),
            ("style.css", "body {}"),
            ("style.css.gz", "gzip bytes"),
            ("docs/index.html", "docs"),
            ("a b.txt", "space"),
            ("été.txt", "summer"),
        ],
    )
}

/// How a test reaches the server
#[derive(Clone, Copy, Debug, PartialEq)]
enum Via {
    Http1,
    /// HTTP/2 with prior knowledge
    H2c,
    Https1,
    H2,
    H3,
}

/// One GET over a version: HTTP/1.1 or HTTP/2, plain or over TLS, or HTTP/3
fn get(address: SocketAddr, via: Via, path: &str, headers: &[(&str, &str)]) -> Reply {
    if via == Via::H3 {
        return send_h3(address, "GET", path, headers, "");
    }
    let (secure, http2) = (matches!(via, Via::Https1 | Via::H2), matches!(via, Via::H2c | Via::H2));
    runtime().block_on(async {
        let tls = Tls { alpn: if http2 { b"h2" } else { b"http/1.1" }, client: None };
        let (mut sender, _) = connect(address, http2, secure.then_some(tls)).await.unwrap();
        sender.send("GET", path, headers, "").await.unwrap()
    })
}

fn header<'a>(reply: &'a Reply, name: &str) -> &'a str {
    reply.headers.get(name).map_or("", |value| value.to_str().unwrap())
}

#[test]
fn serves_files_on_every_version() {
    let ui = application("every");
    let folder = certificates().display().to_string();
    let mut engine = engine(&format!(
        "threads: 2, listeners: [{{ http: '127.0.0.1:0' }}, {{ https: '127.0.0.1:0', cert: '{folder}/cert.pem', key: \
         '{folder}/key.pem' }}, {{ h3: '127.0.0.1:0', cert: '{folder}/cert.pem', key: '{folder}/key.pem' }}], plugins: [{{ type: Api, path: '/api/:version' }}, {{ type: StaticFile, root: '{}', \
         spa: true, cache: 1h }}]",
        ui.display()
    ));
    let (plain, secure, h3) = (address(&mut engine, 0), address(&mut engine, 1), address(&mut engine, 2));
    for via in [Via::Http1, Via::H2c, Via::Https1, Via::H2, Via::H3] {
        let web = match via {
            Via::Http1 | Via::H2c => plain,
            Via::Https1 | Via::H2 => secure,
            Via::H3 => h3,
        };
        let get = |path: &str, headers: &[(&str, &str)]| get(web, via, path, headers);
        let context = format!("{via:?}");
        assert_eq!(get("/api/v1/hello", &[]).body, "api v1", "{context}");

        let index = get("/", &[]);
        let version = match via {
            Via::Http1 | Via::Https1 => Version::HTTP_11,
            Via::H2c | Via::H2 => Version::HTTP_2,
            Via::H3 => Version::HTTP_3,
        };
        assert_eq!(index.version, version);
        assert_eq!(index.body, PAGE, "{context}");
        assert_eq!(header(&index, "content-type"), "text/html; charset=utf-8");
        assert_eq!(header(&index, "cache-control"), "no-cache");

        let app = get("/app.js", &[]);
        assert_eq!(app.body, "let app = 1;");
        assert_eq!(header(&app, "content-type"), "text/javascript; charset=utf-8");
        assert_eq!(header(&app, "content-encoding"), "");
        assert_eq!(header(&app, "cache-control"), "public, max-age=3600");
        assert_eq!(header(&app, "vary"), "Accept-Encoding");
        let etag = header(&app, "etag").to_string();
        assert_eq!(etag.len(), 18, "{etag}");

        let compressed = get("/app.js", &[("accept-encoding", "gzip, br")]);
        assert_eq!(
            (compressed.body.as_str(), header(&compressed, "content-encoding")),
            ("brotli bytes", "br")
        );
        assert_eq!(header(&compressed, "content-type"), "text/javascript; charset=utf-8");
        assert!(header(&compressed, "etag").ends_with(".br\""), "{}", header(&compressed, "etag"));
        assert_eq!(get("/app.js", &[("accept-encoding", "br;q=0, gzip")]).body, "let app = 1;");
        let gzip = get("/style.css", &[("accept-encoding", "gzip, br")]);
        assert_eq!((gzip.body.as_str(), header(&gzip, "content-encoding")), ("gzip bytes", "gzip"));

        let unchanged = get("/app.js", &[("if-none-match", &etag)]);
        assert_eq!((unchanged.status, unchanged.body.as_str()), (StatusCode::NOT_MODIFIED, ""));
        assert_eq!(header(&unchanged, "etag"), etag);
        assert_eq!(header(&unchanged, "content-type"), "");
        assert_eq!(header(&unchanged, "content-length"), "", "{context}");
        // Another tag, or the tag of another coding: the file
        assert_eq!(get("/app.js", &[("if-none-match", "\"0000000000000000\"")]).status, StatusCode::OK);
        let other = [("if-none-match", etag.as_str()), ("accept-encoding", "br")];
        assert_eq!(get("/app.js", &other).body, "brotli bytes");

        assert_eq!(get("/docs/", &[]).body, "docs");
        assert_eq!(get("/docs", &[]).body, "docs");
        assert_eq!(get("/a%20b.txt", &[]).body, "space");
        assert_eq!(get("/%C3%A9t%C3%A9.txt", &[]).body, "summer");
        assert_eq!(get("/app.js.br", &[]).body, "brotli bytes");

        // A route of the application: the index, for a browser only
        let route = get("/orders/42", &[("accept", BROWSER)]);
        assert_eq!((route.status, route.body.as_str()), (StatusCode::OK, PAGE));
        assert_eq!(get("/orders/42", &[]).status, StatusCode::NOT_FOUND);
        assert_eq!(get("/orders/42", &[("accept", "application/json")]).status, StatusCode::NOT_FOUND);
        assert_eq!(get("/missing.png", &[("accept", BROWSER)]).status, StatusCode::NOT_FOUND);
        assert_eq!(get("/../secret", &[]).status, StatusCode::NOT_FOUND);
        assert_eq!(get("/%2e%2e/secret", &[]).status, StatusCode::NOT_FOUND);
        assert_eq!(get("/%zz", &[]).status, StatusCode::NOT_FOUND);
        // The API doesn't know it: the static files come next, without a file
        assert_eq!(get("/api/v1/nothing", &[]).status, StatusCode::NOT_FOUND);
    }
    // HEAD: the headers without the body; other methods: the next plugins
    for head in [send(plain, false, "HEAD", "/app.js", &[], ""), send_h3(h3, "HEAD", "/app.js", &[], "")] {
        assert_eq!((head.status, head.body.as_str()), (StatusCode::OK, ""));
        assert_eq!(header(&head, "content-length"), "12");
    }
    assert_eq!(send(plain, false, "POST", "/app.js", &[], "").status, StatusCode::NOT_FOUND);
    engine.stop().unwrap();
}

#[test]
fn under_a_path_and_without_spa() {
    let ui = application("mounted");
    let mut engine = engine(&format!(
        "{HTTP}, plugins: [{{ type: StaticFile, path: /static, root: '{}', index: app.js, cache: 90m }}]",
        ui.display()
    ));
    let web = address(&mut engine, 0);
    let get = |path: &str, headers: &[(&str, &str)]| get(web, Via::Http1, path, headers);
    assert_eq!(get("/static/style.css", &[]).body, "body {}");
    // The index of a folder is `index`, without cache
    let index = get("/static", &[]);
    assert_eq!((index.body.as_str(), header(&index, "cache-control")), ("let app = 1;", "no-cache"));
    assert_eq!(get("/static/", &[]).body, "let app = 1;");
    // 90 minutes in seconds; index.html is a file as the others
    let page = get("/static/index.html", &[]);
    assert_eq!((page.body.as_str(), header(&page, "cache-control")), (PAGE, "public, max-age=5400"));
    assert_eq!(get("/static/docs/", &[]).status, StatusCode::NOT_FOUND);
    assert_eq!(get("/static/orders/42", &[("accept", BROWSER)]).status, StatusCode::NOT_FOUND);
    assert_eq!(get("/style.css", &[]).status, StatusCode::NOT_FOUND);
    assert_eq!(get("/statics/style.css", &[]).status, StatusCode::NOT_FOUND);
    engine.stop().unwrap();
}

#[cfg(unix)]
#[test]
fn links() {
    let outside = folder("outside", &[("secret.txt", "secret")]);
    let ui = folder("links", &[("index.html", PAGE)]);
    std::os::unix::fs::symlink(outside.join("secret.txt"), ui.join("linked.txt")).unwrap();
    std::os::unix::fs::symlink(&outside, ui.join("folder")).unwrap();
    std::os::unix::fs::symlink(ui.join("nothing"), ui.join("broken.txt")).unwrap();
    let mut engine = engine(&format!("{HTTP}, plugins: [{{ type: StaticFile, root: '{}' }}]", ui.display()));
    let web = address(&mut engine, 0);
    // A link to a file is read with the others; a link to a folder is not followed
    assert_eq!(get(web, Via::Http1, "/linked.txt", &[]).body, "secret");
    assert_eq!(get(web, Via::Http1, "/folder/secret.txt", &[]).status, StatusCode::NOT_FOUND);
    assert_eq!(get(web, Via::Http1, "/broken.txt", &[]).status, StatusCode::NOT_FOUND);
    engine.stop().unwrap();
}

#[test]
fn config_errors() {
    let ui = folder("errors", &[("app.js", "1")]);
    let root = format!("'{}'", ui.display());
    let check = |plugin: &str, at: &str, message: &str| {
        let (error, place) = config_error(&format!("{HTTP}, plugins: [{{ type: StaticFile{plugin} }}]"), at);
        assert_eq!(error, format!("{place}{message}"), "{plugin}");
    };
    check("", "{ type: StaticFile", "a StaticFile needs root: the folder of the files");
    check(", root: /no/such/dir", "/no/such", "no folder /no/such/dir");
    check(
        &format!(", root: {root}, spa: true"),
        "{ type: StaticFile",
        &format!("spa: true needs index.html in {}", ui.display()),
    );
    check(
        &format!(", root: {root}, maxSize: 0"),
        &root,
        &format!("the files of {} are larger than maxSize, 0 bytes", ui.display()),
    );
    check(
        &format!(", root: {root}, cache: soon"),
        "soon",
        "wrong duration soon: expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d",
    );
    check(
        &format!(", root: {root}, spa: maybe"),
        "maybe",
        "invalid type: string \"maybe\", expected a boolean",
    );
    check(
        &format!(", root: {root}, roots: x"),
        "roots",
        "unknown field `roots`, expected one of `root`, `index`, `spa`, `cache`, `maxSize`",
    );
}
