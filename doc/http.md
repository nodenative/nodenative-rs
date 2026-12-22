# HTTP server

The `HttpServer` node serves HTTP/1.1 and HTTP/2 from the engine, with plugins that the config mounts at paths. It is in
the crate `nodenative-http` (the feature `http` of `nodenative`, on by default). It runs on threads of its own, a tokio
runtime, with hyper: the node's thread doesn't serve requests.

```yaml
nodes:
  - name: web
    type: HttpServer
    params:
      threads: 2                    # of its runtime (1)
      listeners:
        - http: 0.0.0.0:8080        # HTTP/1.1, and HTTP/2 with prior knowledge (h2c)
        - https: 0.0.0.0:8443       # HTTP/2 or HTTP/1.1, chosen by ALPN
          cert: cert.pem            # relative to this config file
          key: key.pem
          clientCa: clients.pem     # optional: asks the clients for a certificate of these authorities
          clientCert: require       # optional, with clientCa: a client without one fails the handshake (request)
      idleTimeout: 30s              # a connection without request, or a request head that doesn't end (30s)
      responseTimeout: 60s          # a request without response gets 503 (60s)
      maxBodySize: 1048576          # bytes of a request body; a larger one gets 413 (1 MiB)
      plugins:
        - { type: Hello, path: /api, roles: [admin, trader] }
```

A program gets the node type with `Registry::collect()` if it names the crate (`use nodenative::http as _;`), or adds
it with `nodenative::http::add_nodes(&mut registry)`.

Every listener is a map with one protocol, `http` or `https`, and its `host:port`: `:8080` listens on every address,
`[::1]:8080` on one of IPv6, and port 0 on a free port, which `HttpServer::addresses()` tells. The node listens from
`start_publish`, once every node receives, because a request may publish a message. It closes in `pre_stop_publish`:
it stops accepting, lets the requests that run end (5 s at most), and closes the connections. A port that is taken
fails the start of the engine.

A request that a client sends over TLS with a certificate has it in `Request::peer_certificates()`.

## Plugins

The entries of `plugins` run in the order of the config, each for the paths under its `path` (`/` without one): a
plugin at `/api` gets `/api` and `/api/orders`, not `/apis`. A plugin that answers ends the chain; a request that no
plugin answers gets 404. So a plugin that finds the users comes first, and the static files of the application
([StaticFile](#staticfile)) come last.

| Key | Default | |
|---|---|---|
| `type` | | The plugin type, as registered |
| `path` | `/` | A [URI template](#uri-templates): `/api/:version` mounts the plugin under `/api/v1`, `/api/v2`..., and its routes find `version` in `Request::values()` |
| `roles` | | Only users with one of these roles get the plugin, any user with `"*"`. A list, or a text: `"admin, trader"`. |
| others | | The plugin's own |

A request without a user gets 401 from a plugin with `roles`, with the challenges of the node's plugins that
authenticate in `WWW-Authenticate`; a user without the roles gets 403.

A route that returns an error, or panics, gets 500, and the server logs why. A route that doesn't answer in
`responseTimeout` gets 503. The other requests of the connection go on.

## StaticFile

The plugin `StaticFile` serves the files of a folder: the pages, scripts and styles of a web application. It reads them
once, when the node is created, so a request doesn't wait for the disk, and a response shares the bytes of its file.

```yaml
      plugins:
        - { type: Api, path: /api }
        - { type: StaticFile, root: ui, spa: true, cache: 1h }
```

| Key | Default | |
|---|---|---|
| `root` | | The folder, relative to the config file. The files of the folders in it too; a link to a file is read, a link to a folder is not followed. |
| `index` | `index.html` | The file of a folder: `/docs/` and `/docs` get `/docs/index.html` |
| `spa` | `false` | A request that accepts `text/html` (a browser's navigation), for a path without file and without `.` in its last segment, gets the index of the root: the routes of a single-page application |
| `cache` | | The `max-age` of the files, a duration. The index files always get `no-cache`, as every file without `cache`: the browser asks again, and gets 304 when the file didn't change. |
| `maxSize` | 256 MiB | Of all the files: more fails the start |

It answers `GET` and `HEAD`; other methods, and paths without a file, go to the next plugins. A path is
percent-decoded: `/a%20b.txt` is the file `a b.txt`. It is looked up as it is, so `..` finds no file.

Every response has an `ETag`, a hash of the content. A request whose `If-None-Match` has it gets 304 without a body.
`app.js.br` and `app.js.gz` next to `app.js` are sent instead of it to the clients that accept `br` or `gzip`, with
`Content-Encoding`, `Vary: Accept-Encoding` and a tag of their own. They are also files of their own:
`/app.js.br` gets them as they are.

## Writing a plugin

A plugin type implements `HttpPlugin`, and is registered with `register_http_plugin!`. Its `new` reads the entry, and its
`routes` add the routes, once, for all the threads of the server: what they share must be read only, or thread safe.

```rust
use std::sync::Arc;

use nodenative::http::{HttpPlugin, HttpServer, PluginContext, Request, Routes, StatusCode, add_nodes, text};
use nodenative::{Engine, NodeResult, Registry};
use serde::Deserialize;

struct Hello {
    greeting: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HelloParams {
    greeting: Option<String>,
}

impl HttpPlugin for Hello {
    // In the node's new(), before the engine starts. A ConfigError tells where the entry is wrong.
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let params: HelloParams = ctx.params()?;
        Ok(Self { greeting: params.greeting.unwrap_or_else(|| "hello".into()) })
    }

    // The routes, under the plugin's path: GET /api/hello/ann gets "hi ann"
    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/hello/:name", move |request: Request| {
            let hello = self.clone();
            async move {
                let name = request.values().str("name").unwrap_or_default();
                text(StatusCode::OK, format!("{} {name}", hello.greeting))
            }
        })?;
        Ok(())
    }
}

nodenative::http::register_http_plugin!(Hello);

let mut registry = Registry::new();
add_nodes(&mut registry)?;
let mut engine = Engine::new(registry);
let config = "
nodes:
  - name: web
    type: HttpServer
    params:
      listeners: [{ http: '127.0.0.1:0' }]
      plugins: [{ type: Hello, path: /api, greeting: hi }]
";
engine.configure(&nodenative::config::parse_yaml(config, "web.yaml")?)?;
engine.start()?;
let addresses = engine.with_node("web", |server: &HttpServer| server.addresses())?;
assert_ne!(addresses[0].port(), 0);
engine.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

`ctx.params()` reads the keys of the entry besides `type`, `path` and `roles`; `#[serde(deny_unknown_fields)]` refuses
the others. A plugin that reads no params gets no keys: one is an error. `ctx.entry()` gives the whole entry, for a
plugin that checks its keys itself, and `ctx.node()` the context of the node.

A route gets the `Request`, with its whole body, and returns one of:

| Returns | Does |
|---|---|
| `Response` (`text()`, `empty()`, or one of `http`) | answers |
| the `Request` | lets the next routes run, and the next plugins |
| `Outcome` | either |
| a `Result` of them | an error gets 500 |

The body of a `Response` is a `Body`: bytes (`body(bytes)`, `Body::from`), which it holds without an allocation, or
any other body, a stream for example, with `Body::boxed`.

A plugin that authenticates sets the user with `request.set_principal(Principal { name, roles, scheme })`, gives the
request back, and has a `challenge()` for the 401 of the plugins with `roles`. It refuses wrong credentials with 401 at
once, and lets a request without credentials go on: the `roles` of the next entries decide. What a plugin leaves for
the next ones goes in `request.extensions_mut()`.

`add_server(&mut registry, plugins)` adds the node with the plugin types of an `HttpPlugins`, instead of those of
`register_http_plugin!`: for tests, or a program that chooses them.

## Routes

A route of a method (`get`, `post`, `put`, `delete`, `patch`, or `route(method, ...)`) matches the whole path. A route
of every method (`any`) also matches the paths under it: `any("/files", ...)` gets `/files/a/b`.

The routes that match a request run from the one that matches the shortest part of the path; at the same length, those
of every method first, then in the order they were added. Each one finds in `Request::path()` what follows its matched
part, from the `/` that ends it if it does: a plugin at `/api` with `any("/files/", ...)` sees `/a/b` for
`/api/files/a/b`, and `/` for `/api/files/`. The paths are matched as the client sent them, percent-encoded.

`Routes::handle()` runs routes without a server, e.g. in a test.

## URI templates

A `UriTemplate` is a path with parameters, matched against the paths of requests.

| Template | Matches | Values |
|---|---|---|
| `/users/{id}` or `/users/:id` | `/users/42` | `id`: `42`, one segment, `[^/]+` |
| `/files/{name}.json` | `/files/a.b.json` | `name`: `a.b`, the most that lets the rest match |
| `/flights/{leg:Leg}` | `/flights/LHR-JFK` with the format `Leg` | `leg`, with a child for each parameter of `Leg` |
| `/v[0-9]+/status` | `/v2/status` | the rest is a regular expression, without capturing groups: `(?:a\|b)`, not `(a\|b)` |

`:name` is a parameter at the start of the template or after `/`; elsewhere `:` is text. A template of text and
parameters of one segment is matched in one pass, without a regular expression; `.` still matches any character there,
as in a regular expression. The others are a regular expression, built once.

A match covers the whole path (`End::Whole`), a beginning of it (`End::Prefix`), or whole segments (`End::Segments`):
`/api` matches `/api` and `/api/x`, not `/apis`. The plugins and the routes of every method match `Segments`, those of a
method `Whole`.

```rust
use nodenative::http::{End, UriFormats, UriTemplate, UriValue};

let mut formats = UriFormats::default();
formats.add("Airport", "[A-Z]{3}")?.add("Leg", "{from:Airport}-{to:Airport}")?;
let flights = UriTemplate::with_formats("/flights/{leg:Leg}/:day", &formats)?;
let mut values = UriValue::default();
assert_eq!(flights.extract("/flights/LHR-JFK/mon/seats", End::Segments, &mut values), Some(20));
assert_eq!(values.get("leg").and_then(|leg| leg.str("to")), Some("JFK"));
assert_eq!(values.str("day"), Some("mon"));
assert_eq!(flights.matches("/flights/LHR-JFK", End::Whole), None);
# Ok::<(), nodenative::http::UriTemplateError>(())
```

The formats of the node's templates are those of `HttpPlugins::add_format`.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| The node's thread is the server's first thread | The server has threads of its own, a tokio runtime | hyper runs on tokio; the threads of the engine stay for the nodes |
| `setup(router, thread)` on each thread | `routes(self: Arc<Self>, routes)` once | tokio moves the tasks between its threads: a request has no thread of its own |
| A handler gets the connection and sends the response | A route takes the `Request`, and returns a `Response` or gives the request back | Who owns the request says who answers |
| `h3` listeners | An error: not there yet | QUIC comes later |
| Ports from 1 to 65535 | Port 0 for a free one, `addresses()` tells it | Tests run in parallel |
| `responseTimeout` closes the connection | Answers 503 | The client knows why, and HTTP/2 shares the connection with other requests |
| `idleTimeout` and `responseTimeout` in whole seconds | Any duration | |
| `UriTemplateFormat::AddGlobalFormat()` | `UriFormats`, and `HttpPlugins::add_format()` | No global state |
| `.` of a simple template matches a byte | It matches a character | Paths are UTF-8; the same as the regular expression |
| The keys of a plugin in `NN_REGISTER_HTTP_PLUGIN` | `ctx.params()` with `deny_unknown_fields` | serde checks them, and their types |
| `init()`, `onRegisterMsg()` and `close(thread)` of a plugin | None yet | They come with the plugins that publish and subscribe |
| A StaticFile response copies its file | It shares the bytes of the file | No copy of a large file for each request |
| StaticFile serves a file whose name is not UTF-8 | An error at start | Paths are UTF-8 |
| BasicAuth, TokenAuth, SslAuth, OAuth, KerberosAuth, MsgPublisher, Lvc, Table, Symbols, MsgSubscriber | None yet | They come in the next PRs |
