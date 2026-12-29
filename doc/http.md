# HTTP server

The `HttpServer` node serves HTTP/1.1, HTTP/2 and HTTP/3 from the engine, with plugins that the config mounts at paths.
It is in the crate `nodenative-http` (the feature `http` of `nodenative`, on by default). It runs on threads of its own,
a tokio runtime, with hyper, and quinn and h3 for HTTP/3: the node's thread doesn't serve requests. A GET of a small
file from a client on the same machine takes about 50 µs over HTTP/1.1, 70 µs over HTTP/2 with TLS and 100 µs over
HTTP/3, about as long as with the C++ server ([benchmarks](benchmarks.md#http-round-trip)).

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
        - h3: 0.0.0.0:8443          # HTTP/3 over QUIC, on a UDP port; the keys of https
          cert: cert.pem
          key: key.pem
      idleTimeout: 30s              # a connection without request, or a request head that doesn't end (30s)
      responseTimeout: 60s          # a request without response gets 503 (60s)
      maxBodySize: 1048576          # bytes of a request body; a larger one gets 413 (1 MiB)
      plugins:
        - { type: Hello, path: /api, roles: [admin, trader] }
```

A program gets the node type with `Registry::collect()` if it names the crate (`use nodenative::http as _;`), or adds
it with `nodenative::http::add_nodes(&mut registry)`.

Every listener is a map with one protocol, `http`, `https` or `h3`, and its `host:port`: `:8080` listens on every address,
`[::1]:8080` on one of IPv6, and port 0 on a free port, which `HttpServer::addresses()` tells. The node listens from
`start_publish`, once every node receives, because a request may publish a message. It closes in `pre_stop_publish`:
it stops accepting, lets the requests that run end (5 s at most), and closes the connections. A port that is taken
fails the start of the engine.

A request that a client sends over TLS with a certificate has it in `Request::peer_certificates()`.

An `h3` listener serves HTTP/3 over QUIC, on a UDP port: the port of an `https` listener may serve both. QUIC uses
TLS 1.3. The answers of the `https` listeners tell the clients where it is, with the port of the first
`h3` listener: `Alt-Svc: h3=":8443"; ma=86400`. Its requests go through the same plugins, with the same limits.

A QUIC connection closes when no request ran for `idleTimeout`, or when the server stops. The server sends GOAWAY, lets
the requests that run end, and closes once the client has closed, or after about three probe timeouts of QUIC (RFC
9002): a close drops the data not sent yet. Meanwhile it pings the client every third of `idleTimeout`, so that a long
request keeps its connection; a client that answers nothing for `idleTimeout` is gone. While the server stops, a
client that comes is refused at once.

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

In the JSON of MsgPublisher, MsgSubscriber, Lvc and Symbols, a [`SymbolIdOf`](symbols.md#a-symbol-in-a-field-symbolidof)
field is the text of its symbol in the engine's tables, both ways: `{"with":"MSFT"}`. A name that is not in the table
gets 400 `{"error":"with: no symbol IBM in the table main"}`; a number is an ID, `null` none.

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

## MsgPublisher

The plugin `MsgPublisher` publishes the messages that requests bring as JSON: a form or a script can send an order.

```yaml
nodes:
  - type: HttpServer
    name: web
    thread: web
    params:
      listeners: [{ http: ':8080' }]
      plugins:
        - type: MsgPublisher
          path: /publish
          symbols: main
          messages:
            Orders: trading.Order
            Book: { type: md.Book, capacities: [64, 256] }
```

| Key | | |
|---|---|---|
| `messages` | required | The names it publishes and their types, as the `messages` of a TcpSubscriber: a type, or `{type, version, capacities}` |
| `symbols` | | The symbol type of the paths. Without it, the messages have no symbol. |

`POST /publish/Orders/AAPL`, or `POST /publish/Orders` without symbol, has the JSON of a message as its body, or an
array of them. Missing fields get their defaults ([versions](records.md#versions)), else 0. Every message is read
before any is published: one that is wrong publishes none.

| Answer | When |
|---|---|
| 200 `{"published":2}` | Published |
| 400 `{"error":"[1] qty: -1 is not an unsigned integer"}` | The body is not JSON, not an object or an array of objects, or a message is wrong: `[i]` is its place in the array |
| 404 `{"error":"no message Trades here"}` | A name it doesn't publish |
| 404 `{"error":"unknown symbol IBM"}` | A symbol that is not in the table: it never adds one |

A symbol is the name of a `MainSymbol` (`BRK%20B` for `BRK B`) in a table that `MainSymbol` tells apart, else its ID.

The messages are published on the node's thread, as a node publishes: the threads of the server send it the requests,
and it publishes them in the order they came, a batch in each turn of its loop. A request wakes the thread if it
sleeps; an idle MsgPublisher doesn't wake it. The nodes of the other threads get
them through a `Disruptor` node. On the engine's thread (no `thread`), the requests wait for `Engine::run` or
`Engine::poll`. When the server closes, it publishes the requests that wait.

`GET /publish` with a WebSocket publishes its messages, each a JSON object; `id`, any JSON, comes back in the answer.
They are published in the order they came, and answered in that order. A failed one doesn't close the WebSocket.

| Message | Answer |
|---|---|
| `{"id":1,"message":"Orders","symbol":"AAPL","data":{"qty":5}}` | `{"id":1,"published":1}` |
| `{"id":2,"message":"Orders","data":[{"qty":5},{"qty":6}]}` | `{"id":2,"published":2}`: no symbol |
| `{"id":3,"message":"Trades","data":{}}` | `{"id":3,"error":"no message Trades here","status":404}`: the error and the status of a POST |
| `nope` | `{"error":"a message is a JSON object: {\"message\": ..., \"data\": ...}","status":400}` |

## MsgSubscriber

The plugin `MsgSubscriber` sends the messages of the engine to browsers as they are published: a streamed response
on HTTP/1.1, HTTP/2 and HTTP/3, a WebSocket on any of them, or long polling.

```yaml
nodes:
  - type: HttpServer
    name: web
    thread: web
    params:
      listeners: [{ http: ':8080' }]
      plugins:
        - type: MsgSubscriber
          path: /api/stream
          messages: [Quotes, "/Book.*/"]
          symbols: main
```

| Key | Default | |
|---|---|---|
| `messages` | required | The names it sends: names, or regular expressions between slashes, as the `messages` of a Disruptor |
| `symbols` | | The symbol type of the messages, to send their symbols by name. Without it, by ID. |
| `capacity` | 4096 | Of its ring, in messages: from 2 to 2^31 |
| `history` | 1000 | The messages it keeps for the clients that come back, at most 10 000 000 |
| `heartbeat` | `15s` | How often a client that got nothing gets the number of the last message |
| `maxClientBuffer` | 1048576 | The bytes that may wait for a client: more, and it is disconnected |

Each message is a JSON object, numbered from 1 at the start:

```json
{"seq":12,"message":"Quotes","symbol":"AAPL","data":{"time":"2026-12-21T10:00:00Z","price":101}}
```

| Request | Gets |
|---|---|
| `GET /api/stream` | A line of JSON per message (`application/x-ndjson`), for `fetch()` and a `ReadableStream`. The first line is `{"seq":N}`, the number of the last message; it comes again as a heartbeat when nothing else came. |
| The same with `Accept: text/event-stream` | Server-Sent Events, for an `EventSource`: `id: 12`, `event: Quotes` and `data:` its JSON. The first part and the heartbeat are a comment, `: 12`. An `EventSource` that reconnects sends `Last-Event-ID`, and gets the messages it missed. |
| A WebSocket on the same path | A text message per line of JSON, the first `{"seq":N}`. The messages of the client are ignored, up to 4096 bytes: a larger one closes the WebSocket with 1009. |
| `GET /api/stream/poll?after=12&timeout=25` | Long polling: `{"seq":N,"events":[...]}`, at once when there are messages after 12, else when one comes, or after `timeout` seconds (25 by default, at most 60, 0 for now) |

| Parameter | |
|---|---|
| `messages=Quotes,Orders` | Only these names |
| `symbols=AAPL,MSFT` | Only these symbols: it needs the plugin's `symbols` |
| `after=12`, or the header `Last-Event-ID` | First the messages after 12 that it still keeps. Without it, the messages from now on. |
| `limit=100` | The stream ends after 100 messages; a WebSocket closes with 1000 (`limit`) |

When some messages after `after` are not kept anymore, or the number is from before a start, a stream first sends
`{"lost":true}` (`event: lost` and `data: {}`), and a long poll answers `"lost":true`.

| Answer | When |
|---|---|
| 400 `{"error":"limit is a number of messages: 0"}` | A `limit` that is not a number of digits, or 0 |
| 400 `{"error":"after is the number of a message: x"}` | An `after` or a `Last-Event-ID` that is not a number of digits |
| 400 `{"error":"timeout is seconds, at most 60: 61"}` | A `timeout` of a long poll that is not a number of digits, or more than 60 |
| 400 `{"error":"symbols needs the plugin's symbols"}` | `symbols` without the plugin's `symbols` |
| 404 `{"error":"no message Trades here"}` | A name it doesn't send |
| 404 `{"error":"unknown symbol IBM"}` | A symbol that is not in the table |

```js
const response = await fetch('/api/stream?messages=Quotes');
const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
let rest = '';
for (;;) {
  const {value, done} = await reader.read();
  if (done) break;
  const lines = (rest + value).split('\n');
  rest = lines.pop();
  for (const line of lines) { const event = JSON.parse(line); if (event.message) show(event); }
}
```

The publishers write each message into a ring of the server's node, as for a [MsgPrinter](text.md), and the node's
thread reads it in each turn of its loop: it encodes each message once, and keeps the last ones. Each client is a task
of the server's threads, which copies what the client wants of them at its own pace: a client costs a copy and a
write, not an encoding. The plugin keeps the last `history` messages, and more while they are within the last
`maxClientBuffer` bytes.

A client with more than `maxClientBuffer` bytes to send is disconnected: a stream ends with an error, a WebSocket
closes with 1008 (`too slow`). So is a client that falls so far behind that the plugin no longer keeps the messages it
hasn't got, e.g. one that reads nothing. A stream and a long poll have no response timeout, and keep their connection
from being idle. When the server stops, the streams end, the long polls answer, and the WebSockets close with 1001.

The thread of the server publishes none of these names: it would wait for itself when the ring is full, and the start
refuses it. A MsgPublisher whose messages it sends is on another server, on another thread.

## Lvc

The plugin `Lvc` answers with the latest messages that LVC nodes keep, as JSON.

```yaml
nodes:
  - { type: LVC, name: latest, params: { symbols: main, messages: [Quotes] } }
  - type: HttpServer
    params:
      listeners: [{ http: ':8080' }]
      plugins:
        - { type: Lvc, path: /latest, messages: [Quotes], symbols: main }
```

| Key | | |
|---|---|---|
| `messages` | required | A list of the names it serves, each kept by an LVC node |
| `symbols` | required | The symbol type of the LVC nodes |

`GET /latest/Quotes/AAPL` gets `{"symbol":"AAPL","version":2,"message":{"time":"1970-01-01T00:00:00Z","price":101}}`,
404 if the symbol has no message. `GET /latest/Quotes` gets an array of them, of every symbol that has a message. The
version counts the messages of the symbol. Every thread of the server reads the LVC, without waiting for its writers.
The start fails if no LVC node keeps a name.

## Symbols

The plugin `Symbols` serves the symbol tables: their sizes, their symbols, the IDs of symbols, and new symbols.

```yaml
      plugins:
        - { type: Symbols, path: /symbols, symbols: [main, test.Stock], maxList: 100 }
        - { type: Symbols, path: /admin, symbols: test.Stock, operations: [create], roles: [admin] }
```

| Key | Default | |
|---|---|---|
| `symbols` | required | The symbol types of the tables it serves, one or a list |
| `operations` | `[info, list, get, find]` | What it answers: `info`, `list`, `get`, `find`, `create` |
| `maxList` | 1000 | The most symbols of an answer |

| Operation | Request | Answer |
|---|---|---|
| info | `GET /symbols`, `GET /symbols/test.Stock` | All the tables, or one: `{"type":"test.Stock","version":1,"parents":["main"],"identity":"main","size":2,"capacity":4,"arrays":{"listings":2}}` |
| list | `GET /symbols/main/symbols?from=0&limit=100` | `{"size":3,"symbols":[{"id":0,"symbol":{"name":"AAPL"}},...],"next":2}`, `next` when more follow |
| get | `GET /symbols/main/symbols/AAPL`, `GET /symbols/main/ids/0` | `{"id":0,"symbol":{"name":"AAPL"}}`, 404 for none |
| find | `POST /symbols/main/find` with the JSON of a symbol | `{"id":1}`, 404 for none. With an array: an array, `{"id":null}` for one that is not there. |
| create | `POST /admin/test.Stock/symbols` with the JSON of a symbol, or an array | `{"id":0,"created":true}` for each: the ID of the symbol with its identity, added if there is none, with its arrays up to the capacities of the table |

Every symbol of a body is read before any is added. When the table has no room for all the new ones, it answers 507
and adds none. A symbol given twice is added once. The server logs each symbol it adds, with the user of the request.
The tables are read and written from any thread: every thread of the server answers at once.

A new symbol has the [levels](symbols.md#filling-the-levels) of the fields its JSON names filled, whole: `{"h":
{"name": "AAPL"}}` fills the name only, and a node that knows stocks fills the rest later; with `"currency"` the
stock's level is filled too, its fields that the JSON doesn't name with 0.

## Table

The plugin `Table` serves the engine's [tables](tables.md): the rows of the queries of its config, of its tables of
reference data or of SQL. A request names a query, and gives its parameters; it never gives the query.

```yaml
      plugins:
        - type: Table
          path: /ref
          queries:
            venues: venues                                                # every row of the table venues
            byCountry: { table: venues, key: [country], columns: [code, lot] }
            one: { table: venues, key: [country, code], columns: name }
            fees: { sql: "SELECT * FROM fees WHERE venue = $1 AND tier >= $2", params: [venue, tier] }
```

| Key of a query | Default | |
|---|---|---|
| `table` | required | The name of the table; a query that is only a name has every row and column |
| `key` | none | The key columns, one or a list: the parameters of a request |
| `columns` | all | The columns of the answer, one or a list |
| `sql` | instead of `table` | A query of [DuckDB](duckdb.md) over the tables, and files relative to the folder of the config |
| `params` | none | With `sql`, one or a list: the parameters of a request, the values of `$1`, `$2`... in this order |

| Request | Answer |
|---|---|
| `GET /ref/venues` | `[{"code":"XNYS","name":"NYSE","country":"US","lot":100},{"code":"XLON","name":"LSE","country":"GB","lot":null}]` |
| `GET /ref/byCountry?country=US` | the rows of the key, in the order of the table: `[{"code":"XNYS","lot":100}]`; `[]` for none |
| `GET /ref/byCountry` | 400 `{"error":"the query byCountry needs the parameter country"}` |
| `GET /ref/fees?venue=XNYS&tier=1` | the rows of the query: `[{"venue":"XNYS","tier":1,"fee":0.25}]` |
| `GET /ref/fees?venue=XNYS&tier=0%20OR%201%3D1` | 400, the error of DuckDB: `0 OR 1=1` is a value that isn't a number |
| `GET /ref/nope` | 404 `{"error":"no query nope here"}` |

A row is an object with a key for each column, in the order of the table. Numbers and booleans are JSON numbers and
booleans, texts, timestamps and durations strings (`"2025-12-20T10:00:00Z"`, `"1.5s"`), a null cell and a float that is
not finite `null`. The answer of each key is made at the start, so a request costs a lookup and no copy.

A query of SQL runs at each request, on a thread of tokio's blocking pool, one query at a time
([`Queries`](duckdb.md#in-the-engine)): the threads of the server go on meanwhile. DuckDB binds the parameters in a
prepared statement, and casts them to the types the query gives them: they are values, never SQL. A value that the
query refuses, or a query with another number of parameters, gets 400 with the error of DuckDB. `sql` needs a registry
with DuckDB (`nodenative::duckdb::add_to()`, or the feature `duckdb` of nodenative, on by default): without, it is an
error of the config.

## Users and roles

The plugins that authenticate find the user of a request and set it as its `Request::principal()`: a name, roles, and
the scheme that authenticated it. They don't refuse a request without credentials: the next plugins run, and the
`roles` of an entry decide. Credentials that are wrong get 401 at once.

The users are a [table](tables.md) of the engine, named `users` by default, with the columns `name`, `roles` (names
separated by `,` or spaces) and `password`: a CSV file, or rows in the config. A row without a name is skipped.

```yaml
tables:
  - name: users
    rows:
      - { name: ann, roles: "admin, trader", password: "$pbkdf2-sha256$600000$OL+IuSPY2YNlIC/ZmdgpiQ$iNfaB..." }
      - { name: bob, roles: trader }        # no password: only another scheme authenticates bob
nodes:
  - type: HttpServer
    params:
      listeners: [{ https: ':8443', cert: cert.pem, key: key.pem }]
      plugins:
        - { type: BasicAuth }                                 # finds the user of a request, if it has credentials
        - { type: Hello, path: /api, roles: [admin, trader] } # only for these roles
```

A password is kept as a hash. `nn-auth hash-password` reads it from the first line of its input, not from the command
line, which `ps` shows and the shell keeps, and writes `$pbkdf2-sha256$ITERATIONS$SALT$HASH`: PBKDF2-HMAC-SHA256, with
600,000 iterations and a random salt (`hash_password()`). The format is the C++ version's: a table works with both.

```text
$ echo 's3cret pass' | nn-auth hash-password
$pbkdf2-sha256$600000$OL+IuSPY2YNlIC/ZmdgpiQ$iNfaBOmP84OOh7Tbm8zcjW1XIm3m8Fvy9AKU4qj7e+k
```

Checking a password takes about 0.3 s, on purpose: a stolen table is slow to attack. BasicAuth checks it on tokio's
blocking threads, not on those that serve requests. Then it remembers the user and the password, as a keyed hash of
them, up to 10,000, so the next requests of the user cost a SHA-256.

## BasicAuth

`Authorization: Basic` with the name and the password of a user. Use it over https: the password is in every request.

| Key | Default | |
|---|---|---|
| `users` | `users` | The table of users |
| `realm` | the node's name | Of the challenge: `Basic realm="web", charset="UTF-8"` |

An unknown user, or one without a password, takes as long as a wrong password: the time of an answer doesn't tell
which users exist. Credentials that are not base64, or have no `:`, get 401. The configuration fails when the table is
not there, has no column `name`, has a user twice, or has no user with a password.

## TokenAuth

A token for each client, such as a service: `Authorization: Bearer TOKEN`, or another header with the token alone
(`header: X-API-Key`).

```yaml
tables:
  - name: apiKeys
    rows:
      - { hash: 235c4be62ada13ad1c12c033ad6da99a7957201a81f96621f0890b7c3b0c7cdd, name: pricer, roles: trader }
nodes:
  - type: HttpServer
    params:
      listeners: [{ https: ':8443', cert: cert.pem, key: key.pem }]
      plugins:
        - { type: TokenAuth, tokens: apiKeys }
```

| Key | Default | |
|---|---|---|
| `tokens` | required | The table of tokens: `hash`, `name`, and `roles` unless `users` gives them |
| `users` | | A table of users: the roles of the token's user come from it, and each name must be there |
| `header` | `Authorization` | The header of the token |

The table keeps the SHA-256 of each token in hexadecimal, not the token: a copy of the config doesn't give the tokens.
A token is random, so a fast hash is enough. `nn-auth new-token` writes a new token (32 random bytes, base64url), for
the client, and its hash, for the table (`new_token()`, `token_hash()`).

```text
$ nn-auth new-token
token l_ax8Ua8-hog-qeSd72pYt1g48yT-P5isGr6uIMv2cc
hash  235c4be62ada13ad1c12c033ad6da99a7957201a81f96621f0890b7c3b0c7cdd
```

A wrong token gets 401 at once, with `Bearer error="invalid_token"`. With a header of its own, TokenAuth gives no
challenge to the 401 of the plugins with `roles`, and a wrong token gets `Bearer`. The configuration fails when a hash
is not 64 hexadecimal digits, when a token is in the table twice, or when the user of a token is not in `users`.

## SslAuth

The certificate of the client names the user: it needs a listener with `clientCa`, `https` or `h3`.

```yaml
      listeners:
        - { https: ':8443', cert: cert.pem, key: key.pem, clientCa: clients-ca.pem }
      plugins:
        - { type: SslAuth, users: users }
        - { type: StaticFile, path: /admin, roles: [admin], root: admin }
```

| Key | Default | |
|---|---|---|
| `name` | `commonName` | The field of the certificate that is the user's name: `commonName`, `email` (the first e-mail of its subjectAltName), `subject` (RFC 2253: `CN=ann,O=Example`), or `fingerprint` (its SHA-256 in hexadecimal) |
| `users` | | A table of users: the user must be there, and gets its roles |

Without `users`, every certificate that the authorities signed is a user without roles: enough for `roles: "*"`. A
request without a certificate, or whose user is not in the table, goes on to the next plugins: SslAuth has no
challenge, and refuses nothing.

`Request::peer_certificate()` gives the fields of the client's certificate to any plugin, read once for the
connection: `subject`, `common_name`, `emails`, `dns_names`, `issuer`, `serial_number` and `fingerprint`. They are those
of the C++ version, which reads them with OpenSSL. The subject is written as `X509_NAME_print_ex` writes it with
`XN_FLAG_RFC2253`: the last attribute first, OpenSSL's short names, `\,` and the other escapes, `\C3\A9` for the bytes
that are not ASCII, and an attribute other than the 28 usual ones as its OID, `#` and its DER.

## OAuth

OAuth 2.0 access tokens that are JWTs (RFC 9068), signed by their issuer, e.g. Keycloak, Entra ID, Okta, Auth0:
`Authorization: Bearer` with a token. The server checks the signature with the public keys of the issuer (its JWK
set), and the claims: `exp` and `nbf` (with a leeway for the clocks), `iss`, `aud`. It never asks the issuer about a
token.

```yaml
plugins:
  - type: OAuth
    issuer: https://login.example.com/realms/main            # iss of the tokens
    audience: trading-ui                                     # optional: aud must have it
    jwks: https://login.example.com/realms/main/protocol/openid-connect/certs   # or a file: keys.json
    rolesClaim: realm_access.roles                           # optional: the roles in the token
  - { type: TokenAuth, tokens: apiKeys }                     # after OAuth: the other Bearer tokens
```

| Key | Default | |
|---|---|---|
| `issuer` | required | The `iss` of the tokens |
| `audience` | | `aud` must have it: a text, or a list with it |
| `jwks` | required | The keys of the issuer: a URL, `https://` or `http://`, or a file, read once |
| `jwksCa` | the system's authorities | The authorities of the certificate of an `https` URL, a PEM file |
| `refresh` | `1h` | How often the keys of the URL are read again |
| `leeway` | `60s` | For the clocks: a token is good until `exp` and the leeway, and from `nbf` less the leeway |
| `name` | `sub` | The claim that is the user's name, e.g. `email` or `preferred_username` |
| `rolesClaim` | | The claim of the roles: a list, or a text such as the `scope`, `"read write"` |
| `users` | | A table of users: the user must be there, and gets its roles; `rolesClaim` is not read |

A claim is a member of the payload, else a path through objects with `.`: `realm_access.roles`.

The algorithms are RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512 and EdDSA (Ed25519). A key is used
only with an algorithm of its type, and with its own `alg` when it has one. `none` and HMAC (HS256), with a secret
that the issuer and the server would share, are refused. RSA keys have 2048 to 8192 bits. The keys for encryption
(`"use": "enc"`), of HMAC and of other types (X25519, Ed448) are skipped. A file without a key that signs is an error
of the configuration.

The server reads the keys of the URL when it starts, then when they are older than `refresh`. A token of a key that it
doesn't know reads them again, at most every 10 s: the issuer may have a new key. Until the first keys arrive, the
requests with a token wait; without keys they get 503, `The keys of the issuer of the tokens are not available`. A
reading takes 10 s and 1 MiB at most. One that fails is logged, and the keys stay. The stop drops a reading that runs.

The plugin remembers each token it checked until the token expires, up to 10,000, then forgets them all: the next
requests with the token cost a lookup and no signature. A token checked before stays good when its key leaves the set.

A wrong token gets 401 with `error="invalid_token"` and why (RFC 6750), e.g. `Bearer error="invalid_token",
error_description="the token expired"`. The control characters of the reason, which the `kid` of a token may bring,
become `?`. A request without a token, or with one that is not a JWT (three parts separated by `.`), goes on to the
next plugins: put TokenAuth after OAuth.

| `error_description` | |
|---|---|
| `the token expired` | `exp` and the leeway are past |
| `the token is not valid yet` | `nbf` less the leeway is to come, or `nbf` is not a number |
| `the token is of another issuer`, `the token is for another audience` | `iss` is not `issuer`, `aud` doesn't have `audience` |
| `the token has no exp`, `the token has no sub` | Or of the claim of `name`; an empty name is none |
| `unknown user` | With `users`: the name is not in the table |
| `no key a for ES256` | No key of the set has the `kid` of the token and its algorithm |
| `the signature of the JWT is wrong` | A key was found |
| `the algorithm none is refused` | Or HS256, or another algorithm |
| `not a JWT: a part is not base64url`, `the header of the JWT has no alg`, `crit is not supported`, `the payload is not a JSON object` | A JWT that is not well formed |

## KerberosAuth

The users of a Kerberos realm or an Active Directory domain, without a password: the browser of a user logged in to the
domain sends a ticket for the service (SPNEGO, RFC 4559: `Authorization: Negotiate`). It needs nodenative-http built
with the feature `gssapi`, the GSSAPI of MIT Kerberos (`brew install krb5`, `apt install libkrb5-dev`): `cargo build
--features nodenative/gssapi`. Without it, a config with KerberosAuth fails.

The build finds MIT's `krb5-config` in `NNATIVE_GSSAPI_DIR/bin`, in the folder of Homebrew's krb5, then in the `PATH`.
macOS' own `krb5-config` is Heimdal's, which has no `gss_acquire_cred_from()`: the build refuses it.

```yaml
plugins:
  - type: KerberosAuth
    keytab: /etc/web.keytab                      # the keys of HTTP/web.example.com@EXAMPLE.COM
    realm: EXAMPLE.COM                           # optional: only its users, named without it: alice
    users: staff                                 # optional: the user must be in the table, which gives the roles
```

| Key | Default | |
|---|---|---|
| `keytab` | Kerberos' default, `KRB5_KTNAME` | The file of the service's keys, from `kadmin`, or `ktpass` for Active Directory |
| `principal` | any of the keytab | The service's: `HTTP/web.example.com@EXAMPLE.COM` |
| `realm` | | Only its users, named without it: `alice`; else the name is the whole principal, `alice@EXAMPLE.COM` |
| `users` | | A table of users: the user must be there, and gets its roles; else a user without roles, enough for `roles: "*"` |
| `keepConnection` | `true` | An HTTP/1.1 connection keeps its user for its next requests |

The service's principal is `HTTP/` and the name of the server that the browser has in its URL. The browser sends a
ticket only to the servers its policy allows (Chrome and Edge: `AuthServerAllowlist`; Firefox:
`network.negotiate-auth.trusted-uris`). It asks for one after a 401 with `WWW-Authenticate: Negotiate`, so put the
plugins that need a user behind `roles`.

A ticket is checked on tokio's blocking threads: the keytab and the replay cache, which refuses a token seen before, are
files. The response has the server's token (`WWW-Authenticate: Negotiate ...`), with which the browser checks that the
server has the key.

Browsers treat Negotiate as an authentication of the connection: after the handshake they send the next requests of an
HTTP/1.1 connection without a ticket. With `keepConnection` the connection keeps its user for them, as IIS does
(`Request::keep_principal()`); a new ticket replaces it, a wrong one removes it. Don't put a proxy that shares its
connections to the server between users in front of it. HTTP/2 and HTTP/3 have no authentication of the connection (RFC
9113): there each request needs its ticket, and browsers based on Chromium switch to HTTP/1.1 for a server that asks for
Negotiate.

A ticket of a user that the realm or the table doesn't have authenticates nobody: the request goes on, and the plugins
with roles answer 401. A ticket that is wrong, a replay or for another service gets 401.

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
plugin that checks its keys itself, and `ctx.node()` the context of the node: its symbol tables, LVC readers and
publishers. They name the [symbols of their messages](nodes.md#symbols-of-a-message): a plugin with `symbols` gives
`MsgSymbols::table_or_any(Some(&store))`, which takes the messages about no symbol too, as MsgPublisher does.

The routes run on the threads of the server, the node and its publishers on the node's thread. A plugin that publishes
gives `ctx.poll()` a function that takes the work the routes send it, e.g. through a channel, and does it on the node's
thread. The node calls it in each turn of the thread, and while it closes, for the requests that wait for it. A thread
that sleeps calls it every `interval`: a plugin that knows when it has work gives `ctx.poll_due(poll, due)` instead,
and its routes wake the thread when they sent the work, with a waker of the node (`ctx.node().waker()`). A thread that
sleeps then calls `poll` when it is woken, by the waker or by the ring of the node, and at the time that `due` gives
(`None`: no timer), as for [nodes](nodes.md#pollers). MsgPublisher and MsgSubscriber do.

```rust,ignore
let waker = ctx.node().waker();                    // Send: for the routes
ctx.poll_due(move || jobs.publish_all(), || None); // no timer: the routes wake the thread
// in a route, after it sent the job:
waker.wake();
```

A route gets the `Request`, with its whole body, and returns one of:

| Returns | Does |
|---|---|
| `Response` (`text()`, `json()`, `empty()`, or one of `http`) | answers |
| the `Request` | lets the next routes run, and the next plugins |
| `Outcome` | either |
| a `Result` of them | an error gets 500 |

The body of a `Response` is a `Body`: bytes (`body(bytes)`, `Body::from`), which it holds without an allocation, or
any other body, a stream for example, with `Body::boxed`.

A plugin that authenticates sets the user with `request.set_principal(Principal { name, roles, scheme })`, gives the
request back, and has a `challenge()` for the 401 of the plugins with `roles`. It refuses wrong credentials with 401 at
once, and lets a request without credentials go on: the `roles` of the next entries decide. What a plugin leaves for
the next ones goes in `request.extensions_mut()`, and the headers it adds to their response in
`request.add_response_header()`. A plugin that authenticates the connection, as Negotiate does, keeps its user for the
next requests of an HTTP/1.1 connection with `request.keep_principal()`, which they read with `kept_principal()`.

A plugin that works on its own when the server starts, as OAuth reads the keys of its issuer, does it in
`start(self: Arc<Self>)`. It runs in the server's runtime, so it may `tokio::spawn`; the tasks are dropped when the
server stops.

A route accepts a WebSocket with `WebSocket::accept`, which answers the handshake and runs the handler in a task of
its own: on the connection on HTTP/1.1 (`Upgrade`), on the stream of the request on HTTP/2 (extended `CONNECT`, RFC
8441) and HTTP/3 (RFC 9220). The routes see the last two as a `GET` with `Upgrade: websocket`: one route for all.

```rust
use nodenative::http::{Routes, StatusCode, WebSocket, WebSocketOptions, text};

let mut routes = Routes::default();
routes.get("/echo", |mut request| async move {
    if !request.is_websocket() {
        return text(StatusCode::NOT_FOUND, "a WebSocket here");
    }
    WebSocket::accept(&mut request, &WebSocketOptions::default(), |mut socket| async move {
        while let Some(message) = socket.recv().await {
            if socket.send(message).await.is_err() {
                break;
            }
        }
    })
})?;
# Ok::<(), nodenative::http::UriTemplateError>(())
```

| `WebSocketOptions` | Default | |
|---|---|---|
| `max_message_size` | 1 MiB | Of a message, in all its frames: a larger one closes the WebSocket with 1009 |
| `protocols` | none | The subprotocols it accepts: the first that the client offers is chosen |
| `close_timeout` | 5 s | How long the peer has to answer a close, then the connection is closed |

`recv()` gives the next whole message, text or binary, and answers pings meanwhile; it can be cancelled, in a
`select!` for example. It gives `None` once the WebSocket is closed, and `close_code()` tells why:

| Code | When |
|---|---|
| The peer's | The peer closed; 1005 when its close has no code |
| 1000 | The handler closed with `close(1000, reason)`, or dropped the WebSocket |
| 1001 | The server stops: it sends its close and doesn't wait for the answer |
| 1002 | A frame that breaks the protocol: not masked, a reserved bit or opcode, a fragmented or large control frame |
| 1007 | A text that is not UTF-8 |
| 1009 | A message larger than `max_message_size` |
| 1006 | The connection ended without a close |

A request that is not a handshake gets 400, another version of the protocol than 13 gets 426 with
`Sec-WebSocket-Version: 13`. The connection of a WebSocket is not idle until the handler drops it. When the server
stops, it waits for the handlers, as for the requests: also for what they do after the close. On HTTP/2 and HTTP/3
the connection takes other requests and WebSockets meanwhile. On HTTP/3, a route that answers such a request with 200
without accepting it sends its response, body included.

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

A template without a format matches a path in 10 to 95 ns. One with a format is a regular expression, which the
`regex` crate matches in about 45 ns, against 160 to 170 ns with RE2 in C++
([benchmarks](benchmarks.md#uri-templates)).

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| The node's thread is the server's first thread | The server has threads of its own, a tokio runtime | hyper runs on tokio; the threads of the engine stay for the nodes |
| `setup(router, thread)` on each thread | `routes(self: Arc<Self>, routes)` once | tokio moves the tasks between its threads: a request has no thread of its own |
| A handler gets the connection and sends the response | A route takes the `Request`, and returns a `Response` or gives the request back | Who owns the request says who answers |
| HTTP/3 with ngtcp2 and nghttp3, over OpenSSL | quinn and h3, over rustls | Pure Rust, on tokio as hyper, with the TLS of the other listeners |
| `Alt-Svc` on the answers of TLS, and of HTTP/2 | On the answers of `https` listeners | A client of plain HTTP can't use HTTP/3, which needs TLS |
| The stop closes the QUIC connections at once | GOAWAY, and the requests that run end | As on HTTP/1.1 and HTTP/2 |
| Ports from 1 to 65535 | Port 0 for a free one, `addresses()` tells it | Tests run in parallel |
| `responseTimeout` closes the connection | Answers 503 | The client knows why, and HTTP/2 shares the connection with other requests |
| `idleTimeout` and `responseTimeout` in whole seconds | Any duration | |
| `UriTemplateFormat::AddGlobalFormat()` | `UriFormats`, and `HttpPlugins::add_format()` | No global state |
| `.` of a simple template matches a byte | It matches a character | Paths are UTF-8; the same as the regular expression |
| The keys of a plugin in `NN_REGISTER_HTTP_PLUGIN` | `ctx.params()` with `deny_unknown_fields` | serde checks them, and their types |
| `init()`, `onRegisterMsg()` and `close(thread)` of a plugin | `ctx.poll()` or `ctx.poll_due()`, `ctx.node()` in `new` | A plugin gets its publishers and readers when it is created, and works on the node's thread through its poller |
| MsgPublisher needs a `thread` | On the engine's thread too | The node's poller publishes, on any thread: `Engine::run` polls the engine's thread |
| MsgPublisher publishes on the server's first thread | On the node's thread, which is not one of the server | The server's threads are tokio's |
| MsgPublisher needs `capacities` for a message with arrays | They may come from the config, or from other publishers | As the `messages` of a TcpSubscriber |
| `WebSocket::Accept(connection)`, then `onMessage()` | `WebSocket::accept(&mut request, options, handler)`, then `recv()` in the handler | A loop of `recv()` is plain async Rust, and the handler owns the WebSocket |
| An HTTP/2 WebSocket is a `GET` for the routes | The same | One route for both versions |
| A client: `WebSocket::Connect(url)` | None yet | The tests use tokio-tungstenite's client; a node that needs one will add it |
| WebSockets over HTTP/3 (RFC 9220) | The same | h3 has no poll function to send: each write of the WebSocket starts a send of h3, which the next write waits for |
| An exception in `onMessage` closes with 1011 | A panic of the handler drops the WebSocket: 1000 | The handler is a task: its panic ends it |
| A body that is not JSON: `the body is the JSON of a message, or an array of them` | The same, with why | `wrong JSON at 2: expected , or ]` tells the client what to fix |
| An error in an array of one message: no `[0]` | `[0]` whenever the body is an array | As Symbols |
| The errors of Lvc's `messages` at the configuration | At the start: `node web reads Quotes from an LVC: no LVC of the config keeps it` | As every LVC reader of the Rust engine |
| A symbol type without `NN_FIELDS` | Without fields: all its fields start with `_`, or its `RecordInfo` has none | The macros describe the fields |
| A symbol created by Symbols has every level filled, with 0 for the fields its JSON doesn't name ([nodenative#66](https://github.com/nodenative/nodenative/issues/66)) | Only the levels of the fields it names | A symbol created by name can still be filled by the nodes that know more |
| A StaticFile response copies its file | It shares the bytes of the file | No copy of a large file for each request |
| StaticFile serves a file whose name is not UTF-8 | An error at start | Paths are UTF-8 |
| MsgSubscriber reads a `disruptor`: a Disruptor, ThrottleDisruptor or ConflatedDisruptor node | A ring of the server's node, of its `messages` and `capacity`, as MsgPrinter | A node gets a ring of its own; its clients get no conflation yet |
| MsgSubscriber's `messages` filters those of the disruptor, all without it | Required | It says what the ring carries |
| MsgSubscriber reads the disruptor every `poll` | No `poll`: the node's thread reads the ring in each turn, and the ring wakes it | The loop of the node's thread is the engine's, not libuv's |
| MsgPublisher and MsgSubscriber on one server, through a ConflatedDisruptor | On two servers, on two threads | A thread may not publish into a ring it reads, and the plugin has no conflation yet |
| Each thread of the server keeps a history, and writes to its clients | One history, which the task of each client reads | tokio moves the tasks between its threads |
| A client that reads nothing is disconnected once `maxClientBuffer` bytes wait for it | Once the plugin no longer keeps the messages it hasn't got | What waits for it is the plugin's history, not a buffer of its own |
| `engine --hash-password`, `engine --new-token` | `nn-auth hash-password`, `nn-auth new-token` | The runner of the engine doesn't know the HTTP crate |
| TokenAuth takes any `header` | A name of a header, or an error at the configuration | A request can't have the others |
| Each thread of the server remembers checked passwords | One cache of the plugin, behind a lock | tokio moves the tasks between its threads; the lock is held for a lookup, not for PBKDF2 |
| BasicAuth checks passwords on libuv's thread pool | On tokio's blocking threads | The same: not on the threads that serve requests |
| A realm with a control character goes into the header | An error at the configuration | `HeaderValue` refuses it: the header would break |
| `tls::PeerCertificate` of the connection | `Request::peer_certificate()`, read once for the connection | The same fields |
| The subject names each attribute that OpenSSL knows | 28 usual attributes by name, the others by OID and DER | A name that is not in the table needs no table of every OID |
| SslAuth keeps the users of a certificate in a cache of each thread | It makes the user of each request | tokio moves the tasks between its threads, and the certificate is read once for the connection |
| OAuth: each thread of the server reads the keys and remembers the tokens it checked | One reading at a time, one cache of the plugin, behind locks | tokio moves the tasks between its threads |
| OAuth aborts its reading of the keys in `close(thread)` | The reading is a task of the server, which the stop drops; `start()` of the plugin starts it | The runtime of the server ends with the stop |
| OAuth: Ed448 keys | Skipped, as the types it doesn't know | aws-lc-rs has no Ed448 |
| OAuth: RSA keys of 2048 bits at least | 2048 to 8192 bits | aws-lc-rs verifies up to 8192 |
| OAuth: `jwksCa` with an `http://` URL is ignored | An error of the configuration | It would do nothing |
| OAuth: the keys of the URL may have any size | 1 MiB at most | A wrong URL can't fill the memory |
| OAuth: a `kid` or `alg` with a control character gets 500 ([nodenative#105](https://github.com/nodenative/nodenative/issues/105)) | 401, the control characters of the reason become `?` | A header can't have them |
| `crypto::verifyJwt()`, `signJwt()`, `publicJwk()` | Inside the plugin | Nothing else needs them yet |
| `-DNNATIVE_GSSAPI=ON` | The feature `gssapi` of nodenative-http | Cargo's switch for a part that needs a library of the system |
| KerberosAuth looks for the principal in the keytab first: `no key of the service HTTP/x in ...` | `gss_acquire_cred_from()` says it: `no key of the service in ...: No key table entry found for HTTP/x@REALM` | C++ avoids a small leak of MIT on that error, once at the configuration |
| KerberosAuth keeps the users without roles in a cache of each thread | It makes the user of each request | tokio moves the tasks between its threads, and a `Principal` is a value |
| `ServerConnection::keepPrincipal()` and `keptPrincipal()` | `Request::keep_principal()` and `kept_principal()` | The same: ignored on HTTP/2 and HTTP/3 |
| KerberosAuth sets the server's token on the response of the connection | `Request::add_response_header()` puts it on the response of the next plugins | A plugin that lets the request go on doesn't have the response |
| Table: a query of SQL on the thread pool (`worker`) | On tokio's blocking pool (`spawn_blocking`) | The threads of the server are tokio's; one query at a time in both |
