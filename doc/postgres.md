# PostgreSQL

The crate `nodenative-postgres` has what the PostgreSQL nodes read and write. The nodes come later: see the status in
[README.md](README.md).

- `pgoutput`: the messages of logical replication, decoded without copying their values. Pure Rust, always built.
- `Link`: a connection of libpq that never blocks the thread of its node. With the feature `libpq`.

## The feature `libpq`

The feature links the libpq of the system. It is off by default, so a build without PostgreSQL works. It needs Unix.

The build finds libpq with its `pg_config`, in this order:

| Where | When |
|---|---|
| `$NNATIVE_POSTGRESQL_DIR/bin` | The variable is set: the prefix of PostgreSQL or libpq |
| Homebrew's `postgresql@*`, the newest first | Installed (`brew install postgresql@17`): keg-only since 15 |
| Homebrew's `libpq` | Installed (`brew install libpq`) |
| The `PATH` | Debian and Ubuntu: `apt install libpq-dev` |

```text
cargo test -p nodenative-postgres --features libpq
```

The tests of the link start a server of their own, with the `initdb` and `pg_ctl` of the same install. Debian keeps
them in `/usr/lib/postgresql/<version>/bin`, which the build also looks at. The server runs in a temporary folder, on a
free port of 127.0.0.1, with `wal_level=logical`, and stops when the tests end. Without `initdb`, the tests that need
it pass without it, and say so. A run that was killed leaves its server; the next run stops it.

## Link

A node makes its `Link` with a conninfo of libpq: a connection string (`host=db port=5432 user=feed dbname=prices`) or
a URI.

Before the start, `connect_now()` and `exec_now(sql)` wait, for the checks of the node: the tables exist, the columns
have the types it needs. Then `go_on(watcher)` makes the connection non-blocking. Or the node starts with
`connect(watcher)`, which doesn't wait.

After the start, the node calls `step()` in a poller. It advances the connection, sends what libpq holds, and reads
what came. `send(sql)` sends a query, and the node takes its results with `result_ready()` and `next_result()`. A
`COPY ... FROM STDIN` takes its data with `put_copy_data()` and `put_copy_end()`, which libpq copies.

The engine watches the socket: a thread that sleeps wakes when the server answers, or when libpq can send more. The
node gives `due()` to `poll_due`, so that the thread also wakes at the `connect_timeout` of a connect.

When the server ends the connection, or the network fails, the state is `Failed` and `error()` says why. The node
connects again with `connect(watcher)`.

| Setting | Value | Why |
|---|---|---|
| `connect_timeout` | 10 s unless the conninfo has one; 0: none | A server that accepts and never answers fails the connect |
| `application_name` | The node's, unless the conninfo has one | `pg_stat_activity` shows which node it is |
| `DateStyle`, `TimeZone`, `IntervalStyle` | `ISO`, `UTC`, `iso_8601`, whatever the conninfo says | The nodes read and write times in these forms |
| `client_encoding` | `UTF8`, whatever the conninfo says | Values are Rust strings |
| `replication` | `database` for a subscriber | The commands of logical replication |

The notices of the server go to the log, after the name of the link: `pg publisher toDb: postgresql: NOTICE: ...`.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `NNATIVE_POSTGRESQL=ON` of CMake, `NNATIVE_POSTGRESQL_DIR` | The feature `libpq`, `NNATIVE_POSTGRESQL_DIR` | The same search for `pg_config`. |
| `connect()` waits for the server as long as it accepts and doesn't answer | It fails at `connect_timeout` | libpq doesn't check the timeout without blocking ([nodenative#115](https://github.com/nodenative/nodenative/issues/115)). |
| The thread watches libpq's socket | It watches a copy (`dup`) | libpq may close its socket at any time; the poller never has a closed one. |
| The session has the database's encoding | It has `UTF8` | Values are Rust strings, which are UTF-8. |
