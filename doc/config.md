# Config

The engine reads its config at startup. A working example is
[crates/nodenative/examples/engine](../crates/nodenative/examples/engine), in YAML and in JSON with comments.

```yaml
vars:
  venue: ${env:VENUE:-XLON}
logging:
  level: info                        # trace, debug, info, warning, error or off
  levels: { my_nodes::book: debug }  # by module path
tables:                              # optional: reference data, see tables.md
  - { name: venues, csv: ref/venues.csv }
symbols:
  - type: equity.Stock               # a base or a derived symbol type
    capacity: 5000                   # number of symbols
    maxDims: { listings: 100 }       # capacities of the arrays of each symbol, by name or as a list: [100]
    version: 2                       # optional: no node may use a newer one
    table: instruments               # optional: a symbol for each row of a table, see tables.md
messages:                            # optional: nodes add the names they publish
  - { name: TradingStatus, type: bool, symbols: none }  # optional symbols: checked with the nodes, see nodes.md
  - { name: Book, type: md.Book, version: 1, capacity: { levels: 64, trades: 256 }, symbols: equity.Stock }
threads:                             # optional
  - { name: books, wait: spin }      # spin, yield or sleep (the default), see threads.md
  - { name: io, interval: 1ms }      # sleep: how often the pollers run while it sleeps (default 50us)
nodes:
  - name: book-${arg:instance}       # optional: the type
    type: OrderBookNode
    enabled: true                    # optional
    thread: books                    # optional: the engine's own without, see threads.md
    publish: { book: Book }          # role of the node: message name
    subscribe: { status: TradingStatus }
    params: { depth: 20 }            # the node's own
  - type: Disruptor                  # carries messages between threads, see threads.md
    name: toRisk
    params: { capacity: 1024, messages: [Book] }
  - type: LVC                        # the latest message of each symbol, see lvc.md
    name: prices
    params: { symbols: equity.Stock, messages: [Book] }
```

| File | Format |
|---|---|
| `.yaml`, `.yml` | YAML 1.2: only `true` and `false` are booleans (`no` and `off` are texts), quoted values are texts |
| `.json`, `.jsonc` | JSON with `//` and `/* */` comments and commas at the end |

Both give the same tree, a `Value` with the file, line and column of each value. Unknown keys, a key twice and wrong
types are errors, and every error says where, also for the params of a node:

```text
engine.yaml:12:11: unknown node type PrinterNod
node risk, new: engine.yaml:14:18: invalid value: integer `-1`, expected u32
```

Durations are texts with a unit, `100ms`, `1.5s`, `2m`, `1d`:

```rust
use std::time::Duration;
use nodenative::config::{duration, parse_yaml};

#[derive(serde::Deserialize)]
struct Params {
    #[serde(deserialize_with = "duration::deserialize")]
    interval: Duration,
}
let params: Params = parse_yaml("interval: 100ms", "test.yaml")?.to()?;
assert_eq!(params.interval, Duration::from_millis(100));
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Interpolation

| Value | Replaced by |
|---|---|
| `${env:NAME}` | an environment variable |
| `${arg:instance}`, `${arg:config}` | `-i NAME`, and the path of the config |
| `${var:name}` | the `vars` section of the config, or `--var name=value`, which wins |

- A value that is only `${...}` gets its type after the replacement: `port: ${env:PORT}` is an integer. With text around
  it, it is a text.
- `${env:PORT:-8080}` has a default. `$${` is a `${` that is not replaced.
- A key without value or default is an error. The values of `vars` can use `env` and `arg`. Keys of maps are not replaced.
- `Interpolation::provider("name", function)` adds others.

## The main

An application registers its types and calls `nodenative::run()`:

```text
myengine -c engine.yaml -i east-1 --var venue=XPAR --check
```

| Argument | |
|---|---|
| `-c`, `--config FILE` | the config |
| `-i`, `--instance NAME` | `${arg:instance}` |
| `--var NAME=VALUE` | `${var:NAME}`, over the `vars` section |
| `--check` | start the engine and stop it: tests a config |

It runs the nodes of the engine's own thread until SIGINT or SIGTERM, and stops; a second signal ends it at once. It
returns 0, 1 after an error, or 2 for a wrong command line. An application with its
own `main()` calls `run_with(registry, &args)`, or uses `load_config()` and `Engine` itself, with `engine.run(stop)` or `engine.poll()` in its loop. Without the feature
`runner` of the crate, clap, signal-hook and tracing-subscriber are not built.
