# Network

Four nodes send messages to other processes and receive them, over TCP or UDP. They are in the crate `nodenative-net`
(the feature `net` of `nodenative`, on by default), and speak the frames of the C++ nodenative: a Rust process and a C++
one exchange messages.

| Node | Does |
|---|---|
| **TcpPublisher** | listens; each subscriber that connects gets every message from then on |
| **TcpSubscriber** | connects to a TcpPublisher, again after a loss, and publishes what it receives |
| **UdpPublisher** | sends to a multicast group, or to one address: no connection, no wait for a slow subscriber; or with QUIC to each subscriber that connects |
| **UdpSubscriber** | joins the group, or receives on an address of the host, and publishes what it receives; counts the messages lost; or connects to the publisher with QUIC |

```text
process A                                                process B
feed ──> Quotes ──> TcpPublisher ══════ TCP ══════> TcpSubscriber ──> Quotes ──> strategy
       (dispatcher)  (ring, thread out)              (thread net)     (dispatcher, thread net)
```

A program gets the node types with `Registry::collect()` if it names the crate (`use nodenative::net as _;`), or adds
them with `nodenative::net::add_nodes(&mut registry)`.

## TcpPublisher

```yaml
nodes:
  - type: TcpPublisher
    name: quotesOut
    thread: out                      # required: a thread that publishes none of its messages
    params:
      listen: 0.0.0.0:9000           # host:port, port 0 for any free one
      messages: [Quotes, "/Book.*/"] # message names, or regular expressions, as for a Disruptor
      capacity: 4096                 # optional: messages in its ring, rounded up to a power of 2 (4096)
      heartbeat: 1s                  # optional: sent when there was nothing else to send (1s)
      maxClientBuffer: 67108864      # optional: bytes waiting for a subscriber before it is disconnected (64 MiB)
      sendBuffer: 4194304            # optional: SO_SNDBUF of each connection in bytes, 0 for the default
      conflate: true                 # optional: a subscriber that falls behind gets the latest values (false)
      conflateAfter: 1048576         # optional: with conflate, bytes waiting before it falls behind (1 MiB)
      snapshot: true                 # optional: keeps the latest values for the subscribers that ask (false)
      symbols: equity.Stock          # optional: the symbols are in this table, and go with the messages
      latency: true                  # optional: measures the stage send (see Latency)
      tls: { cert: out.pem, key: out-key.pem }   # optional: TLS, see below
      handshakeTimeout: 5s           # optional: with tls, a subscriber without a handshake by then is disconnected (5s)
```

The node has a ring of its own (`NodeContext::ring`): each thread that publishes one of its names writes the message
into it, and the node's thread takes it out and sends it to every subscriber. A publishing thread never waits for a
socket or a slow subscriber, only for a full ring. The node's thread can't publish its names: a full ring would wait for
itself, and the start fails.

A subscriber gets the messages published after it connected. Bytes that it doesn't take wait in its buffer; past
`maxClientBuffer` it is disconnected and `slow_clients()` counts it, so that a slow subscriber never slows the others.
`port()` gives the port it listens on, also when the system chose it; `clients()` and `sent()` the subscribers connected
and the messages sent.

`sendBuffer` is set on the listener before it listens, and its connections inherit it. The system may give another
size: Linux doubles it, up to twice `net.core.wmem_max`, and macOS rounds that of a connection up to a multiple of a
segment. `send_buffer()` gives the size that the system gave the listener.

### Conflation

For data where the latest value of each message name and symbol is what counts, such as prices, a subscriber that
falls behind can get these latest values instead of every message it missed. With `conflate`, the node's thread keeps
the latest message of each name and symbol: one copy, on its thread. Without it, nothing is kept and nothing costs
more.

1. When `conflateAfter` bytes wait for a subscriber, the publisher stops adding messages to its buffer. It notes which
   names and symbols changed instead, and `conflations()` counts it.
2. When the subscriber has taken all but a quarter of `conflateAfter`, it gets the latest message of each name and
   symbol that changed, with the sequence it had and the flag `CONFLATED`. A Heartbeat with the flag ends them: the
   subscriber has the latest values up to its message.
3. Then it gets every message again.

The TcpSubscriber counts no gap for them, and `conflated()` counts the latest values it published. A subscriber that
doesn't read at all stays connected: its buffer stops growing once it is `conflateAfter` bytes behind. It gets no
heartbeat while it is behind, which would make it count the messages it skips as lost. `conflateAfter` must be below
`maxClientBuffer`, or the subscriber would be disconnected first: the config refuses it.

Conflation gives the latest value of each name and symbol, not the messages between: a subscriber that needs every
message (orders, trades) needs no conflation, and sees what it lost in `gaps()`. Symbols from 2^24 - 1 on have no latest
value kept: their messages go as usual, as in C++.

### Snapshot at connect

A subscriber gets the messages published after it connected. With `snapshot` on both nodes, it also gets the latest
message of every name and symbol published before, so that it starts with a value for each.

1. After each connect, the TcpSubscriber sends a Snapshot frame: the only frame a subscriber sends.
2. The TcpPublisher answers with the latest values if it keeps them (`snapshot` or `conflate`), with the flag
   `CONFLATED`, then a Heartbeat with the flag. Without them, it logs a warning, and the subscriber logs one when no
   snapshot came within 5 seconds.
3. Live messages keep coming meanwhile: the TcpSubscriber publishes a message only if it is newer than the last one
   it published of that name and symbol. The newest value wins, whichever way it came, and a symbol never goes back to
   an older value.

The publisher encodes a snapshot in parts of 64 KiB, the next one when the subscriber has taken all but 64 KiB of what
was sent: its thread never stops for the whole table, and the live messages of the other subscribers go out between
two parts ([benchmarks](benchmarks.md#snapshots)). The Heartbeat that ends a snapshot has the number of the last
message published when the subscriber asked, not when it ended: a message lost after it is a gap.

`snapshots()` of the TcpSubscriber counts the snapshots it received, `snapshots()` of the TcpPublisher those it sent.
The publisher reads what subscribers send every millisecond, with the new connections: anything but a Snapshot frame
disconnects the subscriber.

## TcpSubscriber

```yaml
nodes:
  - type: TcpSubscriber
    name: quotesIn
    thread: net                        # required: it publishes on this thread
    params:
      connect: feedhost:9000           # host:port: the first address of the host, resolved at the configuration
      messages:
        Quotes: md.Quote               # the message names it publishes, and their types
        Book: { type: md.Book, capacities: [64] }   # a version, and the capacities of a type with arrays
      symbols: equity.Stock            # optional: the symbols it receives go into this table
      reconnect: 1s                    # optional: wait before connecting again (1s)
      timeout: 5s                      # optional: nothing received for that long is a lost connection (5s)
      receiveBuffer: 4194304           # optional: SO_RCVBUF in bytes, 0 for the default
      latency: { publish: true }       # optional: measures the stage publish (see Latency)
      tls: { ca: out-ca.pem }          # optional: TLS, the authorities of the publisher's certificate, see below
      snapshot: true                   # optional: the latest values at each connect, see Snapshot at connect (false)
  - type: Strategy
    name: strategy
    thread: net                        # on the thread that publishes Quotes, or behind a Disruptor node
```

It publishes its `messages` as any node does, so the nodes on its thread get them without a copy, and nodes on other
threads through a Disruptor node. It reads the records in place, in a buffer aligned to 8, and publishes them as they are
when the versions allow it.

What it checks:

- **Types**: a name whose type or arrays differ from the local one is logged once as an error, and not published. An
  older or newer version of the same type is converted, as for any subscriber of another version: an older one with
  the defaults and the `upgrade()` of the local struct, given the version of the publisher.
- **Records**: each record (`RecordInfo::check_received`): aligned, its arrays inside it, after the struct. Arrays
  larger than the capacities of the name are dropped too: the dispatchers and rings are sized for them.
- **Sequence**: the publisher numbers its messages 1, 2, 3... A hole is counted by `gaps()`, also at the end with a
  heartbeat; a message older than the last one is dropped.
- **Sessions**: a publisher that starts again has a new session, so its numbers and names start again.

`received()`, `dropped()` and `gaps()` count the messages published, those dropped (a record that is wrong or too large,
a name without its Name frame, a symbol that is not in the table, a late one) and those lost; `conflated()` the latest
values received from a publisher with `conflate` or `snapshot`, and `snapshots()` the snapshots; `connected()` and
`connections()` give its state.

It counts as connected at the first frame of the publisher, its Hello, which the publisher sends when it accepts the
connection: from then on, every message it publishes comes. The system makes the TCP connection before the publisher
accepts it, and messages published in between don't come.

`receiveBuffer` is set on the socket before it connects: the window scale that TCP agrees on depends on it. The system
may give another size: Linux doubles it, up to twice `net.core.rmem_max`. macOS rounds it up to a multiple of a segment
when TCP connects, and may raise it as data comes. `receive_buffer()` gives the size that the system gave the socket of
the latest connection before it connected.

## UdpPublisher

```yaml
nodes:
  - type: UdpPublisher
    name: quotesMulticast
    thread: out                      # required: a thread that publishes none of its messages
    params:
      address: 239.1.1.1:9001        # a multicast group, or one address
      messages: [Quotes]             # message names, or regular expressions, as for a Disruptor
      interface: 10.0.0.5            # optional: the IPv4 address of the interface for multicast
      ttl: 1                         # optional: hops of multicast datagrams (1)
      maxDatagram: 1400              # optional: bytes of a datagram, 64 to 65507 (1400: no fragments on Ethernet)
      sendBuffer: 4194304            # optional: SO_SNDBUF in bytes, 0 for the default (macOS: the largest datagram)
      announce: 1s                   # optional: how often the names and symbols are sent again (1s)
      announceGap: 10us              # optional: the least time between two datagrams of an announcement (10us)
      capacity: 4096                 # optional: messages in its ring, rounded up to a power of 2 (4096)
      heartbeat: 1s                  # optional: sent when there was nothing else to send (1s)
      recovery: 0.0.0.0:9002         # optional: TCP address that sends the latest values after a gap (none)
      symbols: equity.Stock          # optional: the symbols are in this table, and go with the messages
      latency: true                  # optional: measures the stage send (see Latency)
```

It has a ring as the TcpPublisher has. Its thread puts the frames of the messages it takes from the ring into datagrams
of at most `maxDatagram` bytes, whole frames in each, and sends them without waiting. A larger frame goes in Part
frames, a datagram each: a frame of 128 KiB goes in 96 datagrams of 1400 bytes. So the network sees no IP fragments, and
a message has no limit of size but the capacities of the subscriber (and 64 MiB, the largest frame). A message that fits
a datagram costs one compare more ([benchmarks](benchmarks.md#udp-parts)). `maxDatagram` is at least 64 bytes: a Part of
64 bytes carries 32 bytes of its frame. A datagram the system refuses is lost, and counted by `lost_datagrams()`: a full
send buffer, or a datagram too large. For another reason than a full buffer, `send_error()` keeps the error (`EMSGSIZE`:
lower `maxDatagram`, or on macOS raise `sendBuffer`), and the publisher logs it once as a warning. After a loss, the
heartbeat goes within a millisecond, without waiting for `heartbeat`: the subscribers count the gap at once, also when
the lost datagram held the last message. `sent()` counts the messages taken from the ring.

A subscriber that starts later knows nothing of the names and symbols sent before: every `announce`, the publisher
sends its Hello again, then the Name of every name it sent, and the Symbol of every symbol. Until then, the subscriber
drops the messages it can't read. The Hello and the Names go at once. The Symbols go a datagram at a time, at most one
every `announceGap`, between the messages: a message waits for one datagram of Symbols, not for all of them. The publisher
keeps the Symbol frames it sent, and sends the same bytes again. The next announcement starts `announce` after the
start of the last one, once that one ended: the 10000 symbols of `MainSymbol` in 834 datagrams of 1400 bytes take at
least 8.3 ms. A datagram of 1400 bytes every 10 µs is 1.1 Gbit/s: on a link of 1 Gbit/s, or with subscribers that read
slower, raise `announceGap`. A subscriber reads a Symbol frame once per session of its publisher: within a session, an index of the
publisher keeps its symbol, and the frames that come again cost only their reading. Messages published during an
announcement wait 74 µs at p99, about as without one; when an announcement went at once, 3 ms
([benchmarks](benchmarks.md#messages-during-an-announcement)).

## UdpSubscriber

```yaml
nodes:
  - type: UdpSubscriber
    name: quotesMulticastIn
    thread: net                        # required: it publishes on this thread
    params:
      address: 239.1.1.1:9001          # the group it joins, or an address of the host, and the port (0: any free one)
      messages: { Quotes: md.Quote }   # as for a TcpSubscriber
      interface: 10.0.0.5              # optional: the interface that joins the group (any)
      receiveBuffer: 8388608           # optional: SO_RCVBUF in bytes, 0 for the default
      recover: true                    # optional: after a gap, the latest values from the publisher (false)
      snapshot: true                   # optional: the latest values at each session of a publisher (false)
      symbols: equity.Stock            # optional: the symbols it receives go into this table
      latency: true                    # optional: measures the stage publish (see Latency)
```

It checks what a TcpSubscriber checks, for each publisher that sends to it: a publisher is the address its datagrams
come from, with its own session, names, symbols and sequence. A message whose Name or Symbol didn't come yet is
dropped, and the sequence goes on from it: the subscriber starts at the first message it can read, without a gap.
`gaps()` counts the messages lost, as the holes in the sequence (or a heartbeat) show them; a lost message doesn't come
again. `heartbeats()` counts the heartbeats. A datagram that doesn't hold whole and valid frames is counted by
`invalid_datagrams()`. `port()` gives the port it receives on, also when the system chose it.

A UdpSubscriber at an address of the host has its port alone: a second one fails to start. Several of them may join one
multicast group on a host. A burst larger than the buffers of the system loses datagrams, also over QUIC: on Windows,
tests lost some of a 128 KB message, and of the announcement after a dropped backlog, with the system's buffers; none
with `sendBuffer` and `receiveBuffer` of 1 MiB. On Windows, an ICMP error of an earlier datagram doesn't fail the next
receive (`SIO_UDP_CONNRESET` is off), as on Linux and macOS.

The subscriber puts the Part frames of each publisher together, and reads the frame once all its pieces came, in order.
A piece lost or out of order loses the frame: a lost message shows its gap at the next one, as when it is lost whole.
The pieces of the next frame start another one. Pieces of one frame with two sizes, or that don't make one frame, count
as an invalid datagram.

Several subscribers of a host can join the same group and port. A group joined through `interface` gets the datagrams
of that interface; the publisher sends to the group through its own `interface`, and its host's subscribers receive
them too (`IP_MULTICAST_LOOP`).

### Recovery

A message lost over UDP doesn't come again. For data where the latest value of each name and symbol is what counts,
a subscriber with `recover` gets these latest values instead, from a publisher with `recovery`.

1. The UdpPublisher keeps the latest message of each name and symbol, as a TcpPublisher with `conflate` does, and
   listens on TCP at `recovery`. Its Hello gives the port: the subscribers know it from the next announcement.
2. A UdpSubscriber that finds a gap connects to that port, at the address the publisher's datagrams come from.
3. The publisher sends a Hello, the latest message of each name and symbol, with the sequence it had and the flag
   `CONFLATED`, and a Heartbeat with the flag and the number of the last message it had sent when the subscriber
   connected. Then it closes the connection.
4. Live messages keep coming meanwhile: the subscriber publishes a message only if it is newer than the last one it
   published of that name and symbol. The newest value wins, whichever way it came.

```text
INFO udp subscriber in: messages of publisher out lost up to 15: gets the latest values from 127.0.0.1:52303
INFO udp publisher out: subscriber 127.0.0.1:52312 recovered: 5 latest values, 928 bytes, up to message 16
INFO udp subscriber in: latest values of publisher out received, up to message 16
```

A recovery that fails is tried again after 1 second: the connection closes before the end, the data is wrong, or the
publisher started a new session. One that receives nothing for 5 seconds is given up, and tried again. A gap after
the latest values starts another recovery; one before them is covered. A publisher without `recovery` sends port 0:
the subscriber says once that it keeps no latest values, and goes on.

The publisher sends the latest values in parts of 64 KiB, as a snapshot of the TcpPublisher: the next part once the
subscriber has taken all but 64 KiB, so that the datagrams never wait for all of them. `recoveries()` of the
UdpPublisher counts the subscribers that got them all, `recovery_port()` gives its port, also when the system chose it.
`recoveries()` of the UdpSubscriber counts the recoveries that ended, and `conflated()` the latest values they
published. Symbols from 2^24 - 1 on have no latest value kept, as for conflation.

With `snapshot`, a UdpSubscriber gets the latest values the same way at the first Hello of each session of a
publisher: when the publisher starts, or at its next announcement when the subscriber starts later. It starts with a
value of each name and symbol published before it came. It is independent of `recover`: one covers what was published
before the subscriber came, the other what it lost after. A snapshot that fails is tried again after 1 second, as a
recovery. A publisher without `recovery` has no latest values to give: the subscriber says so once per session, and
goes on without them. `snapshots()` counts the snapshots, apart from `recoveries()`.

```text
INFO udp subscriber in: gets the latest values of publisher out from 127.0.0.1:62349
INFO udp publisher out: subscriber 127.0.0.1:62352 recovered: 5 latest values, 928 bytes, up to message 10
INFO udp subscriber in: latest values of publisher out received, up to message 10
```

## Symbols

A symbol ID is an index in the table of one process: another process has the same symbol at another index, or not at
all. With `symbols` on both sides, the symbols go with the messages, and each process finds them by their identity:

- The TcpPublisher sends a subscriber the record of a symbol (a Symbol frame) before the first message about it, once
  per connection; the UdpPublisher once, then with each announcement. A message for an ID that is not in its table
  goes without symbol.
- The TcpSubscriber adds each symbol to its table, or finds it there by its identity, as `get_index` does
  (`SymbolStore::intern_received`). A symbol already there gets the fields that no key filled yet
  ([symbols](symbols.md#filling-the-levels)), and keeps its arrays. One of another version is converted: fields
  that its version doesn't have are 0, those that it has in addition are dropped, arrays are cut to the capacities of
  the table. It publishes each message with the ID of its symbol in its own table.
- A symbol goes with the bytes of its struct that the publisher's table [filled](symbols.md#filling-the-levels): a
  feed that adds a symbol by its name sends its name only, and the subscriber fills no more. When a node of the
  publisher fills more of it, the Symbol frame goes again before the next message of the symbol, on each connection;
  the UdpPublisher also puts it in its next announcement. The subscriber fills the rest in its own table, once.
- A symbol sent whole costs the publisher nothing more per message; one sent partly filled costs a hash lookup and a load
  of its filled bytes, until it is sent whole. Older publishers send 0 there, which means all of it.
- The subscriber's table can be of another level of the hierarchy than the publisher's: it reads the start of the
  struct that both types have ([symbols](symbols.md#symbols-from-other-processes)), from the levels of the publisher's
  type in its Hello. Tables that tell symbols apart with other types don't read each other's symbols: the subscriber
  logs an error at the Hello, and drops the messages with symbols. A known symbol costs nothing more
  ([benchmarks](benchmarks.md#symbols-of-another-level)).

What it refuses, and then drops the messages about that symbol: a symbol of a type that its table doesn't read, a record
shorter than its struct or whose arrays go past its end, or one that doesn't fit in a full table. The first refusal of a
connection is logged as an error. A message whose Symbol frame didn't come is dropped too. Without `symbols` on the
TcpSubscriber, the IDs of the publisher are published as they are; without on the TcpPublisher, the IDs go as they are.

The identity of a symbol type comes from its Rust type, its `Hash` and `Eq`. For records whose type the code doesn't
know, `#[symbol]` keeps them in `RecordInfo::key`, as functions of the bytes (`SymbolKey`): the same hash as
`SymbolTable`.

### SymbolIdOf fields

A [`SymbolIdOf`](symbols.md#a-symbol-in-a-field-symbolidof) field holds the ID of a symbol of the publisher's tables.
With `symbols` on both sides, the subscriber's handlers see its own IDs there, in the messages and in the symbols that
name other symbols (an option's underlying stock):

- The Name frame of a message gives the tables that its `SymbolIdOf` fields name, the table of the messages' symbols if
  its symbols have such fields, and the tables that the fields of their symbols name, each with its levels (as the
  Hello has them). It goes before the Symbol frames of its first message.
- A message goes after the Symbol frame of each symbol it names, and a symbol after those it names, on each connection
  and in each UDP announcement. A chain of them is walked without recursion. The type of a Symbol frame says its table:
  the frames of a table other than the one of the messages' symbols have another type than its ID
  (`wire::ref_frames_type`), which the Name frame gives. Older subscribers, which read every Symbol frame as one of the
  messages' symbols if its type is theirs or a parent, skip them.
- The subscriber maps each table of the publisher into its own table of the field's type, or the only one of a type
  derived from it, which can be of another level, as for the symbols of the messages. When several of its tables
  could read it, the field that names it decides. A table of the publisher goes into one table of the subscriber: the
  publisher's table of the messages' symbols into the subscriber's.
- It writes its IDs into a copy of each message before its handlers see it, and into each symbol before it adds it to
  its table. A message that names a symbol it can't map is dropped (`dropped()`): the publisher's table doesn't have
  it, or no table of the subscriber reads that table (logged at its Name frame). A symbol's field that it can't map is
  `SymbolId::UNDEFINED`, as is a field that is `UNDEFINED` at the publisher.
- It counts, for each table of the publisher, the first indexes that have the same ID in its own table. A message whose
  fields name only those, or `UNDEFINED`, is published as it came, without the copy: a comparison per field, which
  stops at the first that fails. `translated()` counts the messages copied. A table that only the subscriber fills gets
  the publisher's IDs when the symbols come in the order of their IDs, as from a feed whose table grows as it
  publishes: each new symbol goes before its first message. A symbol of the subscriber's own, or one that comes before
  a symbol with a smaller index, ends the count: the messages that name it, or a symbol after it, are copied.
- Two symbols that name each other (a fill made the second name the first): the one sent first can't wait for the
  other, and names `UNDEFINED` in the subscriber's table.
- Only the fields that the publisher sent are translated. A field that its older version of the message doesn't have
  keeps the value of the conversion: its default (`UNDEFINED`), or what `upgrade()` sets.
- Each process needs a table for each type that its fields name, else its start fails: "the SymbolIdOf fields of
  message Fills go to other processes by the symbols they name, and symbol type xref.Option is not activated". Without
  `symbols`, the IDs go as they are, as the indexes of the messages' symbols do. A subscriber with `symbols` drops the
  messages of a publisher without that name a symbol, and logs it once.

A message with three fields takes the subscriber 23 ns more than one without (the copy, and a lookup per field), 8.5 ns
when its tables have the publisher's IDs (a comparison per field) ([benchmarks](benchmarks.md#symbolidof-fields)).

## TLS

`tls` on both nodes encrypts the stream, and the subscriber checks the publisher's certificate. With `clientCa`, the
publisher checks the subscribers' certificates too (mutual TLS): only a subscriber with a certificate that one of these
authorities signed gets the messages.

```yaml
  - type: TcpPublisher
    params:
      listen: 0.0.0.0:9000
      tls:
        cert: quotes.pem               # the certificate chain of the publisher (PEM), relative to the config file
        key: quotes-key.pem            # its private key
        clientCa: subscribers-ca.pem   # optional: subscribers need a certificate signed by one of these
      handshakeTimeout: 5s             # optional: a subscriber without a handshake by then is disconnected (5s)
  - type: TcpSubscriber
    params:
      connect: feedhost:9000
      tls: true                        # the publisher's certificate checked with the system's authorities, or:
      # tls:
      #   ca: quotes-ca.pem            #   the authorities of the publisher's certificate
      #   cert: strategy.pem           #   the subscriber's certificate, for clientCa
      #   key: strategy-key.pem
      #   serverName: feed.example     #   the name the certificate must have (default: the host of connect)
```

The certificate must be for the host of `connect` (a name or an IP address), and within its dates. The handshake
agrees on the protocol `nn-engine` (ALPN): a publisher that doesn't is refused. A file that can't be read, or isn't a
certificate or a key, is a config error at its key.

A failed handshake is logged on both sides with its reason, and counted by the publisher's `refused_clients()`. The
subscriber connects again after `reconnect`. A client that sends something else than TLS is refused at once; one that
sends nothing is refused after `handshakeTimeout`. Until its handshake ends, the messages for a subscriber wait in its
buffer, within `maxClientBuffer`: nothing goes to a subscriber that the publisher hasn't checked.

A subscriber counts as connected at the first frame through TLS, as without: with TLS 1.3, the publisher checks the
subscriber's certificate after the subscriber's part of the handshake.

The node's thread encrypts and decrypts: the publishing threads pay nothing more, and the `send` and `publish` stages
of `latency` include it. TLS is [rustls](https://docs.rs/rustls) with its default cryptography, aws-lc-rs; a test sends
messages from Rust to the C++ version and back with mutual TLS (`crates/net/tests/cpp.rs`). What TLS costs on a round
trip: [benchmarks](benchmarks.md#tcp-relay).

## QUIC

`quic` on both UDP nodes connects each subscriber to the publisher with QUIC: the frames go in DATAGRAM frames
(RFC 9221), encrypted with TLS 1.3. A datagram lost on the way is lost, as with plain UDP: it doesn't come again.

```yaml
  - type: UdpPublisher
    params:
      address: 0.0.0.0:9001            # where it listens: not a multicast group
      messages: [Quotes]
      quic:                            # as tls of a TcpPublisher
        cert: quotes.pem
        key: quotes-key.pem
        clientCa: subscribers-ca.pem   # optional: subscribers need a certificate signed by one of these
      recovery: true                   # optional: keeps the latest values, for the subscribers that ask (false)
  - type: UdpSubscriber
    params:
      address: feedhost:9001           # the publisher's
      messages: { Quotes: md.Quote }
      quic: { ca: quotes-ca.pem }      # as tls of a TcpSubscriber: true, or { ca, cert, key, serverName }
      reconnect: 1s                    # optional: the next connection after one failed or ended (1s)
      recover: true                    # optional: the latest values after a gap (false)
      snapshot: true                   # optional: the latest values at each connection (false)
```

The publisher listens on `address`; `port()` gives its port, also when the system chose it. It takes at most 1024
subscribers, their handshakes included, and refuses the next ones at once. `clients()` counts the subscribers
connected, `refused_clients()` the handshakes that failed: a certificate refused, another protocol than `nn-engine`, too
many subscribers, a timeout. The certificates are checked as with `tls` ([TLS](#tls)).

Each subscriber has a stream of its own, as on TCP: its Hello, the Names and Symbols it needs, its announcements every
`announce`, and its heartbeats. Its connection's congestion window paces the datagrams: those that wait go when the
subscriber acknowledges the last ones. Beyond 1 MiB waiting for a subscriber, what waits is dropped, as a full buffer
drops UDP datagrams, and counted by `lost_datagrams()`. The heartbeat then goes at once and shows the gap, and the Names
and Symbols go again, as an announcement. An announcement goes in slices of 64 KiB, the next once less than that waits:
the congestion window paces them, so `announceGap` is refused.

The connection sets the size of its datagrams: 1200 bytes at first, then up to about 1400, as it finds what the path
takes. A larger frame goes in Part frames, so `maxDatagram` is refused. A frame that started in Parts ends in Parts,
also when the datagrams grew meanwhile.

The heartbeats also keep the connection open: a connection without packets for 5 s ends. A node that stops closes its
connections, and the other side knows at once.

The subscriber counts as connected at the first frames (`connected()`, `connections()`), as with TLS on TCP. A
connection that fails or ends is made again after `reconnect`. It acknowledges at most once a millisecond: a packet for
many datagrams (`packets_sent()`).

`interface` and `ttl` are refused: they are for multicast.

With `recovery: true`, the publisher keeps the latest values, and its Hello says so: it gives the port it listens on.
A subscriber with `recover` or `snapshot` asks for them as a [recovery](#recovery) does, on a stream of its connection
instead of a TCP connection: it opens one, and ends it at once. The publisher answers on that stream with a Hello, the
latest message of each name and symbol, and a Heartbeat with the flag `CONFLATED`, then ends it. The messages go on
meanwhile, first: each packet takes the DATAGRAM frames before the data of the stream. The publisher encodes the next
part of 64 KiB once the connection takes it, and the connection keeps at most 1 MiB of latest values that the
subscriber didn't acknowledge. With `snapshot`, the subscriber asks at each connection, also to the same session of the
publisher: what was published between two connections is lost. A publisher without `recovery` gives port 0: the
subscriber doesn't ask, and says so, as without QUIC. One that asks anyway gets the end of the stream at once.

QUIC is [quinn-proto](https://docs.rs/quinn-proto), which does no I/O: the node's thread drives it in its loop, over the
node's own socket, without an async runtime. The publisher reads its socket at every turn while a handshake goes on, or
frames wait for the congestion window; otherwise every millisecond. Each datagram given to a connection is copied into a
`Bytes`, an allocation, that the connection keeps until it sends it: the QUIC path pays it, plain UDP doesn't. With
`latency`, the stage `send` ends once the connections sent the packets of the turn, encrypted. A round trip through
a relay costs about 12 µs more than over plain UDP, in Rust as in C++ ([benchmarks](benchmarks.md#udp-over-quic)).

Tests send messages from a Rust engine through a C++ engine and back over QUIC (`crates/net/tests/cpp.rs`): with client
certificates, refused when an authority that nobody trusts signed them, and with the latest values. A snapshot goes
from Rust to C++ and from C++ to Rust. Two networks that lose packets make each subscriber recover from the other
version's publisher.

## Latency

`latency` measures a stage of each node: `send` of the publishers, from the publish of a message to its write into
the sockets, and `publish` of the subscribers, from the read of the socket to the end of the publish. The
LatencyMonitor logs or publishes them: see [Latency](latency.md).

## Threads

The sockets are not blocking, and the node's thread reads and writes them in its loop: the publisher in
`NodeContext::poll_input_due` (from `start_receive`, as the thread takes the messages of other threads), the subscriber
in `NodeContext::poll_due`. New and closed connections are checked every millisecond, so the loop calls the system for
the data only. A UdpSubscriber reads at most 64 datagrams in a turn, one call each, before the other nodes of its
thread.

The `wait` of the thread (`spin`, `yield`, `sleep`) applies. The nodes watch their sockets
([threads](threads.md#waiting)): those of TCP, of UDP and QUIC, and the connections of `recovery`. A sleeping thread
wakes when one can be read, when one can be written and bytes wait for it, or when a subscriber connects: the
publishers then check their connections at once. Through threads that sleep, a round trip through a TCP relay takes
189 µs, 2 ms before ([benchmarks](benchmarks.md#tcp-nodes-that-watch-their-sockets)). The timers of the nodes wake it
at their time ([nodes](nodes.md#pollers)): the heartbeats, the announcements and their parts, the end of `timeout`
and of `handshakeTimeout`, the next attempt to connect or to recover, and the timers of QUIC. So an idle node doesn't
wake its thread every `interval`: a publisher and a subscriber that are connected and send nothing wake their threads
once a second, for the heartbeat (twice over QUIC), and take 2 to 3 ms of CPU a second, 120 to 140 ms before
([benchmarks](benchmarks.md#timers-of-the-nodes)).

## Wire

`nodenative_net::wire` has the frames, the same bytes as `include/native/engine/Wire.hpp` of the C++ nodenative: a test
compares them with the bytes that the C++ code writes, and others send messages from a Rust engine through a C++ engine
and back, over TCP, TLS, UDP and QUIC (`crates/net/tests/cpp.rs`).

| Frame | Content |
|---|---|
| Hello | the session (random, new at each start), the publisher's name, the port of its UDP `recovery` (0 for none), and the levels of the type of its symbol table: first on a connection, and in each UDP announcement |
| Name | a message name and its type, version and sizes, with the publisher's number for it; with `symbols`, the tables that its `SymbolIdOf` fields name and those that the fields of their symbols name, with their levels |
| Symbol | a symbol: the publisher's index, the type of its table, its version and record, and the bytes of its struct that are filled (0: all), before the first message about it or a symbol that names it, and again when more is filled |
| Message | the number of the name, the index of the symbol, the record with its arrays compacted; numbered 1, 2, 3... |
| Heartbeat | the number of the last message |
| Snapshot | the only frame a subscriber sends: a TcpSubscriber with `snapshot` asks for the latest values; only a header |
| Part | a piece of a frame larger than a UDP datagram: the publisher's number for the frame, its size, where the piece starts in it, and its bytes; alone in its datagram |

Records are as they are in memory (little endian), each frame with a header of 16 bytes, padded to 8 bytes so the
records stay aligned. A reader refuses a frame with a size that isn't a multiple of 8, under 16 bytes or above 64 MiB,
or an unknown kind: the TcpSubscriber then disconnects, the UdpSubscriber counts the datagram as invalid. A datagram
holds whole frames, or a Part, and the sequence of the messages is the same as on TCP.

The flag `CONFLATED` in the header of a Message makes it the latest message of its name and symbol, with the sequence it
had: its sequence is not checked for gaps. In the header of a Heartbeat, it ends a run of them.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| Atomic counters, read on any thread | `engine.with_node("in", \|node: &TcpSubscriber\| node.gaps())` | The node stays on its thread |
| `io: libuv`: the thread waits for its sockets; a timer of libuv every 100 ms for the heartbeats and the timeouts, and one for each QUIC connection | `wait: sleep`: the same for the sockets; the thread wakes at the time of the next timer of its nodes | A heartbeat goes on time, not up to 100 ms late |
| `connected()` from the TCP connection, without TLS | From the first frame, always | Messages published before the publisher accepts don't come |
| OpenSSL | rustls | No C library to link and find; the same certificates, files and checks |
| A self-signed certificate is its own `ca` | A certificate signed by the `ca` | webpki, the checker of rustls, refuses a self-signed leaf: make an authority, then the certificate |
| The log of a handshake names the peer's certificate (`CN=...`) | It says whether there is one | rustls doesn't parse the names of certificates |
| Linux: a batch of datagrams in one `sendmmsg()` or `recvmmsg()` | One call per datagram, as C++ on macOS | Later, with a measure on Linux |
| `sendError()`: an `errno`, 0 for none | `send_error()`: `Option<i32>` | |
| The sizes of the TCP buffers are not shown | `send_buffer()` and `receive_buffer()`: the sizes the system gave | Linux doubles them and caps them, macOS rounds them up: the config doesn't say what a connection has |
| An announcement goes at once, and encodes the Symbols again | Its Symbols go a datagram at a time, at most one every `announceGap` (10 µs), between the messages; their frames are kept, and the frame of a symbol filled more is encoded again in its place | The messages that come during an announcement don't wait for all of it ([benchmarks](benchmarks.md#messages-during-an-announcement)) |
| A heartbeat goes to every TCP subscriber, also one that conflates | Not to one that conflates | Its sequence would make the subscriber count the messages it skips as lost |
| `conflateAfter` at or above `maxClientBuffer` disconnects a subscriber before it conflates | Refused by the config | A conflation that never happens is a mistake in the config |
| The TcpPublisher reads a subscriber when its socket is readable, and waits for a whole frame | Every millisecond, with the new connections; a frame larger than a header disconnects at once | A Snapshot is only a header: nothing waits for a frame a subscriber shouldn't send |
| A UDP recovery, also on a QUIC stream, is given up 5 seconds after it started | 5 seconds after the last bytes it received | A large recovery over a slow link ends, instead of starting again every 6 seconds ([nodenative#73](https://github.com/nodenative/nodenative/issues/73)) |
| A gap from a publisher without `recovery`: nothing said | A warning, once per publisher | `recover` without `recovery` on the other side is a mistake in a config |
| QUIC: ngtcp2, with OpenSSL | quinn-proto, with rustls | The same protocol, certificates and checks |
| The log of a QUIC connection names the TLS version, the cipher and the peer's certificate | `QUIC, TLS 1.3`, and whether the subscriber has a certificate | quinn doesn't give the cipher |
| QUIC subscribers beyond 1024 are ignored: they time out | Refused at once | The subscriber knows, and tries again after `reconnect` |
| A frame that started in QUIC Parts may go whole, once the connection's datagrams grew | It ends in Parts | The next frame in Parts lost its start ([nodenative#78](https://github.com/nodenative/nodenative/issues/78)) |
| The QUIC publisher reads its socket when the system says it is readable | At every turn while a handshake goes on or frames wait, otherwise every millisecond | A system call less at each turn: the messages don't wait for it |
| A UdpSubscriber sets `SO_REUSEADDR` also at an address of the host | Only for a multicast group | Linux and Windows let a second subscriber share the port, and only one gets the datagrams: its start fails instead ([nodenative#81](https://github.com/nodenative/nodenative/issues/81)) |
| The next part of a QUIC recovery once less than 64 KiB of its stream is unsent | Once the connection takes it: it keeps at most 1 MiB that the subscriber didn't acknowledge | quinn-proto doesn't say what it didn't send yet |
| `SymbolRef` fields, their errors say `SymbolRef` | `SymbolIdOf` fields, their errors say `SymbolIdOf` | The name of the Rust type |
| An announcement sends a symbol filled more, which names a symbol sent after its first frame, before that symbol | The frame of a symbol whose fields name others goes at the end when it goes again, after theirs | A UDP subscriber that started later kept `UNDEFINED` in that field ([nodenative#88](https://github.com/nodenative/nodenative/issues/88)) |
| A field that the publisher's older version doesn't have is translated after the conversion: the message is dropped | Only the fields that the publisher sent are translated, before the conversion and `upgrade()` | An older publisher's messages were all dropped ([nodenative#87](https://github.com/nodenative/nodenative/issues/87)) |

Not there yet, refused by the config: `fullDisruptorReport` and `fullDisruptorInterval` of the publishers.
