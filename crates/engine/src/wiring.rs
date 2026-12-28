//! Which threads publish and subscribe each message name, the rings between them, the LVCs that keep them and the
//! symbol subscribers that add their symbols. See `doc/threads.md`, `doc/lvc.md` and `doc/symbols.md`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU8;

use nodenative_channel as channel;
use nodenative_core::{MsgSymbols, RecordInfo, SymbolId};
use tracing::{info, warn};

use crate::conflated;
use crate::engine::Engine;
use crate::error::EngineError;
use crate::local::Output;
use crate::lvc::{ReaderSlot, Started};
use crate::ring::{RingMessage, RingStart};
use crate::thread::Readers;

/// The nodes on one side of a message name, by thread
type Side = BTreeMap<usize, Vec<String>>;

/// A message name on all threads
struct Graph {
    name: String,
    info: &'static RecordInfo,
    capacities: Vec<u32>,
    publishers: Side,
    subscribers: Side,
    /// What its publishers name, then its subscribers, each with who: `publisher feed`, `subscriber risk`
    symbols: Vec<(String, MsgSymbols)>,
    /// The disruptor that carries it to a thread
    through: BTreeMap<usize, usize>,
}

fn unique(mut threads: Vec<usize>) -> Vec<usize> {
    threads.sort_unstable();
    threads.dedup();
    threads
}

/// Connects the threads: every subscriber on another thread than the publisher gets the messages through a disruptor
/// of the config. The nodes are complete, and no dispatcher started.
pub(crate) fn wire(engine: &mut Engine) -> Result<(), EngineError> {
    for disruptor in &engine.disruptors {
        if let Some(thread) =
            disruptor.threads().iter().find(|thread| !engine.thread_names().any(|t| t == *thread))
        {
            let params = disruptor.info.config.get("params");
            let at = params.and_then(|params| params.get("threads")).unwrap_or(&disruptor.info.config);
            return Err(at
                .error(format!("disruptor {}: no node runs on the thread {thread}", disruptor.name()))
                .into());
        }
    }
    let mut graphs = graphs(engine)?;
    let unpublished = graphs.iter().filter(|graph| graph.publishers.is_empty());
    let unpublished: String = unpublished.map(|graph| format!("\n  {}", describe(engine, graph))).collect();
    if !unpublished.is_empty() {
        return Err(EngineError::NoPublisher(unpublished));
    }
    for graph in &mut graphs {
        route(engine, graph)?;
    }
    check_symbols(engine, &graphs)?;
    let rings = engine.shared.rings();
    for graph in &graphs {
        info!("message {}", describe(engine, graph));
        if graph.subscribers.is_empty()
            && !engine.lvcs.iter().any(|lvc| lvc.keeps(&graph.name))
            && !engine.symbol_subscribers.iter().any(|node| node.message() == graph.name)
            && !rings.iter().any(|slot| slot.filter.matches(&graph.name))
        {
            warn!("message {} has no subscriber", graph.name);
        }
    }
    for at in 0..engine.disruptors.len() {
        connect(engine, at, &graphs)?;
    }
    feed_rings(engine, &graphs)?;
    keep(engine, &graphs)?;
    add_symbols(engine, &graphs)
}

fn graphs(engine: &mut Engine) -> Result<Vec<Graph>, EngineError> {
    let mut graphs = BTreeMap::new();
    let mut subscriber_symbols: BTreeMap<String, Vec<(String, MsgSymbols)>> = BTreeMap::new();
    for thread in 0..=engine.workers.len() {
        for endpoints in engine.call(thread, |local| local.endpoints())? {
            let known = engine.shared.name(&endpoints.name).expect("a dispatcher adds its name");
            let subscribed = subscriber_symbols.entry(endpoints.name.clone()).or_default();
            subscribed.extend(endpoints.subscriber_symbols);
            let graph = graphs.entry(endpoints.name.clone()).or_insert_with(|| Graph {
                name: endpoints.name,
                info: known.info,
                capacities: known.capacities,
                publishers: Side::new(),
                subscribers: Side::new(),
                symbols: Vec::new(),
                through: BTreeMap::new(),
            });
            // The publishers of every thread first
            graph.symbols.extend(endpoints.publisher_symbols);
            if !endpoints.publishers.is_empty() {
                graph.publishers.insert(thread, endpoints.publishers);
            }
            if !endpoints.subscribers.is_empty() {
                graph.subscribers.insert(thread, endpoints.subscribers);
            }
        }
    }
    for (name, symbols) in subscriber_symbols {
        graphs.get_mut(&name).expect("added with its endpoints").symbols.extend(symbols);
    }
    Ok(graphs.into_values().collect())
}

/// Checks that the nodes of each name name symbols that fit together: those of one table, any of its levels and
/// versions, or none. The nodes of the config that carry it with a table of their own (`symbols` in their params)
/// take the names about no symbol too. One error has every name that doesn't fit.
fn check_symbols(engine: &Engine, graphs: &[Graph]) -> Result<(), EngineError> {
    let table = |symbols: &str| {
        let store = engine.shared.symbol_store(symbols).ok()?;
        Some(MsgSymbols::Table { store, or_none: true })
    };
    let (rings, readers) = (engine.shared.rings(), engine.shared.lvc_readers());
    let mut text = String::new();
    for graph in graphs {
        let mut named = graph.symbols.clone();
        for (at, disruptor) in engine.disruptors.iter().enumerate() {
            if graph.through.values().any(|&through| through == at)
                && let Some(symbols) = disruptor.symbols().and_then(table)
            {
                named.push((format!("subscriber {}", disruptor.name()), symbols));
            }
        }
        for lvc in engine.lvcs.iter().filter(|lvc| lvc.keeps(&graph.name)) {
            if let Some(symbols) = table(lvc.symbols()) {
                named.push((format!("subscriber {}", lvc.name()), symbols));
            }
        }
        for slot in rings.iter().filter(|slot| slot.filter.matches(&graph.name)) {
            named.push((format!("subscriber {}", slot.node), slot.symbols.clone()));
        }
        for slot in readers.iter().filter(|slot| slot.message == graph.name) {
            named.push((format!("reader {}", slot.node), slot.symbols.clone()));
        }
        if let Some(symbols) = engine.shared.configured_symbols(&graph.name) {
            named.push(("the config".into(), symbols));
        }
        let found = match MsgSymbols::fit(&named) {
            Ok(found) => found,
            Err(conflict) => {
                text += &format!("\n  {}: {conflict}", graph.name);
                continue;
            }
        };
        let Some(info) = found.info() else { continue };
        // The IDs are those of one table, the one of the most derived type: every type that has a table of its own,
        // and every node that has a table, names that one
        let table = match engine.shared.store_of(info) {
            Ok(table) => table,
            Err(e) => {
                text += &format!("\n  {}: {e}", graph.name);
                continue;
            }
        };
        let mut others = String::new();
        for (who, symbols) in &named {
            let own = match symbols {
                MsgSymbols::Table { store, .. } => Some(store.clone()),
                MsgSymbols::Type(info) => engine.shared.own_store(info),
                MsgSymbols::Any | MsgSymbols::None => None,
            };
            if let Some(own) = own.filter(|own| !Arc::ptr_eq(own, &table)) {
                others += &format!("; {} for {who}", own.info().name);
            }
        }
        if !others.is_empty() {
            text += &format!("\n  {}: the table {}{others}", graph.name, table.info().name);
        }
    }
    if text.is_empty() { Ok(()) } else { Err(EngineError::Symbols(text)) }
}

/// Finds the disruptor to each thread that subscribes the name and where another thread publishes it. A thread that
/// publishes it too gets its own messages directly, and those of the others through the disruptor.
fn route(engine: &Engine, graph: &mut Graph) -> Result<(), EngineError> {
    for (&to, nodes) in &graph.subscribers {
        let Some(&from) = graph.publishers.keys().find(|&&from| from != to) else { continue };
        let thread = engine.thread_name(to);
        let mut carriers =
            (0..engine.disruptors.len()).filter(|&at| engine.disruptors[at].carries(&graph.name, thread));
        match (carriers.next(), carriers.next()) {
            (Some(at), None) => graph.through.insert(to, at),
            (None, _) => {
                return Err(EngineError::NoDisruptor {
                    message: graph.name.clone(),
                    from: engine.thread_name(from).into(),
                    to: thread.into(),
                    nodes: nodes.join(", "),
                });
            }
            (Some(first), Some(second)) => {
                return Err(EngineError::TwoDisruptors {
                    message: graph.name.clone(),
                    thread: thread.into(),
                    first: engine.disruptors[first].name().into(),
                    second: engine.disruptors[second].name().into(),
                });
            }
        };
    }
    Ok(())
}

/// The threads that publish a name into a disruptor: those whose messages another thread gets through it
fn senders(graph: &Graph, at: usize) -> impl Iterator<Item = usize> + '_ {
    let to = graph.through.iter().filter(move |(_, through)| **through == at).map(|(to, _)| *to);
    let to: Vec<usize> = to.collect();
    graph.publishers.keys().copied().filter(move |from| to.iter().any(|to| to != from))
}

/// Creates the ring of a disruptor, and gives its ends to the threads
fn connect(engine: &mut Engine, at: usize, graphs: &[Graph]) -> Result<(), EngineError> {
    let error = |engine: &Engine, reason: String| EngineError::Disruptor {
        disruptor: engine.disruptors[at].name().into(),
        reason,
    };
    // The kind of a frame is the index of its message name here
    let carried: Vec<&Graph> =
        graphs.iter().filter(|graph| graph.through.values().any(|&through| through == at)).collect();
    if carried.is_empty() {
        let filter = engine.disruptors[at].filter();
        let reason =
            format!("carries no message: no subscriber on another thread than the publisher needs {filter}");
        return Err(error(engine, reason));
    }
    let from = unique(carried.iter().flat_map(|graph| senders(graph, at)).collect());
    let to = carried.iter().flat_map(|graph| &graph.through);
    let to = unique(to.filter(|(_, through)| **through == at).map(|(to, _)| *to).collect());
    if let Some((keys_per_name, copies)) = engine.disruptors[at].conflation() {
        return connect_conflated(engine, at, &carried, &from, &to, keys_per_name, copies);
    }
    if let Some(both) = from.iter().find(|thread| to.contains(thread)) {
        let reason = format!(
            "the thread {} publishes into it and receives from it: when the ring is full, it would wait for itself. \
             Use two disruptors, or the param threads",
            engine.thread_name(*both)
        );
        return Err(error(engine, reason));
    }
    let largest = carried.iter().map(|graph| graph.info.required_size(&graph.capacities)).max().flatten();
    let largest = largest.expect("Local::message() checked the capacities, and the sizes are below 4 GB");

    let names = |engine: &Engine, threads: &[usize]| -> Vec<String> {
        threads.iter().map(|&thread| engine.thread_name(thread).into()).collect()
    };
    let (from_names, to_names) = (names(engine, &from), names(engine, &to));
    let messages = carried.iter().map(|graph| graph.name.clone()).collect();
    let publishing: Vec<Vec<usize>> = carried.iter().map(|graph| senders(graph, at).collect()).collect();
    let gated: Vec<_> = carried
        .iter()
        .zip(&publishing)
        .map(|(graph, from)| (graph.name.as_str(), graph.info, from.len()))
        .collect();
    let gates = match engine.disruptors[at].gates(&gated) {
        Ok(gates) => gates,
        Err(reason) => return Err(error(engine, reason)),
    };
    let disruptor = &mut engine.disruptors[at];
    let handles = disruptor.build(
        messages,
        gates.clone().unwrap_or_default(),
        size_of::<SymbolId>() + largest,
        &from_names,
        &to_names,
    );
    let handles = match handles {
        Ok(handles) => handles,
        Err(e) => return Err(error(engine, e.to_string())),
    };
    info!("{}", engine.disruptors[at]);
    let batch = engine.disruptors[at].batch();
    let readers = Readers::new(to.iter().filter_map(|&thread| engine.sleeper(thread)));
    for (&thread, publisher) in from.iter().zip(handles.publishers) {
        let mut messages = Vec::new();
        for (kind, (graph, senders)) in carried.iter().zip(&publishing).enumerate() {
            let Some(index) = senders.iter().position(|&from| from == thread) else { continue };
            let gate = gates.as_ref().map(|gates| (gates[kind].clone(), index));
            messages.push(Output { name: graph.name.clone(), kind: kind as u32, gate });
        }
        let (name, report) = (engine.disruptors[at].name().to_string(), handles.report.clone());
        let readers = readers.clone();
        engine.call(thread, move |local| {
            local.add_output(&name, publisher, messages, report, false, readers)
        })??;
    }
    for (&thread, subscriber) in to.iter().zip(handles.subscribers) {
        let here = |graph: &&Graph| graph.through.get(&thread) == Some(&at);
        let messages = carried.iter().map(|graph| here(graph).then(|| graph.name.clone())).collect();
        let name = engine.disruptors[at].name().to_string();
        engine.call(thread, move |local| local.add_input(&name, subscriber, messages, batch))??;
    }
    Ok(())
}

/// Creates the cells and the rings of keys of a ConflatedDisruptor, and gives their ends to the threads. A thread may
/// publish into it and receive from it: a ring of keys never fills, so it never waits for itself.
fn connect_conflated(
    engine: &mut Engine,
    at: usize,
    carried: &[&Graph],
    from: &[usize],
    to: &[usize],
    keys_per_name: u64,
    copies: usize,
) -> Result<(), EngineError> {
    let error = |engine: &Engine, reason: String| EngineError::Disruptor {
        disruptor: engine.disruptors[at].name().into(),
        reason,
    };
    let keys = keys_per_name * carried.len() as u64;
    let slots = conflated::ring_slots(keys).map_err(|reason| error(engine, reason))?;
    // The cells of each name, with a writer for each thread that publishes it
    let mut caches = Vec::new();
    let mut writers = Vec::new();
    for graph in carried {
        let largest = graph.info.required_size(&graph.capacities);
        let largest = largest.expect("Local::message() checked the capacities, and the sizes are below 4 GB");
        let publishing: Vec<usize> = senders(graph, at).collect();
        let made = channel::LastValueCache::new(
            keys_per_name as usize,
            size_of::<SymbolId>() + largest,
            copies,
            publishing.len(),
        );
        let (cache, made) = match made {
            Ok(made) => made,
            Err(e) => return Err(error(engine, format!("message {}: {e}", graph.name))),
        };
        caches.push(cache);
        writers.push(publishing.into_iter().zip(made).collect::<Vec<_>>());
    }
    // A ring of keys for each thread that receives, with a publisher for each thread that publishes a name it gets
    let gets = |graph: &Graph, thread: usize| graph.through.get(&thread) == Some(&at);
    let mut rings: BTreeMap<usize, Vec<channel::Publisher>> = BTreeMap::new();
    let mut targets: BTreeMap<(usize, usize), Vec<conflated::Target>> = BTreeMap::new();
    for &thread in to {
        let queued: Arc<[AtomicU8]> = (0..keys).map(|_| AtomicU8::new(0)).collect();
        let names = carried.iter().enumerate().filter(|(_, graph)| gets(graph, thread));
        let publishing =
            names.clone().flat_map(|(_, graph)| senders(graph, at)).filter(|&from| from != thread);
        let publishing = unique(publishing.collect());
        let builder = channel::Disruptor::builder(slots, size_of::<u64>());
        let builder =
            publishing.iter().fold(builder, |builder, &from| builder.publisher(engine.thread_name(from)));
        let built = builder.subscriber(engine.thread_name(thread)).build();
        let (_, publishers, mut subscribers) = match built {
            Ok(built) => built,
            Err(e) => return Err(error(engine, e.to_string())),
        };
        for (&from, publisher) in publishing.iter().zip(publishers) {
            let ring = rings.entry(from).or_default();
            ring.push(publisher);
            let sent = names.clone().filter(|(_, graph)| senders(graph, at).any(|known| known == from));
            for (index, _) in sent {
                let reader = Readers::new(engine.sleeper(thread));
                let target = conflated::Target { queued: queued.clone(), ring: ring.len() - 1, reader };
                targets.entry((index, from)).or_default().push(target);
            }
        }
        let sources = carried
            .iter()
            .zip(&caches)
            .map(|(graph, cache)| gets(graph, thread).then(|| (graph.name.clone(), cache.clone())));
        let sources = sources.collect();
        let (name, keys) = (engine.disruptors[at].name().to_string(), subscribers.remove(0));
        engine.call(thread, move |local| {
            local.add_conflated_input(&name, keys, sources, queued, keys_per_name)
        })??;
    }
    let mut outputs: BTreeMap<usize, Vec<conflated::Output>> = BTreeMap::new();
    for (index, (graph, writers)) in carried.iter().zip(writers).enumerate() {
        for (from, writer) in writers {
            let targets = targets.remove(&(index, from)).unwrap_or_default();
            let output = conflated::Output {
                name: graph.name.clone(),
                index: index as u32,
                writer,
                keys_per_name,
                targets,
            };
            outputs.entry(from).or_default().push(output);
        }
    }
    for (from, outputs) in outputs {
        let rings = rings.remove(&from).unwrap_or_default();
        let name = engine.disruptors[at].name().to_string();
        engine.call(from, move |local| local.add_conflated_output(&name, rings, outputs))??;
    }
    let names = |engine: &Engine, threads: &[usize]| -> Vec<String> {
        threads.iter().map(|&thread| engine.thread_name(thread).into()).collect()
    };
    let (from_names, to_names) = (names(engine, from), names(engine, to));
    let messages = carried.iter().map(|graph| graph.name.clone()).collect();
    engine.disruptors[at].conflated(messages, caches, from_names, to_names, slots);
    info!("{}", engine.disruptors[at]);
    Ok(())
}

/// Creates the rings of the nodes that asked for one, with a publisher on each thread that publishes a name it matches
fn feed_rings(engine: &mut Engine, graphs: &[Graph]) -> Result<(), EngineError> {
    for slot in engine.shared.rings() {
        let error = |reason: String| EngineError::Ring { node: slot.node.clone(), reason };
        let thread = engine.thread_index(slot.thread.as_deref()).expect("the node runs on it");
        let carried: Vec<&Graph> = graphs.iter().filter(|graph| slot.filter.matches(&graph.name)).collect();
        if carried.is_empty() {
            return Err(error(format!("no message name with a publisher matches {}", slot.filter)));
        }
        if let Some(graph) = carried.iter().find(|graph| graph.publishers.contains_key(&thread)) {
            return Err(error(format!(
                "the thread {} publishes {} and reads the ring: when the ring is full, it would wait for itself. \
                 Give the node another thread",
                engine.thread_name(thread),
                graph.name
            )));
        }
        let from = unique(carried.iter().flat_map(|graph| graph.publishers.keys().copied()).collect());
        let largest = carried.iter().map(|graph| graph.info.required_size(&graph.capacities)).max().flatten();
        let largest = largest.expect("Local::message() checked the capacities, and the sizes are below 4 GB");
        let head = if slot.timed { size_of::<u64>() + size_of::<SymbolId>() } else { size_of::<SymbolId>() };
        let builder = channel::Disruptor::builder(slot.capacity, head + largest);
        let builder = from.iter().fold(builder, |builder, &at| builder.publisher(engine.thread_name(at)));
        let (ring, publishers, mut readers) =
            builder.subscriber(slot.node.clone()).build().map_err(|e| error(e.to_string()))?;
        for (&at, publisher) in from.iter().zip(publishers) {
            let messages = carried.iter().enumerate().filter(|(_, graph)| graph.publishers.contains_key(&at));
            let messages = messages.map(|(kind, graph)| Output {
                name: graph.name.clone(),
                kind: kind as u32,
                gate: None,
            });
            let messages = messages.collect();
            let node = slot.node.clone();
            let timed = slot.timed;
            let readers = Readers::new(engine.sleeper(thread));
            engine.call(at, move |local| {
                local.add_output(&node, publisher, messages, None, timed, readers)
            })??;
        }
        let messages: Vec<RingMessage> = carried
            .iter()
            .map(|graph| RingMessage {
                name: graph.name.clone(),
                info: graph.info,
                capacities: graph.capacities.clone(),
            })
            .collect();
        let names = messages.iter().map(|message| message.name.as_str()).collect::<Vec<_>>().join(", ");
        info!(
            "ring of node {}: messages {names}; from {}; {} slots of {} bytes",
            slot.node,
            ring.publishers().join(", "),
            ring.slots(),
            ring.frame_size()
        );
        let reader = readers.pop().expect("one subscriber");
        *slot.started.lock() = Some(RingStart { reader, messages, timed: slot.timed });
    }
    Ok(())
}

/// Creates the cells of each LVC, connects its readers, and gives its writers to the threads that publish the names
fn keep(engine: &mut Engine, graphs: &[Graph]) -> Result<(), EngineError> {
    let mut readers: Vec<Vec<Arc<ReaderSlot>>> = vec![Vec::new(); engine.lvcs.len()];
    for slot in engine.shared.lvc_readers() {
        let reader_error = |reason: String| EngineError::LvcReader {
            node: slot.node.clone(),
            message: slot.message.clone(),
            reason,
        };
        let mut lvcs = (0..engine.lvcs.len()).filter(|&at| engine.lvcs[at].keeps(&slot.message));
        match (lvcs.next(), lvcs.next()) {
            (Some(at), None) => readers[at].push(slot),
            (None, _) => return Err(reader_error("no LVC of the config keeps it".into())),
            (Some(first), Some(second)) => {
                let (first, second) = (engine.lvcs[first].name(), engine.lvcs[second].name());
                return Err(reader_error(format!("two LVCs keep it, {first} and {second}")));
            }
        }
    }
    for (at, readers) in readers.into_iter().enumerate() {
        let lvc = engine.lvcs[at].name().to_string();
        let error = |reason: String| EngineError::Lvc { lvc: lvc.clone(), reason };
        let kept: Vec<&Graph> = graphs.iter().filter(|graph| engine.lvcs[at].keeps(&graph.name)).collect();
        if kept.is_empty() {
            let filter = engine.lvcs[at].filter();
            return Err(error(format!(
                "keeps no message: no message name with a publisher matches {filter}"
            )));
        }
        if readers.is_empty() {
            return Err(error("has no reader: nodes get one with NodeContext::lvc()".into()));
        }
        for slot in &readers {
            let reader_error = |reason: String| EngineError::LvcReader {
                node: slot.node.clone(),
                message: slot.message.clone(),
                reason,
            };
            let Some(graph) = kept.iter().find(|graph| graph.name == slot.message) else {
                let known = kept.iter().map(|graph| graph.name.as_str()).collect::<Vec<_>>().join(", ");
                return Err(reader_error(format!("lvc {lvc} has no publisher of it: it keeps {known}")));
            };
            if let Some(reads) = slot.info
                && (graph.info.id != reads.id || !graph.info.reads_as(reads))
            {
                let is = graph.info;
                let reason = format!(
                    "it reads {} v{}, the message is {} v{}",
                    reads.name, reads.version, is.name, is.version
                );
                return Err(reader_error(reason));
            }
        }
        for graph in kept {
            let size = graph.info.required_size(&graph.capacities);
            let size = size.expect("Local::message() checked the capacities, and the sizes are below 4 GB");
            let publishers = graph.publishers.values().flatten().cloned().collect();
            let here = readers.iter().filter(|slot| slot.message == graph.name);
            let mut names: Vec<String> = Vec::new();
            for slot in here.clone() {
                if !names.contains(&slot.node) {
                    names.push(slot.node.clone());
                }
            }
            let threads = graph.publishers.len();
            let writers =
                engine.lvcs[at].keep(graph.name.clone(), size, threads, publishers, names).map_err(error)?;
            for slot in here {
                let _ = slot.started.set(Started { cache: writers[0].cache().clone(), info: graph.info });
            }
            let threads: Vec<usize> = graph.publishers.keys().copied().collect();
            for (thread, writer) in threads.into_iter().zip(writers) {
                let (lvc, message) = (lvc.clone(), graph.name.clone());
                engine.call(thread, move |local| local.add_lvc(&lvc, &message, writer))??;
            }
        }
        info!("{}", engine.lvcs[at]);
    }
    Ok(())
}

/// Gives each thread that publishes the message of a symbol subscriber what adds them to its table
fn add_symbols(engine: &mut Engine, graphs: &[Graph]) -> Result<(), EngineError> {
    for at in 0..engine.symbol_subscribers.len() {
        let node = &mut engine.symbol_subscribers[at];
        let name = node.name().to_string();
        let error = |reason: String| EngineError::SymbolSubscriber { node: name.clone(), reason };
        let Some(graph) = graphs.iter().find(|graph| graph.name == node.message()) else {
            return Err(error(format!("message {} has no publisher", node.message())));
        };
        let fillers = node.fillers(graph.info, graph.publishers.len()).map_err(error)?;
        for (&thread, filler) in graph.publishers.keys().zip(fillers) {
            let (name, message) = (name.clone(), graph.name.clone());
            engine.call(thread, move |local| local.add_symbol_subscriber(&name, &message, filler))??;
        }
        let publishers: Vec<&str> = graph.publishers.values().flatten().map(String::as_str).collect();
        info!("{}, on the threads of {}", engine.symbol_subscribers[at], publishers.join(", "));
    }
    Ok(())
}

/// `Orders (trading.Order v1): published by feed (thread io); subscribed by risk (thread risk, through toRisk)`.
/// The engine's thread isn't named.
fn describe(engine: &Engine, graph: &Graph) -> String {
    let nodes = |side: &Side, through: &BTreeMap<usize, usize>| {
        let threads = side.iter().map(|(&thread, nodes)| {
            let nodes = nodes.join(", ");
            let name = engine.thread_name(thread);
            match through.get(&thread) {
                Some(&at) => format!("{nodes} (thread {name}, through {})", engine.disruptors[at].name()),
                None if thread != 0 => format!("{nodes} (thread {name})"),
                None => nodes,
            }
        });
        threads.collect::<Vec<_>>().join(", ")
    };
    let mut text = format!("{} ({} v{})", graph.name, graph.info.name, graph.info.version);
    let mut separator = ": ";
    if !graph.publishers.is_empty() {
        text += &format!("{separator}published by {}", nodes(&graph.publishers, &BTreeMap::new()));
        separator = "; ";
    }
    if !graph.subscribers.is_empty() {
        text += &format!("{separator}subscribed by {}", nodes(&graph.subscribers, &graph.through));
    }
    text
}
