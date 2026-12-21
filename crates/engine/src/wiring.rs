//! Which threads publish and subscribe each message name, and the rings between them. See `doc/threads.md`.

use std::collections::BTreeMap;

use nodenative_core::{RecordInfo, SymbolId};
use tracing::{info, warn};

use crate::engine::Engine;
use crate::error::EngineError;

/// The nodes on one side of a message name, by thread
type Side = BTreeMap<usize, Vec<String>>;

/// A message name on all threads
struct Graph {
    name: String,
    info: &'static RecordInfo,
    capacities: Vec<u32>,
    publishers: Side,
    subscribers: Side,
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
        info!("message {}", describe(engine, graph));
        if graph.subscribers.is_empty() {
            warn!("message {} has no subscriber", graph.name);
        }
    }
    for at in 0..engine.disruptors.len() {
        connect(engine, at, &graphs)?;
    }
    Ok(())
}

fn graphs(engine: &mut Engine) -> Result<Vec<Graph>, EngineError> {
    let mut graphs = BTreeMap::new();
    for thread in 0..=engine.workers.len() {
        for endpoints in engine.call(thread, |local| local.endpoints())? {
            let known = engine.shared.name(&endpoints.name).expect("a dispatcher adds its name");
            let graph = graphs.entry(endpoints.name.clone()).or_insert_with(|| Graph {
                name: endpoints.name,
                info: known.info,
                capacities: known.capacities,
                publishers: Side::new(),
                subscribers: Side::new(),
                through: BTreeMap::new(),
            });
            if !endpoints.publishers.is_empty() {
                graph.publishers.insert(thread, endpoints.publishers);
            }
            if !endpoints.subscribers.is_empty() {
                graph.subscribers.insert(thread, endpoints.subscribers);
            }
        }
    }
    Ok(graphs.into_values().collect())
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
    let disruptor = &mut engine.disruptors[at];
    let handles = disruptor.build(messages, size_of::<SymbolId>() + largest, &from_names, &to_names);
    let handles = match handles {
        Ok(handles) => handles,
        Err(e) => return Err(error(engine, e.to_string())),
    };
    info!("{}", engine.disruptors[at]);
    let batch = engine.disruptors[at].batch();
    for (&thread, publisher) in from.iter().zip(handles.publishers) {
        let messages =
            carried.iter().enumerate().filter(|(_, graph)| senders(graph, at).any(|from| from == thread));
        let messages = messages.map(|(kind, graph)| (graph.name.clone(), kind as u32)).collect();
        let (name, report) = (engine.disruptors[at].name().to_string(), handles.report.clone());
        engine.call(thread, move |local| local.add_output(&name, publisher, messages, report))??;
    }
    for (&thread, subscriber) in to.iter().zip(handles.subscribers) {
        let here = |graph: &&Graph| graph.through.get(&thread) == Some(&at);
        let messages = carried.iter().map(|graph| here(graph).then(|| graph.name.clone())).collect();
        let name = engine.disruptors[at].name().to_string();
        engine.call(thread, move |local| local.add_input(&name, subscriber, messages, batch))??;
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
