//! Threads pinned to CPUs: `cpu` of the threads of a config. Linux and Windows can pin a thread; elsewhere the engine
//! warns and runs them unpinned.

use std::io::Write;
use std::sync::{Mutex, MutexGuard, OnceLock};

use nodenative::config::parse_yaml;
use nodenative::{Engine, Node, NodeContext, NodeResult, Registry, current_cpu};

/// Runs on a thread of the config
struct WhereNode;

impl Node for WhereNode {
    fn new(_ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self)
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_node::<WhereNode>("Where").unwrap();
    registry
}

/// The tests share the log
static SERIAL: Mutex<()> = Mutex::new(());
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct LogWriter;

impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The lines logged from now on, by every thread
fn log() -> MutexGuard<'static, ()> {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| LogWriter)
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    LOG.lock().unwrap().clear();
    serial
}

/// The lines about pinning, without the level
fn pinning() -> Vec<String> {
    let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
    let lines = log.lines().filter(|line| line.contains("pinned") || line.contains("unpinned"));
    lines.map(|line| line.trim_start().split_once(' ').unwrap().1.to_owned()).collect()
}

fn started(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The CPU that runs the node now, as the node sees it on its thread
fn cpu_of(engine: &mut Engine, node: &str) -> Option<usize> {
    engine.with_node(node, |_: &WhereNode| current_cpu()).unwrap()
}

#[test]
fn a_thread_and_the_engine_pinned() {
    let _log = log();
    let mut engine = started(
        "threads: [{ name: p, wait: spin, cpu: 0 }, { name: engine, cpu: 0 }]
nodes: [{ type: Where, name: there, thread: p }, { type: Where, name: here }, { type: Where, name: free, thread: f }]",
    );
    if cfg!(any(target_os = "linux", windows)) {
        assert_eq!(cpu_of(&mut engine, "there"), Some(0));
        assert_eq!(cpu_of(&mut engine, "here"), Some(0));
        assert_eq!(pinning(), ["thread p pinned to cpu 0", "thread engine pinned to cpu 0"]);
    } else {
        assert_eq!(cpu_of(&mut engine, "there"), None);
        assert_eq!(
            pinning(),
            [
                "thread p runs unpinned: cpu 0: only Linux and Windows can pin a thread",
                "thread engine runs unpinned: cpu 0: only Linux and Windows can pin a thread"
            ]
        );
    }
    engine.stop().unwrap();
}

#[test]
fn a_cpu_that_is_not_online_runs_unpinned() {
    let _log = log();
    let mut engine = started(
        "threads: [{ name: p, cpu: 1000 }, { name: q, cpu: 5000 }]
nodes: [{ type: Where, name: there, thread: p }, { type: Where, name: further, thread: q }]",
    );
    let expected: [&str; 2] = if cfg!(target_os = "linux") {
        [
            "thread p runs unpinned: cpu 1000: Invalid argument (os error 22)",
            "thread q runs unpinned: cpu 5000: a set holds CPUs 0 to 1023",
        ]
    } else if cfg!(windows) {
        [
            "thread p runs unpinned: cpu 1000: a set holds CPUs 0 to 63",
            "thread q runs unpinned: cpu 5000: a set holds CPUs 0 to 63",
        ]
    } else {
        [
            "thread p runs unpinned: cpu 1000: only Linux and Windows can pin a thread",
            "thread q runs unpinned: cpu 5000: only Linux and Windows can pin a thread",
        ]
    };
    // The nodes run all the same
    let mut seen = pinning();
    seen.sort();
    assert_eq!(seen, expected);
    cpu_of(&mut engine, "there");
    cpu_of(&mut engine, "further");
    engine.stop().unwrap();
}

#[test]
fn errors() {
    let error = |config: &str| {
        let mut engine = Engine::new(registry());
        engine.configure(&parse_yaml(config, "a.yaml").unwrap()).map(drop).unwrap_err().to_string()
    };
    let config = "threads: [{ name: p, cpu: -1 }]";
    assert_eq!(
        error(config),
        format!("a.yaml:1:{}: invalid value: integer `-1`, expected usize", config.find("-1").unwrap() + 1)
    );
    let config = "threads: [{ name: p, cpu: first }]";
    assert_eq!(
        error(config),
        format!(
            "a.yaml:1:{}: invalid type: string \"first\", expected usize",
            config.find("first").unwrap() + 1
        )
    );
}
