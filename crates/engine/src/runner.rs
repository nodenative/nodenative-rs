//! The `main()` of an application. See `doc/config.md`.

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use clap::Parser;
use nodenative_config::{ConfigError, Interpolation, Kind, Value, load, validate};
use serde::Deserialize;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;
use tracing::{error, info};
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::prelude::*;

use crate::{Engine, Registry};

/// The command line of an engine
#[derive(Clone, Debug, Default, Parser)]
#[command(about = "Runs an engine of nodes from a config")]
pub struct Args {
    /// The config: .yaml, .yml, .json or .jsonc (JSON with comments)
    #[arg(short, long, value_name = "FILE")]
    pub config: PathBuf,
    /// The instance: ${arg:instance} in the config, and the name of its shared memory
    #[arg(short, long, value_name = "NAME")]
    pub instance: Option<String>,
    /// ${var:NAME} in the config, over its vars section
    #[arg(long = "var", value_name = "NAME=VALUE", value_parser = variable)]
    pub vars: Vec<(String, String)>,
    /// A JSON Schema that the config must match: .yaml, .yml, .json or .jsonc
    #[arg(long, value_name = "FILE")]
    pub schema: Option<PathBuf>,
    /// Start the engine and stop it, to test a config
    #[arg(long)]
    pub check: bool,
}

fn variable(text: &str) -> Result<(String, String), String> {
    match text.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.into(), value.into())),
        _ => Err("expected NAME=VALUE".into()),
    }
}

/// The text of a value of the `vars` section
fn variable_text(value: &Value) -> Result<String, ConfigError> {
    match &value.kind {
        Kind::String(text) => Ok(text.clone()),
        Kind::Int(number) => Ok(number.to_string()),
        Kind::Float(number) => Ok(number.to_string()),
        Kind::Bool(value) => Ok(value.to_string()),
        _ => Err(value.error(format!("a variable is a text or a number, found {}", value.kind_name()))),
    }
}

/// Reads the config of the command line, and replaces `${env:...}`, `${arg:instance}`, `${arg:config}` and
/// `${var:...}`: the `vars` section of the config, which can use `env` and `arg`, and `--var`, which wins. Then checks
/// it against the schema of `--schema`, if any.
pub fn load_config(args: &Args) -> Result<Value, ConfigError> {
    let raw = load(&args.config)?;
    let mut arg = BTreeMap::from([("config".to_string(), args.config.display().to_string())]);
    if let Some(instance) = &args.instance {
        arg.insert("instance".into(), instance.clone());
    }
    let interpolation = Interpolation::new().values("arg", arg);
    let mut vars = BTreeMap::new();
    if let Some(section) = raw.get("vars") {
        let section = interpolation.apply(section)?;
        let Kind::Map(entries) = &section.kind else {
            return Err(section.error(format!("vars is a map, found {}", section.kind_name())));
        };
        for entry in entries {
            vars.insert(entry.key.clone(), variable_text(&entry.value)?);
        }
    }
    vars.extend(args.vars.iter().cloned());
    let config = interpolation.values("var", vars).apply(&raw)?;
    if let Some(schema) = &args.schema {
        validate(&config, &load(schema)?)?;
    }
    Ok(config)
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Level {
    Trace,
    Debug,
    #[default]
    Info,
    #[serde(alias = "warn")]
    Warning,
    Error,
    Off,
}

impl From<Level> for LevelFilter {
    fn from(level: Level) -> Self {
        match level {
            Level::Trace => LevelFilter::TRACE,
            Level::Debug => LevelFilter::DEBUG,
            Level::Info => LevelFilter::INFO,
            Level::Warning => LevelFilter::WARN,
            Level::Error => LevelFilter::ERROR,
            Level::Off => LevelFilter::OFF,
        }
    }
}

/// The `logging` section
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Logging {
    #[serde(default)]
    level: Level,
    /// By module path: `{ my_nodes::book: debug }`
    #[serde(default)]
    levels: BTreeMap<String, Level>,
}

/// Writes the log to the standard output. An application that has set up its own keeps it.
fn set_up_log(config: &Value) -> Result<(), ConfigError> {
    let logging: Logging = config.get("logging").map(Value::to).transpose()?.unwrap_or_default();
    let targets = Targets::new().with_default(LevelFilter::from(logging.level));
    let targets = targets
        .with_targets(logging.levels.into_iter().map(|(name, level)| (name, LevelFilter::from(level))));
    let output = tracing_subscriber::fmt::layer().with_ansi(std::io::stdout().is_terminal());
    let _ = tracing_subscriber::registry().with(output).with(targets).try_init();
    Ok(())
}

/// The `main()` of an application, which only adds its types with the `register_*!` macros:
///
/// ```no_run
/// fn main() -> std::process::ExitCode {
///     nodenative_engine::run()
/// }
/// ```
///
/// Reads the command line ([`Args`]) and the config, sets up the log, starts the engine, runs it, and stops it on SIGINT
/// or SIGTERM. A second signal ends the program at once. Returns 0, 1 after an error, or 2 for a wrong command line.
pub fn run() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(e.exit_code() as u8);
        }
    };
    match Registry::collect().map_err(Into::into).and_then(|registry| run_with(registry, &args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The same with the types of `registry`, for an application with its own `main()`
pub fn run_with(registry: Registry, args: &Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Before the start: a signal that comes during it stops the engine after
    let (signal, again) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    for number in [SIGINT, SIGTERM] {
        // In this order: the first signal only sets the flags
        flag::register_conditional_shutdown(number, 1, again.clone())?;
        flag::register(number, again.clone())?;
        flag::register_usize(number, signal.clone(), number as usize)?;
    }
    let config = load_config(args)?;
    set_up_log(&config)?;
    let mut engine = Engine::new(registry);
    if let Some(instance) = &args.instance {
        engine.set_instance(instance);
    }
    engine.configure(&config).inspect_err(|e| error!("{e}"))?;
    engine.start()?;
    let mut result = Ok(());
    if !args.check {
        info!("running, stop with SIGINT or SIGTERM");
        result = engine.run(|| signal.load(Ordering::Relaxed) != 0);
        match &result {
            Ok(()) => info!("signal {}", signal.load(Ordering::Relaxed)),
            Err(e) => error!("{e}"),
        }
    }
    Ok(result.and(engine.stop())?)
}
