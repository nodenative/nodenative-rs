//! Shared memory: an engine takes the folder of its instance, which a second engine of the instance can't, and puts
//! its symbol tables there

use std::fs;
use std::path::PathBuf;

use nodenative::config::parse_yaml;
use nodenative::shm::{SharedMemory, ShmSymbols, shared_memory_running};
use nodenative::{Args, Engine, MainSymbol, Record, Registry, run_with};

/// A folder of the test's own, empty
fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nn-engine-shm-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn pid() -> i64 {
    i64::from(std::process::id())
}

/// `shm: { dir: ... }`, and the rest of the config
fn config(dir: &std::path::Path, rest: &str) -> String {
    format!("shm: {{ dir: '{}' }}\n{rest}", dir.display())
}

fn configured(instance: Option<&str>, config: &str) -> Result<Engine, String> {
    let mut engine = Engine::new(Registry::new());
    if let Some(instance) = instance {
        engine.set_instance(instance);
    }
    engine.configure(&parse_yaml(config, "e.yaml").unwrap()).map_err(|e| e.to_string())?;
    Ok(engine)
}

#[test]
fn an_engine_takes_the_folder_of_its_instance() {
    let dir = dir("folder");
    let config = config(&dir, "symbols: [{ type: main, capacity: 10 }]\n");
    let mut engine = configured(Some("demo"), &config).unwrap();
    assert_eq!(engine.instance(), Some("demo"));
    let path = dir.join("nodenative.demo");
    assert_eq!(engine.shared_memory().map(SharedMemory::path), Some(path.as_path()));
    assert_eq!(shared_memory_running(&dir, "demo"), Some(pid()));
    // At the place of shm
    let error = configured(Some("demo"), &config).unwrap_err();
    let runs =
        format!("shared memory: instance demo runs already, in process {} ({})", pid(), path.display());
    assert_eq!(error, format!("e.yaml:1:6: {runs}"));
    // Until the engine goes
    engine.start().unwrap();
    engine.stop().unwrap();
    assert_eq!(shared_memory_running(&dir, "demo"), Some(pid()));
    drop(engine);
    assert_eq!(shared_memory_running(&dir, "demo"), None);
    assert!(!path.exists());
    // Without shm, an instance is only a name
    let engine = configured(Some("demo"), "symbols: [{ type: main, capacity: 10 }]\n").unwrap();
    assert!(engine.shared_memory().is_none());
    assert!(!path.exists());
}

/// A symbol table copies its symbols into the segment `symbols.<type>`, which goes with the engine
#[test]
fn symbol_tables() {
    let dir = dir("symbols");
    let engine =
        configured(Some("demo"), &config(&dir, "symbols: [{ type: main, capacity: 10 }]\n")).unwrap();
    let path = dir.join("nodenative.demo").join("symbols.main");
    let symbols = ShmSymbols::open(&path).unwrap();
    assert_eq!((symbols.capacity(), symbols.len(), symbols.header().name()), (10, 0, "main".into()));
    let table = engine.symbol_table::<MainSymbol>().unwrap();
    let id = table.get_index(&MainSymbol::new("AAPL").unwrap()).unwrap();
    let mut out = [0; 2];
    assert_eq!((symbols.len(), symbols.read(id.0, &mut out)), (1, Some(MainSymbol::INFO.size)));
    assert_eq!(&bytemuck::cast_slice::<u64, u8>(&out)[..5], b"AAPL\0");
    drop(engine);
    assert!(!path.exists());

    // A segment that can't be made: the folder is gone
    let mut engine = Engine::new(Registry::new());
    engine.set_instance("gone");
    engine.share_memory(Some(&dir)).unwrap();
    fs::remove_dir_all(dir.join("nodenative.gone")).unwrap();
    let error = engine.add_symbol_table("main", 10, &[], None).unwrap_err().to_string();
    assert!(error.starts_with("shared memory: can't create "), "{error}");
}

#[test]
fn what_shm_takes() {
    let dir = dir("values");
    let error = configured(None, &config(&dir, "")).unwrap_err();
    assert_eq!(error, "e.yaml:1:6: shared memory needs the name of the instance (-i NAME)");
    assert!(configured(Some("x"), "shm: false\n").unwrap().shared_memory().is_none());
    assert!(configured(Some("x"), "shm: null\n").unwrap().shared_memory().is_none());
    assert_eq!(
        configured(Some("x"), "shm: 5\n").unwrap_err(),
        "e.yaml:1:6: shm: true, false or { dir: DIR }"
    );
    assert_eq!(
        configured(Some("x"), "shm: [a]\n").unwrap_err(),
        "e.yaml:1:6: shm: true, false or { dir: DIR }"
    );
    let error = configured(Some("x"), "shm: { dirr: a }\n").unwrap_err();
    assert!(error.starts_with("e.yaml:1:8: unknown field `dirr`"), "{error}");
    let error = configured(Some("a/b"), &config(&dir, "")).unwrap_err();
    assert_eq!(
        error,
        "e.yaml:1:6: shared memory: the instance \"a/b\" has 1 to 63 letters, digits, '-', '_' and '.'"
    );
    let error = configured(Some("x"), "shm: { dir: '/nonexistent/nodenative' }\n").unwrap_err();
    assert!(error.starts_with("e.yaml:1:6: shared memory: can't create "), "{error}");
}

#[test]
fn once_before_the_symbol_tables() {
    let dir = dir("once");
    let mut engine = Engine::new(Registry::new());
    engine.set_instance("once");
    engine.add_symbol_table("main", 10, &[], None).unwrap();
    let late = "shared memory: once, before the symbol tables";
    assert_eq!(engine.share_memory(Some(&dir)).unwrap_err().to_string(), late);
    let mut engine = Engine::new(Registry::new());
    engine.set_instance("once");
    engine.share_memory(Some(&dir)).unwrap();
    assert_eq!(engine.share_memory(Some(&dir)).unwrap_err().to_string(), late);
    engine.start().unwrap();
    let error = engine.share_memory(Some(&dir)).unwrap_err().to_string();
    assert_eq!(error, "shared memory is added after the start");
    engine.stop().unwrap();
}

/// /dev/shm on Linux, the temporary folder elsewhere
#[test]
fn the_default_folder() {
    let instance = format!("nn-test-{}", std::process::id());
    let engine = configured(Some(&instance), "shm: true\n").unwrap();
    let path = SharedMemory::folder(&SharedMemory::default_dir(), &instance);
    assert_eq!(engine.shared_memory().unwrap().path(), path);
    assert!(path.join("lock").exists());
    drop(engine);
    assert!(!path.exists());
}

/// -i names the instance of the engine
#[test]
fn the_command_line() {
    let dir = dir("cli");
    let file = dir.join("engine.yaml");
    fs::write(&file, config(&dir, "symbols: [{ type: main, capacity: 10 }]\n")).unwrap();
    let args = Args { config: file.clone(), instance: Some("cli".into()), check: true, ..Args::default() };
    run_with(Registry::new(), &args).unwrap();
    assert!(!dir.join("nodenative.cli").exists());
    let args = Args { instance: None, ..args };
    let error = run_with(Registry::new(), &args).unwrap_err().to_string();
    assert_eq!(
        error,
        format!("{}:1:6: shared memory needs the name of the instance (-i NAME)", file.display())
    );
}
