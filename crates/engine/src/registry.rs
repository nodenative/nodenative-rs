use std::any::TypeId;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use nodenative_core::latency::LatencyMsg;
use nodenative_core::{MainSymbol, Message, Record, RecordId, RecordInfo, Symbol};

use crate::error::EngineError;
use crate::latency::{self, LatencyMonitor};
use crate::local::Local;
use crate::node::{AnyNode, Node, NodeContext, NodeInfo, NodeResult, create};
use crate::tables::{self, TableDatabase, TableFormat, TableReader};
use crate::{disruptor, lvc, symbol_subscriber};

/// Registrations that don't fit together, e.g. two types with one ID
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct RegistryError(pub(crate) String);

/// One `register_*!` of the program, run by [`Registry::collect`]
#[doc(hidden)]
#[derive(Debug)]
pub struct Registration(pub fn(&mut Registry) -> Result<(), RegistryError>);

inventory::collect!(Registration);

/// Creates a node of a type, on the thread that calls it
pub(crate) type Factory =
    Arc<dyn Fn(&mut Local, Arc<NodeInfo>) -> Result<Rc<dyn AnyNode>, EngineError> + Send + Sync>;

struct NodeType {
    rust_type: TypeId,
    factory: Factory,
}

/// Opens an empty database of a type
type OpenDatabase = fn() -> Result<Box<dyn TableDatabase>, Box<dyn Error + Send + Sync>>;

/// The database of the queries
pub(crate) struct DatabaseType {
    rust_type: TypeId,
    name: &'static str,
    pub open: OpenDatabase,
}

fn open<D: TableDatabase>() -> Result<Box<dyn TableDatabase>, Box<dyn Error + Send + Sync>> {
    Ok(Box::new(D::open()?))
}

/// The types an engine can create from a config. [`Registry::collect`] has those the program registered with the
/// `register_*!` macros; [`Registry::new`] only nodenative's own, for tests and explicit registration.
pub struct Registry {
    /// All versions
    messages: Vec<&'static RecordInfo>,
    symbols: Vec<&'static RecordInfo>,
    nodes: BTreeMap<String, NodeType>,
    /// By name: an entry names one, and errors list them in this order
    pub(crate) table_formats: BTreeMap<String, TableFormat>,
    pub(crate) table_database: Option<DatabaseType>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    /// Has nodenative's own types: [`MainSymbol`], `LatencyMsg`, the nodes [`LatencyMonitor`],
    /// [`MsgPrinter`](crate::MsgPrinter) and [`SymbolPublisher`](crate::SymbolPublisher), and the table formats `csv`,
    /// `json`, `rows`, and `parquet` and `sql`, which need a [database](Self::set_table_database)
    pub fn new() -> Self {
        let mut registry = Self {
            messages: vec![LatencyMsg::INFO],
            symbols: vec![MainSymbol::INFO],
            nodes: BTreeMap::new(),
            table_formats: BTreeMap::new(),
            table_database: None,
        };
        registry.add_node::<LatencyMonitor>(latency::TYPE).expect("the first node type");
        registry.add_node::<crate::MsgPrinter>(crate::printer::TYPE).expect("a node type of its own");
        registry
            .add_node::<crate::SymbolPublisher>(crate::symbol_publisher::TYPE)
            .expect("a node type of its own");
        registry.add_table_format("csv", tables::read_csv, &["delimiter"]).expect("the first table format");
        registry.add_table_format("json", tables::read_json, &[]).expect("a table format of its own");
        registry.add_table_format("rows", tables::read_rows, &[]).expect("a table format of its own");
        registry.add_table_format("parquet", tables::read_parquet, &[]).expect("a table format of its own");
        registry.add_table_format("sql", tables::read_sql, &[]).expect("a table format of its own");
        registry
    }

    /// The types registered with [`register_message!`](crate::register_message),
    /// [`register_symbol!`](crate::register_symbol) and [`register_node!`](crate::register_node) in the crates that
    /// are linked. Lists every conflict.
    pub fn collect() -> Result<Self, RegistryError> {
        let mut registry = Self::new();
        let mut errors = Vec::new();
        for registration in inventory::iter::<Registration> {
            if let Err(RegistryError(error)) = (registration.0)(&mut registry) {
                errors.push(error);
            }
        }
        if errors.is_empty() {
            return Ok(registry);
        }
        errors.sort(); // the order of the registrations is the linker's
        Err(RegistryError(format!("the registry has conflicts:\n  {}", errors.join("\n  "))))
    }

    /// Several versions of a type may be registered: the engine uses the newest, or the version of the config
    pub fn add_message<M: Message + ?Sized>(&mut self) -> Result<&mut Self, RegistryError> {
        add(&mut self.messages, M::INFO, "message")?;
        Ok(self)
    }

    /// Also adds the parents of a derived symbol
    pub fn add_symbol<S: Symbol + ?Sized>(&mut self) -> Result<&mut Self, RegistryError> {
        for info in std::iter::successors(Some(S::INFO), |info| info.parent) {
            add(&mut self.symbols, info, "symbol")?;
        }
        Ok(self)
    }

    /// A node type, under the name the config uses
    pub fn add_node<N: Node>(&mut self, name: &str) -> Result<&mut Self, RegistryError> {
        if self.nodes.get(name).is_some_and(|known| known.rust_type == TypeId::of::<N>()) {
            return Ok(self);
        }
        self.add_node_with(name, N::new)
    }

    /// A node type created by a function instead of [`Node::new`], e.g. with more than the config has. It runs on the
    /// thread of the node, so what it brings has to be `Send` and `Sync`; the node doesn't.
    pub fn add_node_with<N: Node>(
        &mut self,
        name: &str,
        new: impl Fn(&mut NodeContext<'_, N>) -> NodeResult<N> + Send + Sync + 'static,
    ) -> Result<&mut Self, RegistryError> {
        if disruptor::is_disruptor(name) || name == lvc::TYPE || name == symbol_subscriber::TYPE {
            return Err(RegistryError(format!("node {name} is a type of nodenative")));
        }
        if self.nodes.contains_key(name) {
            return Err(RegistryError(format!(
                "node {name} is registered twice, with two types or functions"
            )));
        }
        let factory: Factory = Arc::new(move |local, info| create(local, info, &new));
        self.nodes.insert(name.into(), NodeType { rust_type: TypeId::of::<N>(), factory });
        Ok(self)
    }

    /// A format of the tables of the config, under the key that names it in an entry (`csv: ref/venues.csv`), with the
    /// keys of its options. The reader gets the entry: see [`TableSource`](crate::TableSource).
    pub fn add_table_format(
        &mut self,
        name: &str,
        reader: TableReader,
        options: &[&str],
    ) -> Result<&mut Self, RegistryError> {
        let every = ["name", "columns", "types"];
        if let Some(key) = std::iter::once(&name).chain(options).find(|key| every.contains(key)) {
            return Err(RegistryError(format!("table format {name}: {key} is a key of every table")));
        }
        if self.table_formats.contains_key(name) {
            return Err(RegistryError(format!("table format {name} is registered twice")));
        }
        let options = options.iter().map(|&option| option.to_owned()).collect();
        self.table_formats.insert(name.into(), TableFormat { name: name.into(), reader, options });
        Ok(self)
    }

    /// The database of [`Engine::query`](crate::Engine::query) and of the `sql` and `parquet` tables, which the first
    /// query opens: DuckDB with `nodenative::duckdb::add_to()`. Refuses a second type.
    pub fn set_table_database<D: TableDatabase>(&mut self) -> Result<&mut Self, RegistryError> {
        let name = std::any::type_name::<D>();
        if let Some(known) = &self.table_database
            && known.rust_type != TypeId::of::<D>()
        {
            return Err(RegistryError(format!("two table databases, {} and {name}", known.name)));
        }
        self.table_database = Some(DatabaseType { rust_type: TypeId::of::<D>(), name, open: open::<D> });
        Ok(self)
    }

    /// It has a [database](Self::set_table_database): a node or a plugin that runs SQL checks it in its config
    pub fn has_table_database(&self) -> bool {
        self.table_database.is_some()
    }

    /// A version of a message type, the newest for `None`
    pub fn message(&self, name: &str, version: Option<u32>) -> Result<&'static RecordInfo, EngineError> {
        find(&self.messages, "message", name, version)
    }

    pub fn symbol(&self, name: &str, version: Option<u32>) -> Result<&'static RecordInfo, EngineError> {
        find(&self.symbols, "symbol", name, version)
    }

    /// A message type, else a symbol type: a message name can have the type of a symbol, as those of a
    /// [`SymbolPublisher`](crate::SymbolPublisher) and a [`SymbolSubscriberNode`](crate::SymbolSubscriberNode)
    pub fn message_or_symbol(
        &self,
        name: &str,
        version: Option<u32>,
    ) -> Result<&'static RecordInfo, EngineError> {
        match self.message(name, version) {
            Err(EngineError::UnknownType { .. }) if self.symbols.iter().any(|info| info.name == name) => {
                self.symbol(name, version)
            }
            found => found,
        }
    }

    /// The newest version of a message type
    pub fn newest_message(&self, id: RecordId) -> Option<&'static RecordInfo> {
        self.messages.iter().copied().filter(|info| info.id == id).max_by_key(|info| info.version)
    }

    pub(crate) fn factory(&self, node_type: &str) -> Option<Factory> {
        self.nodes.get(node_type).map(|known| known.factory.clone())
    }
}

fn add(
    list: &mut Vec<&'static RecordInfo>,
    info: &'static RecordInfo,
    kind: &str,
) -> Result<(), RegistryError> {
    if let Some(conflict) = list.iter().find_map(|known| known.conflict(info)) {
        return Err(RegistryError(format!("{kind} {conflict}")));
    }
    if !list.iter().any(|known| known.same_layout(info)) {
        list.push(info);
    }
    Ok(())
}

fn find(
    list: &[&'static RecordInfo],
    kind: &'static str,
    name: &str,
    version: Option<u32>,
) -> Result<&'static RecordInfo, EngineError> {
    let versions = list.iter().copied().filter(|info| info.name == name);
    let newest = versions.clone().max_by_key(|info| info.version);
    let newest = newest.ok_or_else(|| EngineError::UnknownType { kind, name: name.into() })?;
    let Some(version) = version else { return Ok(newest) };
    let mut versions = versions.filter(|info| info.version == version);
    versions.next().ok_or_else(|| EngineError::UnknownVersion { kind, name: name.into(), version })
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names =
            |list: &[&'static RecordInfo]| list.iter().map(|info| info.to_string()).collect::<Vec<_>>();
        f.debug_struct("Registry")
            .field("messages", &names(&self.messages))
            .field("symbols", &names(&self.symbols))
            .field("nodes", &self.nodes.keys())
            .field("table_formats", &self.table_formats.keys())
            .field("table_database", &self.table_database.as_ref().map(|database| database.name))
            .finish()
    }
}

/// Registers message types for [`Registry::collect`]: `register_message!(OrderMsg, Flex<BookMsg>);`
///
/// The linker drops a library crate that the program never names, and its registrations with it: write
/// `use my_nodes as _;` in the program.
#[macro_export]
macro_rules! register_message {
    ($($message:ty),+ $(,)?) => {$(
        $crate::__private::inventory::submit! {
            $crate::__private::Registration(|registry| registry.add_message::<$message>().map(drop))
        }
    )+};
}

/// Registers symbol types and their parents: `register_symbol!(VenueSym);`
#[macro_export]
macro_rules! register_symbol {
    ($($symbol:ty),+ $(,)?) => {$(
        $crate::__private::inventory::submit! {
            $crate::__private::Registration(|registry| registry.add_symbol::<$symbol>().map(drop))
        }
    )+};
}

/// Registers a table format, with the keys of its options: `register_table_format!("xml", read_xml, ["root"]);`. See
/// [`Registry::add_table_format`].
#[macro_export]
macro_rules! register_table_format {
    ($name:literal, $reader:path $(, [$($option:literal),* $(,)?])? $(,)?) => {
        $crate::__private::inventory::submit! {
            $crate::__private::Registration(|registry| {
                registry.add_table_format($name, $reader, &[$($($option),*)?]).map(drop)
            })
        }
    };
}

/// Registers the database of the queries: `register_table_database!(Database);`. See
/// [`Registry::set_table_database`].
#[macro_export]
macro_rules! register_table_database {
    ($database:ty) => {
        $crate::__private::inventory::submit! {
            $crate::__private::Registration(|registry| registry.set_table_database::<$database>().map(drop))
        }
    };
}

/// Registers node types, under the names of the Rust types: `register_node!(BookNode);`
#[macro_export]
macro_rules! register_node {
    ($($node:ident),+ $(,)?) => {$(
        $crate::__private::inventory::submit! {
            $crate::__private::Registration(|registry| registry.add_node::<$node>(stringify!($node)).map(drop))
        }
    )+};
}
