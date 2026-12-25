//! The HTTP plugin of the engine's symbol tables: Symbols (their capacities, their symbols, and the IDs of symbols)

use std::collections::HashMap;
use std::fmt::{self, Write};
use std::sync::Arc;

use http::StatusCode;
use nodenative_core::text::{JsonRecords, symbol_name, to_json, write_json_string};
use nodenative_core::{RecordInfo, SymbolId, SymbolStore, SymbolTables};
use nodenative_engine::NodeResult;

use crate::json::{entry, error, one_or_many, path_value, query_value, symbol_store};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Request, Response, json};
use crate::routes::Routes;

/// What a [`Symbols`] answers
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Info = 1,
    List = 2,
    Get = 4,
    Find = 8,
    Create = 16,
}

const OPERATIONS: [(&str, Operation); 5] = [
    ("info", Operation::Info),
    ("list", Operation::List),
    ("get", Operation::Get),
    ("find", Operation::Find),
    ("create", Operation::Create),
];

/// The symbol tables of the engine over HTTP: their capacities, their symbols, the IDs of symbols, and new symbols.
///
/// ```yaml
/// - type: Symbols
///   path: /symbols
///   symbols: [main, test.Stock]      # the tables it serves, by their symbol type
///   operations: [info, list, get]    # what it answers: info, list, get, find, create; all but create by default
///   maxList: 1000                    # the most symbols of an answer
/// ```
///
/// | Operation | Request | Answer |
/// |---|---|---|
/// | info | `GET {path}`, `GET {path}/{type}` | the tables, or one: `{"type", "version", "parents", "identity", "size", "capacity", "arrays": {name: capacity}}` |
/// | list | `GET {path}/{type}/symbols?from=0&limit=100` | `{"size", "symbols": [{"id", "symbol"}...], "next"}`, `next` when more follow |
/// | get | `GET {path}/{type}/symbols/{name}`, `GET {path}/{type}/ids/{id}` | `{"id", "symbol"}`, 404 for none |
/// | find | `POST {path}/{type}/find` with the JSON of a symbol, or an array | `{"id"}`, 404 for none; for an array, `{"id": null}` for one that is not there |
/// | create | `POST {path}/{type}/symbols` with the JSON of a symbol, or an array | `{"id", "created"}` for each, added if there is none, its arrays up to the capacities of the table, the levels of the fields it names filled; 507 when the table has no room for all: then none is added |
///
/// A name is that of a `MainSymbol`, else the ID; so is a `SymbolIdOf` field, which names a symbol of the engine's
/// tables. The tables are read and written from any thread: every thread of the server answers.
pub struct Symbols {
    types: Vec<Type>,
    /// For the text of the symbols of SymbolIdOf fields
    tables: Arc<dyn SymbolTables + Send + Sync>,
    operations: u32,
    max_list: u64,
}

/// A table it serves
struct Type {
    /// The symbol type, in the paths
    name: String,
    store: Arc<SymbolStore>,
}

impl fmt::Debug for Symbols {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let types: Vec<&str> = self.types.iter().map(|t| t.name.as_str()).collect();
        f.debug_struct("Symbols")
            .field("types", &types)
            .field("operations", &self.operations)
            .field("max_list", &self.max_list)
            .finish()
    }
}

impl HttpPlugin for Symbols {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = entry(ctx, "Symbols", &["symbols", "operations", "maxList"])?;
        let Some(symbols) = entry.get("symbols") else {
            return Err(entry.error("Symbols needs symbols: the symbol types whose tables it serves").into());
        };
        let mut types: Vec<Type> = Vec::new();
        for value in one_or_many(symbols) {
            let name: String = value.to()?;
            let store = symbol_store(ctx, value)?;
            if store.info().fields.is_empty() {
                let error = format!("the symbol type {name} has no fields: its symbols have no JSON");
                return Err(value.error(error).into());
            }
            if types.iter().any(|known| Arc::ptr_eq(&known.store, &store)) {
                return Err(value.error(format!("the symbol type {name} is there twice")).into());
            }
            types.push(Type { name, store });
        }
        let mut operations = Operation::Info as u32 | Operation::List as u32 | Operation::Get as u32;
        operations |= Operation::Find as u32;
        if let Some(value) = entry.get("operations") {
            operations = 0;
            for value in one_or_many(value) {
                let name: String = value.to()?;
                let Some(&(_, operation)) = OPERATIONS.iter().find(|(text, _)| *text == name) else {
                    let error = format!("unknown operation {name}: info, list, get, find or create");
                    return Err(value.error(error).into());
                };
                operations |= operation as u32;
            }
        }
        let max_list = match entry.get("maxList") {
            Some(value) => match value.to::<u64>()? {
                0 => return Err(value.error("maxList is at least 1").into()),
                max => max,
            },
            None => 1000,
        };
        Ok(Self { types, tables: ctx.node().symbol_tables(), operations, max_list })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        /// A route that answers at once, with the table of the path
        fn add(
            routes: &mut Routes,
            plugin: &Arc<Symbols>,
            post: bool,
            path: &str,
            answer: fn(&Symbols, &Request, &Type) -> Response,
        ) -> NodeResult {
            let plugin = plugin.clone();
            let handler = move |request: Request| {
                let response = match plugin.type_of(&request) {
                    Ok(table) => answer(&plugin, &request, table),
                    Err(response) => response,
                };
                async move { response }
            };
            match post {
                true => routes.post(path, handler)?,
                false => routes.get(path, handler)?,
            };
            Ok(())
        }
        if self.has(Operation::Info) {
            let plugin = self.clone();
            routes.get("/", move |_| {
                let mut body = String::from("[");
                for (i, table) in plugin.types.iter().enumerate() {
                    body.push_str(if i == 0 { "" } else { "," });
                    append_info(&mut body, table);
                }
                body.push_str("]\n");
                async move { json(StatusCode::OK, body) }
            })?;
            add(routes, &self, false, "/:type", |_, _, table| {
                let mut body = String::new();
                append_info(&mut body, table);
                body.push('\n');
                json(StatusCode::OK, body)
            })?;
        }
        if self.has(Operation::List) {
            add(routes, &self, false, "/:type/symbols", Self::list)?;
        }
        if self.has(Operation::Get) {
            add(routes, &self, false, "/:type/symbols/:symbol", |plugin, request, table| {
                let text = path_value(request, "symbol");
                send_symbol(table, table.store.find_text(&text), &text, &*plugin.tables)
            })?;
            add(routes, &self, false, "/:type/ids/:id", |plugin, request, table| {
                let text = path_value(request, "id");
                let digits = !text.is_empty() && text.bytes().all(|c| c.is_ascii_digit());
                let id = text.parse().ok().filter(|_| digits).map(SymbolId);
                send_symbol(table, id, &text, &*plugin.tables)
            })?;
        }
        if self.has(Operation::Find) {
            add(routes, &self, true, "/:type/find", |plugin, request, table| {
                find_or_create(request, table, false, &*plugin.tables)
            })?;
        }
        if self.has(Operation::Create) {
            add(routes, &self, true, "/:type/symbols", |plugin, request, table| {
                find_or_create(request, table, true, &*plugin.tables)
            })?;
        }
        Ok(())
    }
}

impl Symbols {
    fn has(&self, operation: Operation) -> bool {
        self.operations & operation as u32 != 0
    }

    /// The table of the path, or a 404
    fn type_of(&self, request: &Request) -> Result<&Type, Response> {
        let name = path_value(request, "type");
        let found = self.types.iter().find(|table| table.name == name);
        found.ok_or_else(|| error(StatusCode::NOT_FOUND, &format!("no symbol table {name} here")))
    }

    fn list(&self, request: &Request, table: &Type) -> Response {
        let number = |name| match query_value(request.query(), name) {
            None => Some(None),
            Some(text) => {
                let digits = !text.is_empty() && text.bytes().all(|c| c.is_ascii_digit());
                text.parse::<u64>().ok().filter(|_| digits).map(Some)
            }
        };
        let (Some(from), Some(limit)) = (number("from"), number("limit")) else {
            return error(StatusCode::BAD_REQUEST, "from and limit are numbers");
        };
        let store = &table.store;
        let size = store.len(); // the symbols below it are written
        let begin = from.unwrap_or(0).min(size);
        let end = begin + limit.unwrap_or(self.max_list).min(self.max_list).min(size - begin);
        let mut body = format!("{{\"size\":{size},\"symbols\":[");
        for id in begin..end {
            body.push_str(if id == begin { "" } else { "," });
            append_symbol(&mut body, store, SymbolId(id), &*self.tables);
        }
        body.push(']');
        if end < size {
            let _ = write!(body, ",\"next\":{end}");
        }
        body.push_str("}\n");
        json(StatusCode::OK, body)
    }
}

/// `{"type", "version", "parents", "identity", "size", "capacity", "arrays"}`
fn append_info(out: &mut String, table: &Type) {
    let store = &table.store;
    let info = store.info();
    out.push_str("{\"type\":");
    write_json_string(out, info.name);
    let _ = write!(out, ",\"version\":{},\"parents\":[", info.version);
    let mut parent = info.parent;
    let mut first = true;
    while let Some(level) = parent {
        out.push_str(if first { "" } else { "," });
        write_json_string(out, level.name);
        (parent, first) = (level.parent, false);
    }
    out.push_str("],\"identity\":");
    let identity = info.identity.and_then(|id| info.level(id)).map_or(info.name, |level| level.name);
    write_json_string(out, identity);
    let _ = write!(out, ",\"size\":{},\"capacity\":{},\"arrays\":{{", store.len(), store.capacity());
    for (k, (array, capacity)) in info.arrays.iter().zip(store.max_dims()).enumerate() {
        out.push_str(if k == 0 { "" } else { "," });
        write_json_string(out, array.name);
        let _ = write!(out, ":{capacity}");
    }
    out.push_str("}}");
}

/// `{"id", "symbol"}`
fn append_symbol(out: &mut String, store: &SymbolStore, id: SymbolId, tables: &dyn SymbolTables) {
    let symbol = store.get(id).expect("a symbol below the size");
    let _ = write!(out, "{{\"id\":{},\"symbol\":", id.0);
    out.push_str(&to_json(store.info(), symbol.bytes(), Some(tables)));
    out.push('}');
}

fn send_symbol(table: &Type, id: Option<SymbolId>, text: &str, tables: &dyn SymbolTables) -> Response {
    match id.filter(|id| id.0 < table.store.len()) {
        Some(id) => {
            let mut body = String::new();
            append_symbol(&mut body, &table.store, id, tables);
            body.push('\n');
            json(StatusCode::OK, body)
        }
        None => error(StatusCode::NOT_FOUND, &format!("no symbol {text} in {}", table.name)),
    }
}

/// The end of the level of `info` that holds `bytes` bytes of its struct: the first one from the base that long
fn level_end(info: &RecordInfo, bytes: u32) -> u32 {
    std::iter::successors(Some(info), |level| level.parent)
        .map(|level| level.size)
        .filter(|&size| size >= bytes)
        .min()
        .unwrap_or(info.size)
}

/// The IDs of the symbols of the body, those missing added with `create`. A `SymbolIdOf` field names a symbol of
/// `tables`.
fn find_or_create(request: &Request, table: &Type, create: bool, tables: &dyn SymbolTables) -> Response {
    let store = &table.store;
    let info = store.info();
    let records = match std::str::from_utf8(request.body()).ok().map(JsonRecords::parse) {
        Some(Ok(records)) => records,
        Some(Err(why)) => {
            let message = format!("the body is the JSON of a symbol, or an array of them: {why}");
            return error(StatusCode::BAD_REQUEST, &message);
        }
        None => return error(StatusCode::BAD_REQUEST, "the body is the JSON of a symbol: not UTF-8"),
    };
    // Every symbol is read before any is added
    let size = store.slot_size();
    let mut buffer = vec![0u64; size / 8 * records.len()];
    let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
    for (i, symbol) in bytes.chunks_exact_mut(size).enumerate() {
        info.init_record(symbol, store.max_dims());
        if let Err(why) = records.read(i, info, symbol, Some(tables)) {
            let message = if records.is_array() { format!("[{i}] {why}") } else { why.to_string() };
            return error(StatusCode::BAD_REQUEST, &message);
        }
    }
    // The levels that each one sets: those of the fields it names
    let filled: Vec<u32> = (0..records.len()).map(|i| level_end(info, records.named_end(i, info))).collect();
    let symbols: Vec<&[u8]> = bytes.chunks_exact(size).collect();
    let mut ids: Vec<Option<SymbolId>> = symbols.iter().map(|symbol| store.find_record(symbol)).collect();
    let mut created = vec![false; ids.len()];
    if create {
        // The new symbols by hash: one given twice is added once
        let mut missing: HashMap<u64, Vec<usize>> = HashMap::new();
        let key = info.key.expect("a symbol type has a key");
        let mut count = 0;
        for (i, symbol) in symbols.iter().enumerate().filter(|(i, _)| ids[*i].is_none()) {
            let same = missing.entry(key.hash(symbol)).or_default();
            if !same.iter().any(|&other| key.equal(symbols[other], symbol)) {
                same.push(i);
                count += 1;
            }
        }
        // Other threads may add symbols meanwhile: then the last ones may find no room
        let room = store.capacity() - store.len();
        if count > room {
            let message = format!("the symbol table {} has room for {room} symbols, not {count}", table.name);
            return error(StatusCode::INSUFFICIENT_STORAGE, &message);
        }
        let mut key = Vec::new();
        for i in 0..ids.len() {
            if ids[i].is_some() {
                continue;
            }
            let before = store.len();
            let Ok(id) = store.intern_received(info.size, filled[i], symbols[i], &mut key) else {
                return error(
                    StatusCode::INSUFFICIENT_STORAGE,
                    &format!("the symbol table {} is full", table.name),
                );
            };
            ids[i] = Some(id);
            created[i] = id.0 >= before;
            if created[i] {
                let user = request.principal().map_or("a request", |user| user.name.as_str());
                let name = symbol_name(info, store.get(id).expect("added").bytes());
                tracing::info!("{user} added the symbol {name} to {}, ID {}", table.name, id.0);
            }
        }
    }
    if !records.is_array() && ids[0].is_none() {
        return error(StatusCode::NOT_FOUND, &format!("no such symbol in {}", table.name));
    }
    let mut body = String::from(if records.is_array() { "[" } else { "" });
    for (i, id) in ids.iter().enumerate() {
        body.push_str(if i == 0 { "{\"id\":" } else { ",{\"id\":" });
        match id {
            Some(id) => {
                let _ = write!(body, "{}", id.0);
            }
            None => body.push_str("null"),
        }
        body.push_str(match (create, created[i]) {
            (false, _) => "}",
            (true, true) => ",\"created\":true}",
            (true, false) => ",\"created\":false}",
        });
    }
    body.push_str(if records.is_array() { "]\n" } else { "\n" });
    json(StatusCode::OK, body)
}
