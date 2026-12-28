//! The HTTP plugin of the engine's tables of reference data: Table, which answers only the queries of its config

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use http::StatusCode;
use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::table::{Cell, Table};
use nodenative_core::text::write_json_string;
use nodenative_engine::NodeResult;

use crate::json::{entry, error, one_or_many, path_value, query_value};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::json;
use crate::routes::Routes;

/// The answer of a key without rows
const NO_ROWS: &[u8] = b"[]\n";

/// The tables of reference data of the engine over HTTP: the rows of the queries of its config. A request names a
/// query, and gives the values of its key; it never gives the query.
///
/// ```yaml
/// - type: Table
///   path: /ref
///   queries:
///     venues: venues                                             # every row of the table venues
///     venue: { table: venues, key: [code], columns: [code, name] }  # the rows whose key columns have the values
///                                                                # of the request: GET /ref/venue?code=XNYS
/// ```
///
/// `GET {path}/{name}` answers a JSON array of objects, a key for each column. The answers are made at the start, so
/// a request costs a lookup. 400 without a parameter of the key, 404 for a name that isn't in `queries`. The
/// `{sql, params}` of the C++ version, a query of DuckDB, is not there yet.
pub struct TablePlugin {
    queries: HashMap<String, Query>,
}

/// A query of the config
struct Query {
    /// The parameters of a request: the names of the key columns
    params: Vec<String>,
    /// The answer of each key: the texts of its columns
    answers: HashMap<Vec<String>, Bytes>,
}

impl fmt::Debug for TablePlugin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<&str> = self.queries.keys().map(String::as_str).collect();
        names.sort_unstable();
        f.debug_struct("TablePlugin").field("queries", &names).finish()
    }
}

impl HttpPlugin for TablePlugin {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = entry(ctx, "Table", &["queries"])?;
        let Some(queries) = entry.get("queries") else { return Err(no_queries(&entry).into()) };
        let entries = match &queries.kind {
            Kind::Map(entries) if !entries.is_empty() => entries,
            _ => return Err(no_queries(queries).into()),
        };
        let mut result = HashMap::new();
        for entry in entries {
            let value = &entry.value;
            let query = match &value.kind {
                Kind::String(_) => prepare(ctx, value, None, None)?,
                Kind::Map(_) if value.get("table").is_some() => {
                    only_keys(value, &["table", "key", "columns"], "a query of a table")?;
                    let table = value.get("table").expect("there");
                    prepare(ctx, table, value.get("key"), value.get("columns"))?
                }
                Kind::Map(_) if value.get("sql").is_some() => {
                    only_keys(value, &["sql", "params"], "a query of SQL")?;
                    let sql = value.get("sql").expect("there");
                    return Err(sql.error("sql is not there yet: it needs DuckDB").into());
                }
                _ => {
                    return Err(value
                        .error("a query is a table, {table, key, columns} or {sql, params}")
                        .into());
                }
            };
            result.insert(entry.key.clone(), query);
        }
        Ok(Self { queries: result })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/:name", move |request| {
            let name = path_value(&request, "name");
            let response = match self.queries.get(&name) {
                None => error(StatusCode::NOT_FOUND, &format!("no query {name} here")),
                Some(query) => {
                    let values: Result<Vec<String>, &str> = query
                        .params
                        .iter()
                        .map(|param| query_value(request.query(), param).ok_or(param.as_str()))
                        .collect();
                    match values {
                        Ok(values) => json(
                            StatusCode::OK,
                            query.answers.get(&values).cloned().unwrap_or(Bytes::from_static(NO_ROWS)),
                        ),
                        Err(param) => error(
                            StatusCode::BAD_REQUEST,
                            &format!("the query {name} needs the parameter {param}"),
                        ),
                    }
                }
            };
            async move { response }
        })?;
        Ok(())
    }
}

/// The error of an entry without queries
fn no_queries(at: &Value) -> ConfigError {
    at.error("Table needs queries: a map of names to a table, {table, key, columns} or {sql, params}")
}

/// Refuses the keys of a map that are not `keys`
fn only_keys(map: &Value, keys: &[&str], what: &str) -> NodeResult {
    if let Kind::Map(entries) = &map.kind
        && let Some(unknown) = entries.iter().find(|entry| !keys.contains(&entry.key.as_str()))
    {
        let message = format!("unknown key {} in {what}: {}", unknown.key, keys.join(", "));
        return Err(unknown.value.error(message).into());
    }
    Ok(())
}

/// The answer of each key of a query of the table `name`: the rows of `columns` (all by default)
fn prepare(
    ctx: &mut PluginContext<'_, '_>,
    name: &Value,
    key: Option<&Value>,
    columns: Option<&Value>,
) -> NodeResult<Query> {
    let table_name: String = name.to()?;
    let table = ctx
        .node()
        .table(&table_name)
        .map_err(|_| name.error(format!("no table {table_name}: add it to tables")))?;
    let columns_of = |list: Option<&Value>| -> NodeResult<Vec<(String, usize)>> {
        let Some(list) = list else { return Ok(Vec::new()) };
        one_or_many(list)
            .iter()
            .map(|value| {
                let column: String = value.to()?;
                match table.find(&column) {
                    Some(index) => Ok((column, index)),
                    None => Err(value.error(format!("the table {table_name} has no column {column}")).into()),
                }
            })
            .collect()
    };
    let keys = columns_of(key)?;
    let columns: Vec<usize> = match columns {
        Some(_) => columns_of(columns)?.into_iter().map(|(_, index)| index).collect(),
        None => (0..table.columns().len()).collect(),
    };
    let mut answers: HashMap<Vec<String>, String> = HashMap::new();
    for row in 0..table.len() {
        let key = keys.iter().map(|&(_, column)| table.to_text(row, column)).collect();
        let answer = answers.entry(key).or_default();
        answer.push(if answer.is_empty() { '[' } else { ',' });
        write_row(answer, &table, row, &columns);
    }
    Ok(Query {
        params: keys.into_iter().map(|(name, _)| name).collect(),
        answers: answers.into_iter().map(|(key, answer)| (key, Bytes::from(answer + "]\n"))).collect(),
    })
}

/// A row as a JSON object, a key for each of `columns`: numbers and booleans as they are, a float that is not finite
/// as null, texts, timestamps and durations as strings
fn write_row(out: &mut String, table: &Table, row: usize, columns: &[usize]) {
    out.push('{');
    for (i, &column) in columns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write_json_string(out, table.columns()[column].name());
        out.push(':');
        match table.cell(row, column) {
            Cell::Null => out.push_str("null"),
            Cell::Float(value) if !value.is_finite() => out.push_str("null"),
            Cell::Bool(_) | Cell::Int(_) | Cell::UInt(_) | Cell::Float(_) => {
                out.push_str(&table.to_text(row, column))
            }
            Cell::Text(_) | Cell::Timestamp(_) | Cell::Duration(_) => {
                write_json_string(out, &table.to_text(row, column))
            }
        }
    }
    out.push('}');
}
