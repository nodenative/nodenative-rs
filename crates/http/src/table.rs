//! The HTTP plugin of the engine's tables: Table, which answers only the queries of its config

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use http::StatusCode;
use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::table::{Cell, Table};
use nodenative_core::text::write_json_string;
use nodenative_engine::{NodeResult, Queries};

use crate::json::{entry, error, one_or_many, path_value, query_value};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Response, json};
use crate::routes::Routes;

/// The answer of a key without rows
const NO_ROWS: &[u8] = b"[]\n";

/// The tables of the engine over HTTP: the rows of the queries of its config, of its tables of reference data or of
/// SQL. A request names a query, and gives its parameters; it never gives SQL.
///
/// ```yaml
/// - type: Table
///   path: /ref
///   queries:
///     venues: venues                                             # every row of the table venues
///     venue: { table: venues, key: [code], columns: [code, name] }  # the rows whose key columns have the values
///                                                                # of the request: GET /ref/venue?code=XNYS
///     fees: { sql: "SELECT * FROM fees WHERE venue = $1 AND tier >= $2", params: [venue, tier] }   # DuckDB
/// ```
///
/// `GET {path}/{name}` answers a JSON array of objects, a key for each column. The answers of a table are made at the
/// start, so a request costs a lookup. A query of SQL runs at each request, on a thread of tokio's blocking pool, one
/// at a time ([`Queries`]): the parameters of the request, in the order of `params`, are the values of `$1`, `$2`...,
/// values and never SQL. 400 without a parameter, or for a value the query refuses; 404 for a name that isn't in
/// `queries`.
pub struct TablePlugin {
    queries: HashMap<String, Query>,
}

/// A query of the config
struct Query {
    /// The parameters of a request: the names of the key columns, or those of the values of `$1`, `$2`...
    params: Vec<String>,
    answers: Answers,
}

/// What a query answers
enum Answers {
    /// The rows of a table, made at the start: the answer of each key, by the texts of its columns
    Table(HashMap<Vec<String>, Bytes>),
    /// A query of SQL, which runs at each request
    Sql(Arc<Sql>),
}

/// A query of SQL of the config
struct Sql {
    sql: String,
    /// The folder of the config: the relative paths of the files that the query reads are relative to it
    dir: PathBuf,
    queries: Queries,
}

/// What a request asks: an answer now, or a query of SQL to run with the values of its parameters
enum Asked {
    Now(Response),
    Sql(Arc<Sql>, Vec<String>),
}

/// The error of a query of SQL when the registry has no database
const NO_DATABASE: &str = "sql needs DuckDB: a registry with its database, from nodenative::duckdb::add_to() or \
                           Registry::collect() with the feature duckdb of nodenative";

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
                    sql_query(ctx, value)?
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
            let asked = self.ask(&path_value(&request, "name"), request.query());
            async move {
                match asked {
                    Asked::Now(response) => response,
                    Asked::Sql(sql, values) => sql.answer(values).await,
                }
            }
        })?;
        Ok(())
    }
}

impl TablePlugin {
    /// What the request of a query asks, with the query of its URI (`code=XNYS`)
    fn ask(&self, name: &str, request: Option<&str>) -> Asked {
        let Some(query) = self.queries.get(name) else {
            return Asked::Now(error(StatusCode::NOT_FOUND, &format!("no query {name} here")));
        };
        let mut values = Vec::with_capacity(query.params.len());
        for param in &query.params {
            let Some(value) = query_value(request, param) else {
                let why = format!("the query {name} needs the parameter {param}");
                return Asked::Now(error(StatusCode::BAD_REQUEST, &why));
            };
            values.push(value);
        }
        match &query.answers {
            Answers::Table(answers) => {
                let rows = answers.get(&values).cloned().unwrap_or(Bytes::from_static(NO_ROWS));
                Asked::Now(json(StatusCode::OK, rows))
            }
            Answers::Sql(sql) => Asked::Sql(sql.clone(), values),
        }
    }
}

impl Sql {
    /// Its rows for the values of its parameters, from a thread of the blocking pool: 400 with the error of the
    /// database
    async fn answer(self: Arc<Self>, values: Vec<String>) -> Response {
        match tokio::task::spawn_blocking(move || self.run(&values)).await {
            Ok(Ok(rows)) => json(StatusCode::OK, rows),
            Ok(Err(why)) => error(StatusCode::BAD_REQUEST, &why),
            Err(failed) => error(StatusCode::INTERNAL_SERVER_ERROR, &format!("the query failed: {failed}")),
        }
    }

    /// The JSON of its rows, or the error of the database
    fn run(&self, values: &[String]) -> Result<String, String> {
        let params: Vec<&str> = values.iter().map(String::as_str).collect();
        let table = self.queries.query(&self.sql, &self.dir, &params).map_err(|e| e.to_string())?;
        let columns: Vec<usize> = (0..table.columns().len()).collect();
        let mut rows = String::from("[");
        for row in 0..table.len() {
            if row > 0 {
                rows.push(',');
            }
            write_row(&mut rows, &table, row, &columns);
        }
        rows.push_str("]\n");
        Ok(rows)
    }
}

/// A query of SQL: `{sql, params}`, `params` one name or a list
fn sql_query(ctx: &mut PluginContext<'_, '_>, value: &Value) -> NodeResult<Query> {
    let sql = value.get("sql").expect("there");
    if !ctx.node().registry().has_table_database() {
        return Err(sql.error(NO_DATABASE).into());
    }
    let params = match value.get("params") {
        Some(list) => one_or_many(list).iter().map(Value::to::<String>).collect::<Result<_, _>>()?,
        None => Vec::new(),
    };
    let file = sql.location.as_ref().map(|location| Path::new(&*location.file));
    let dir = file.and_then(Path::parent).unwrap_or(Path::new("")).to_owned();
    let sql = Sql { sql: sql.to()?, dir, queries: ctx.node().queries() };
    Ok(Query { params, answers: Answers::Sql(Arc::new(sql)) })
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
        answers: Answers::Table(
            answers.into_iter().map(|(key, answer)| (key, Bytes::from(answer + "]\n"))).collect(),
        ),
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
