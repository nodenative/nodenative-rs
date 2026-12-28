//! `files` of the DuckDbPublisher: its tables rolled into files of Parquet, CSV or JSON, which other tools read without
//! the engine. See `doc/duckdb.md`.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::text::{format_duration, format_timestamp};

use crate::Database;
use crate::append::sql_quoted;

const EXAMPLE: &str =
    "files: {format, path, every, rows}, e.g. {path: 'data/{table}-{date}.parquet', every: 1h}";

/// `files`: where the tables roll, in what format, and when
pub(crate) struct Files {
    /// With `{table}`, `{date}` and `{time}`, relative to the folder of the config
    path: String,
    format: Format,
    /// A file at the end of each period of this length, counted from 1970 in UTC
    every: Option<Duration>,
    /// A file when a table has this many rows since its last; 0: never by rows
    rows: u64,
}

/// The format of the files, as COPY names it
#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Parquet,
    Csv,
    Json,
}

impl Format {
    fn name(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Json => "json",
        }
    }

    /// By `format`
    fn named(name: &str) -> Option<Self> {
        Some(match name {
            "parquet" => Self::Parquet,
            "csv" => Self::Csv,
            "json" => Self::Json,
            _ => return None,
        })
    }

    /// By the extension of a path: `.jsonl` and `.ndjson` are JSON too
    fn of(path: &Path) -> Option<Self> {
        let extension = path.extension()?.to_string_lossy();
        Self::named(&extension).or_else(|| ["jsonl", "ndjson"].contains(&&*extension).then_some(Self::Json))
    }
}

impl Files {
    /// Reads `files`, for a node of `tables` tables
    pub(crate) fn new(value: &Value, tables: usize) -> Result<Self, ConfigError> {
        let Kind::Map(map) = &value.kind else { return Err(value.error(EXAMPLE)) };
        for entry in map {
            if !["format", "path", "every", "rows"].contains(&entry.key.as_str()) {
                let why = format!("files: unknown key {} (format, path, every, rows)", entry.key);
                return Err(entry.value.error(why));
            }
        }
        let path_value = value.get("path").ok_or_else(|| value.error(EXAMPLE))?;
        let path = path_value.path()?.to_string_lossy().into_owned();
        let mut rest = path.as_str();
        while let Some(open) = rest.find('{') {
            let Some(close) = rest[open..].find('}') else {
                return Err(path_value.error("files: path: a { without }"));
            };
            let name = &rest[open + 1..open + close];
            if !["table", "date", "time"].contains(&name) {
                let why = format!("files: path: unknown {{{name}}}: {{table}}, {{date}} or {{time}}");
                return Err(path_value.error(why));
            }
            rest = &rest[open + close..];
        }
        if tables > 1 && !path.contains("{table}") {
            return Err(path_value.error("files: path: {table} in it, for the files of each table"));
        }
        let format = match value.get("format") {
            Some(format) => Format::named(&format.to::<String>()?)
                .ok_or_else(|| format.error("files: format: parquet, csv or json"))?,
            None => Format::of(Path::new(&path)).ok_or_else(|| {
                path_value.error("files: format: parquet, csv or json, or a path that ends with one")
            })?,
        };
        let every = match value.get("every") {
            Some(every) => {
                let parsed = match &every.kind {
                    Kind::String(text) => nodenative_config::duration::parse(text).ok(),
                    _ => None,
                };
                let every_error = || every.error("files: every: a duration, e.g. 1h");
                let every = parsed.filter(|every| !every.is_zero()).ok_or_else(every_error)?;
                i64::try_from(every.as_nanos()).map_err(|_| every_error())?;
                Some(every)
            }
            None => None,
        };
        let rows = match value.get("rows") {
            Some(rows) => match rows.to::<u64>() {
                Ok(count) if count > 0 => count,
                _ => return Err(rows.error("files: rows: 1 or more")),
            },
            None => 0,
        };
        Ok(Self { path, format, every, rows })
    }

    /// A file when a table has this many rows since its last; 0: never by rows
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// The start of a file whose first row comes now, in nanoseconds since 1970: that of the period with `every`
    pub(crate) fn start(&self) -> i64 {
        let now = now();
        match self.every {
            Some(every) => now - now.rem_euclid(every.as_nanos() as i64),
            None => now,
        }
    }

    /// The columns that COPY takes from a table, by their names and types (`DESCRIBE`): a duration goes into Parquet
    /// as its nanoseconds, since Parquet's INTERVAL has milliseconds, and none below 0
    pub(crate) fn columns(&self, present: &[(String, String)]) -> String {
        let column = |(name, sql): &(String, String)| {
            let name = sql_quoted(name, '"');
            if self.format == Format::Parquet && sql == "INTERVAL" {
                format!("epoch_ns({name}) AS {name}")
            } else {
                name
            }
        };
        present.iter().map(column).collect::<Vec<_>>().join(", ")
    }

    /// The path of the file of a table that starts at `start`: the first that is not taken, `-1`, `-2`... before
    /// its extension
    fn target(&self, table: &str, start: i64) -> PathBuf {
        let start = format_timestamp(start); // 2026-12-27T10:30:00Z, maybe with decimals
        let time = [&start[11..13], &start[14..16], &start[17..19]].concat();
        let path =
            self.path.replace("{table}", table).replace("{date}", &start[..10]).replace("{time}", &time);
        let named = PathBuf::from(&path);
        let mut target = named.clone();
        let (stem, extension) = (named.file_stem().unwrap_or_default(), named.extension());
        for n in 1.. {
            if !target.exists() {
                break;
            }
            let mut name = stem.to_os_string();
            name.push(format!("-{n}"));
            if let Some(extension) = extension {
                name.push(".");
                name.push(extension);
            }
            target = named.with_file_name(name);
        }
        target
    }

    /// Rolls a table into its file, in one transaction: COPY into `file.tmp`, DELETE its rows with `delete`, the
    /// rename, then the commit. Undone if a step fails: the rows stay in the table. Gives the path of the file.
    pub(crate) fn roll(
        &self,
        database: &mut Database,
        table: &str,
        quoted: &str,
        columns: &str,
        start: i64,
        delete: bool,
    ) -> Result<PathBuf, (PathBuf, String)> {
        let target = self.target(table, start);
        let temporary = PathBuf::from(format!("{}.tmp", target.display()));
        let mut begun = false;
        let mut steps = || -> Result<(), String> {
            if let Some(folder) = target.parent().filter(|folder| !folder.as_os_str().is_empty()) {
                std::fs::create_dir_all(folder).map_err(|e| format!("{}: {e}", folder.display()))?;
            }
            execute(database, "BEGIN")?;
            begun = true;
            let file = sql_quoted(&temporary.to_string_lossy(), '\'');
            let format = self.format.name();
            execute(database, &format!("COPY (SELECT {columns} FROM {quoted}) TO {file} (FORMAT {format})"))?;
            if delete {
                execute(database, &format!("DELETE FROM {quoted}"))?;
            }
            std::fs::rename(&temporary, &target).map_err(|e| format!("{}: {e}", target.display()))?;
            // If the commit failed now, the rows would be in the file and still in the table: in the next file too
            execute(database, "COMMIT")
        };
        let result = steps();
        if let Err(why) = result {
            if begun {
                let _ = execute(database, "ROLLBACK"); // a failed COMMIT ended it
            }
            let _ = std::fs::remove_file(&temporary);
            return Err((target, why));
        }
        Ok(target)
    }

    /// `parquet data/{table}.parquet every 1h, rows 1000`
    pub(crate) fn describe(&self) -> String {
        let mut text = format!("{} {}", self.format.name(), self.path);
        if let Some(every) = self.every {
            text += &format!(" every {}", format_duration(every.as_nanos() as i64));
        }
        if self.rows != 0 {
            text += &format!("{} rows {}", if self.every.is_some() { "," } else { "" }, self.rows);
        }
        text
    }
}

/// The clock of `every`: the end of the period, which the node checks 10 times a period, at most once a second and
/// at least once a millisecond
pub(crate) struct Clock {
    /// In nanoseconds since 1970
    next_roll: i64,
    next_tick: Instant,
    tick: Duration,
}

impl Clock {
    /// From now on, with `every`
    pub(crate) fn new(files: &Files) -> Option<Self> {
        let every = files.every?;
        let tick = (every / 10).clamp(Duration::from_millis(1), Duration::from_secs(1));
        Some(Self {
            next_roll: files.start() + every.as_nanos() as i64,
            next_tick: Instant::now() + tick,
            tick,
        })
    }

    /// Whether the period ended: the clock is read again at its ticks only. Then the next period starts.
    pub(crate) fn due(&mut self, files: &Files, now: Instant) -> bool {
        if now < self.next_tick {
            return false;
        }
        self.next_tick = now + self.tick;
        if self::now() < self.next_roll {
            return false;
        }
        self.next_roll = files.start() + files.every.map_or(0, |every| every.as_nanos() as i64);
        true
    }

    /// When the thread looks at the clock next
    pub(crate) fn next_tick(&self) -> Instant {
        self.next_tick
    }
}

/// Nanoseconds since 1970, in UTC
fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_nanos() as i64)
}

/// A statement of the node's connection, or the error of DuckDB
fn execute(database: &mut Database, sql: &str) -> Result<(), String> {
    database.execute(sql).map(drop).map_err(|e| e.to_string())
}
