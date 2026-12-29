//! Tables into DuckDB and back, as the C++ tests of DuckDb_test.cpp, and the errors

use std::path::{Path, PathBuf};

use nodenative_core::table::{Cell, ColumnType, Table, parse_csv};
use nodenative_core::text::{parse_duration, parse_timestamp};
use nodenative_duckdb::{Database, DuckError};

/// `name:type` of each column
fn types_of(table: &Table) -> String {
    let types = table.columns().iter().map(|column| format!("{}:{}", column.name(), column.column_type()));
    types.collect::<Vec<_>>().join(" ")
}

/// The texts of a row, `null` for a null cell
fn row_of(table: &Table, row: usize) -> String {
    let cells = (0..table.columns().len()).map(|column| {
        if table.is_null(row, column) { "null".to_owned() } else { table.to_text(row, column) }
    });
    cells.collect::<Vec<_>>().join("|")
}

fn query(database: &mut Database, sql: &str) -> Result<Table, DuckError> {
    database.query(sql, Path::new(""), &[])
}

fn error(result: Result<Table, DuckError>) -> String {
    result.map(|table| types_of(&table)).unwrap_err().to_string()
}

/// A table of a column of each type
fn all_types(name: &str) -> Table {
    let mut table = Table::new(name);
    for (name, column_type) in ["b", "i", "u", "f", "s", "t", "d"].into_iter().zip(ColumnType::ALL) {
        table.add_column(name, column_type).unwrap();
    }
    table
}

/// A folder of its own, removed at the end
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("nodenative-duckdb-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn query_over_tables() {
    let mut database = Database::new().unwrap();
    database
        .add(&parse_csv("venues", "name,country\nXLON,GB\nXNYS,US\nXPAR,FR\n", b',', "venues.csv").unwrap())
        .unwrap();
    database.add(&parse_csv("fees", "venue,fee\nXLON,1.5\nXNYS,2\n", b',', "fees.csv").unwrap()).unwrap();
    let joined = query(
        &mut database,
        "SELECT v.name, v.country, f.fee FROM venues v LEFT JOIN fees f ON f.venue = v.name ORDER BY v.name",
    )
    .unwrap();
    assert_eq!((joined.name(), types_of(&joined).as_str()), ("", "name:string country:string fee:float"));
    assert_eq!(joined.len(), 3);
    assert_eq!(row_of(&joined, 0), "XLON|GB|1.5");
    assert_eq!(row_of(&joined, 1), "XNYS|US|2");
    assert_eq!(row_of(&joined, 2), "XPAR|FR|null");
    // A table added after a query is there too, and one of the same name replaces it
    database.add(&parse_csv("late", "a\n1\n", b',', "late.csv").unwrap()).unwrap();
    assert_eq!(row_of(&query(&mut database, "SELECT count(*) AS n FROM late").unwrap(), 0), "1");
    database.add(&parse_csv("late", "b,c\nx,2\ny,3\n", b',', "late.csv").unwrap()).unwrap();
    let late = query(&mut database, "SELECT * FROM late").unwrap();
    assert_eq!((types_of(&late).as_str(), late.len()), ("b:string c:int", 2));
    let none = error(query(&mut database, "SELECT * FROM none"));
    assert!(none.contains("Table with name none does not exist"), "{none}");
    // A table without columns is not added: DuckDB has none
    database.add(&Table::new("empty")).unwrap();
    assert!(
        error(query(&mut database, "SELECT * FROM empty")).contains("Table with name empty does not exist")
    );
    // A table without rows is
    let mut table = Table::new("no rows");
    table.add_column("a", ColumnType::Int).unwrap();
    database.add(&table).unwrap();
    assert_eq!(query(&mut database, "SELECT * FROM \"no rows\"").unwrap(), {
        table.set_name("");
        table
    });
    // An empty result has its columns
    let empty = query(&mut database, "SELECT name FROM venues WHERE name = 'none'").unwrap();
    assert_eq!((types_of(&empty).as_str(), empty.len()), ("name:string", 0));
}

/// Each type of column goes into DuckDB and back, and the types of DuckDB into a table
#[test]
fn types() {
    let mut database = Database::new().unwrap();
    let mut table = all_types("all");
    table.add_row();
    let text = "a \"quoted\" text that is longer than twelve bytes";
    let cells = [
        Cell::Bool(true),
        Cell::Int(-5),
        Cell::UInt(u64::MAX),
        Cell::Float(0.25),
        Cell::Text(text),
        Cell::Timestamp(parse_timestamp("2025-12-20T10:00:00.123456789Z").unwrap()),
        Cell::Duration(parse_duration("1.5s").unwrap()),
    ];
    for (column, cell) in cells.into_iter().enumerate() {
        table.set(0, column, cell).unwrap();
    }
    table.add_row(); // nulls
    database.add(&table).unwrap();
    let back = query(&mut database, "SELECT * FROM \"all\"").unwrap();
    assert_eq!(types_of(&back), "b:bool i:int u:uint f:float s:string t:timestamp d:duration");
    assert_eq!(
        row_of(&back, 0),
        format!("true|-5|18446744073709551615|0.25|{text}|2025-12-20T10:00:00.123456789Z|1.5s")
    );
    assert_eq!(row_of(&back, 1), "null|null|null|null|null|null|null");

    let duck = query(
        &mut database,
        "SELECT 1::TINYINT AS ti, 70000::UINTEGER AS ui, 12.34::DECIMAL(10, 2) AS dec, \
         12345678901234567890.5::DECIMAL(38, 1) AS big, 2::HUGEINT AS huge, \
         DATE '2025-12-20' AS day, TIME '10:00:01.5' AS clock, INTERVAL 2 DAY AS days, \
         TIMESTAMP '2025-12-20 10:00:00.5' AS us, 'x'::ENUM ('w', 'x') AS e, 1.5::FLOAT AS fl",
    )
    .unwrap();
    assert_eq!(
        types_of(&duck),
        "ti:int ui:int dec:float big:float huge:float day:timestamp clock:duration days:duration us:timestamp \
         e:string fl:float"
    );
    // A TIME is the duration since midnight; DECIMAL(38) a double
    assert_eq!(
        row_of(&duck, 0),
        "1|70000|12.34|12345678901234569216|2|2025-12-20T00:00:00Z|600.025m|2d|2025-12-20T10:00:00.5Z|x|1.5"
    );
    // Negative: HUGEINT (sum() of BIGINT), and DECIMAL of more than 18 digits, kept as a HUGEINT
    let negative = query(
        &mut database,
        "SELECT -1::HUGEINT AS one, sum(x) AS total, -12.34::DECIMAL(30, 2) AS dec, \
         (-170141183460469231731687303715884105728)::HUGEINT AS least, \
         -18446744073709551616::HUGEINT AS word FROM (VALUES (-3::BIGINT), (2)) v(x)",
    )
    .unwrap();
    assert_eq!(types_of(&negative), "one:float total:float dec:float least:float word:float");
    assert_eq!(row_of(&negative, 0), "-1|-1|-12.34|-1.7014118346046923e+38|-18446744073709551616");
    // The other widths of integers, UHUGEINT, the time zone and the units of TIMESTAMP
    let more = query(
        &mut database,
        "SELECT -2::SMALLINT AS si, -3::INTEGER AS i, 200::UTINYINT AS ut, 60000::USMALLINT AS us, \
         -4::BIGINT AS bi, 18446744073709551615::UBIGINT AS ub, 2.5::DOUBLE AS d, \
         340282366920938463463374607431768211455::UHUGEINT AS uh, -1.5::DECIMAL(4, 1) AS small, \
         -1234.5678::DECIMAL(9, 4) AS mid, -1234567.891::DECIMAL(18, 3) AS wide, \
         TIMESTAMPTZ '2025-12-20 10:00:00.25+00' AS tz, \
         TIMESTAMP_S '2025-12-20 10:00:01' AS s, TIMESTAMP_MS '2025-12-20 10:00:00.002' AS ms, \
         TIMESTAMP_NS '2025-12-20 10:00:00.000000003' AS ns, false AS no, 'é'::ENUM ('é') AS accent",
    )
    .unwrap();
    assert_eq!(
        types_of(&more),
        "si:int i:int ut:int us:int bi:int ub:uint d:float uh:float small:float mid:float wide:float tz:timestamp \
         s:timestamp ms:timestamp ns:timestamp no:bool accent:string"
    );
    assert_eq!(
        row_of(&more, 0),
        "-2|-3|200|60000|-4|18446744073709551615|2.5|3.402823669209385e+38|-1.5|-1234.5678|-1234567.891|\
         2025-12-20T10:00:00.25Z|2025-12-20T10:00:01Z|2025-12-20T10:00:00.002Z|2025-12-20T10:00:00.000000003Z|\
         false|é"
    );
    let list = error(query(&mut database, "SELECT [1, 2] AS l"));
    assert_eq!(
        list,
        "column l has a type that a table doesn't have (a list, a struct, a blob...): cast it, to VARCHAR for example"
    );
    assert_eq!(
        error(query(&mut database, "SELECT INTERVAL 1 MONTH AS m")),
        "column m, row 1: an interval of months has no fixed duration"
    );
    assert_eq!(
        error(query(&mut database, "SELECT 1 AS a, 2 AS a")),
        "two columns a in the result: rename one (AS)"
    );
}

/// The texts, names and durations that DuckDB keeps otherwise
#[test]
fn texts_and_durations() {
    let mut database = Database::new().unwrap();
    let mut table = Table::new("odd \"name\"");
    table.add_column("a 'b' \"c\"", ColumnType::String).unwrap();
    table.add_column("d", ColumnType::Duration).unwrap();
    // Short texts are inside DuckDB's strings (12 bytes at most), longer ones outside; durations lose their
    // nanoseconds below the microsecond, toward 0
    for (text, nanos) in
        [("", -1_999), ("twelve bytes", 1_999), ("thirteen byte", -86_400_000_000_123), ("é∑🎉", 0)]
    {
        let row = table.add_row();
        table.set(row, 0, Cell::Text(text)).unwrap();
        table.set(row, 1, Cell::Duration(nanos)).unwrap();
    }
    database.add(&table).unwrap();
    let back = query(
        &mut database,
        "SELECT \"a 'b' \"\"c\"\"\", d, length(\"a 'b' \"\"c\"\"\") AS n FROM \"odd \"\"name\"\"\"",
    )
    .unwrap();
    assert_eq!(types_of(&back), "a 'b' \"c\":string d:duration n:int");
    let rows: Vec<String> = (0..back.len()).map(|row| row_of(&back, row)).collect();
    assert_eq!(rows, ["|-1us|0", "twelve bytes|1us|12", "thirteen byte|-1d|13", "é∑🎉|0s|3"]);
    assert_eq!(back.cells::<i64>(1).unwrap(), [-1_000, 1_000, -86_400_000_000_000, 0]);
}

#[test]
fn chunks() {
    // More rows than a chunk of DuckDB (2048), nulls in all columns at other rows
    let mut database = Database::new().unwrap();
    let mut table = all_types("big");
    let rows = 5000;
    table.add_rows(rows);
    for row in 0..rows {
        let n = row as i64;
        let cells = [
            Cell::Bool(row % 2 == 0),
            Cell::Int(n * 1000 - 7),
            Cell::UInt(u64::MAX - row as u64),
            Cell::Float(n as f64 / 4.0),
            Cell::Text(&format!("text of the row {row}")),
            Cell::Timestamp(n * 1_000_000_001),
            Cell::Duration(n * 1000),
        ];
        for (column, cell) in cells.into_iter().enumerate() {
            if (row + column) % 7 != 0 {
                table.set(row, column, cell).unwrap();
            }
        }
    }
    database.add(&table).unwrap();
    let back = query(&mut database, "SELECT * FROM big").unwrap();
    assert_eq!(back.len(), rows);
    for row in 0..rows {
        assert_eq!(row_of(&back, row), row_of(&table, row), "row {row}");
    }
    for column in 0..7 {
        assert_eq!(back.null_count(column), table.null_count(column), "column {column}");
    }

    // The types that are converted, with nulls
    let types = query(
        &mut database,
        "SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE i::INTEGER END AS i32, \
         CASE WHEN i % 5 = 1 THEN NULL ELSE (i / 2)::FLOAT END AS fl, \
         CASE WHEN i % 5 = 2 THEN NULL ELSE (i / 100)::DECIMAL(10, 2) END AS dec, \
         CASE WHEN i % 5 = 3 THEN NULL ELSE 'a text of the row ' || i END AS s, \
         CASE WHEN i % 5 = 4 THEN NULL ELSE (DATE '2025-01-01' + i::INTEGER) END AS day, \
         CASE WHEN i % 5 = 0 THEN NULL ELSE TO_SECONDS(i) END AS secs, \
         CASE WHEN i % 5 = 1 THEN NULL ELSE TIMESTAMP '2025-01-01' + TO_SECONDS(i) END AS us, \
         CASE WHEN i % 5 = 2 THEN NULL ELSE i::HUGEINT END AS huge, \
         CASE WHEN i % 5 = 3 THEN NULL ELSE i % 2 = 0 END AS even, \
         CASE WHEN i % 5 = 4 THEN NULL ELSE i END AS big \
         FROM range(5000) t(i) ORDER BY i",
    )
    .unwrap();
    assert_eq!(types.len(), 5000);
    assert_eq!(
        types_of(&types),
        "i32:int fl:float dec:float s:string day:timestamp secs:duration us:timestamp huge:float even:bool big:int"
    );
    assert_eq!(
        row_of(&types, 0),
        "null|0|0|a text of the row 0|2025-01-01T00:00:00Z|null|2025-01-01T00:00:00Z|0|true|0"
    );
    assert_eq!(
        row_of(&types, 4097),
        "4097|2048.5|null|a text of the row 4097|2036-03-21T00:00:00Z|4097s|2025-01-01T01:08:17Z|null|false|4097"
    );
    assert_eq!(
        row_of(&types, 4098),
        "4098|2049|40.98|null|2036-03-22T00:00:00Z|68.3m|2025-01-01T01:08:18Z|4098|null|4098"
    );
    assert_eq!(
        row_of(&types, 4999),
        "4999|2499.5|49.99|a text of the row 4999|null|4999s|2025-01-01T01:23:19Z|4999|false|null"
    );
    for column in 0..10 {
        assert_eq!(types.null_count(column), 1000, "column {column}");
    }
    let months = error(query(
        &mut database,
        "SELECT CASE WHEN i = 3000 THEN INTERVAL 1 MONTH ELSE INTERVAL 1 DAY END AS m FROM range(5000) t(i) ORDER BY i",
    ));
    assert_eq!(months, "column m, row 3001: an interval of months has no fixed duration");
}

/// A CASE without ELSE leaves the memory of its null rows as it was: an interval of months there, where an earlier
/// query left one, must not fail the query. Their memory differs from run to run, hence the repeats.
#[test]
fn null_cells_are_not_read() {
    let mut database = Database::new().unwrap();
    for _ in 0..8 {
        let many = query(
            &mut database,
            "SELECT CASE WHEN i % 2 = 1 THEN INTERVAL (i) DAY END AS m FROM range(5000) t(i)",
        )
        .unwrap();
        assert_eq!((many.len(), many.null_count(0)), (5000, 2500));
        assert_eq!(many.to_text(4999, 0), "4999d");
        let few =
            query(&mut database, "SELECT CASE WHEN i >= 2 THEN INTERVAL 1 DAY END AS m FROM range(4) t(i)")
                .unwrap();
        assert!(few.is_null(0, 0) && few.is_null(1, 0));
        assert_eq!(few.to_text(3, 0), "1d");
    }
}

/// Timestamps and durations of more nanoseconds than an i64 holds
#[test]
fn too_far() {
    let mut database = Database::new().unwrap();
    for (sql, what) in [
        ("TIMESTAMP '2262-04-12'", "TIMESTAMP"),
        ("TIMESTAMP '1677-09-21'", "TIMESTAMP before 1677"),
        ("TIMESTAMP 'infinity'", "infinity"),
        ("TIMESTAMPTZ '3000-01-01 00:00:00+00'", "TIMESTAMP_TZ"),
        ("TIMESTAMP_S '3000-01-01'", "TIMESTAMP_S"),
        ("TIMESTAMP_MS '3000-01-01'", "TIMESTAMP_MS"),
        ("DATE '3000-01-01'", "DATE"),
        ("INTERVAL 106752 DAY", "days"),
        ("TO_MICROSECONDS(9223372036854776)", "microseconds"),
        ("INTERVAL 106751 DAY + TO_MICROSECONDS(86400000000)", "days and microseconds"),
    ] {
        let sql = format!("SELECT x FROM (VALUES (NULL), ({sql})) v(x)");
        assert_eq!(
            error(query(&mut database, &sql)),
            "column x, row 2: more nanoseconds than an i64 holds",
            "{what}"
        );
    }
    // The row counts the rows of the chunks before
    let later = error(query(
        &mut database,
        "SELECT CASE WHEN i = 3000 THEN DATE '3000-01-01' ELSE DATE '2000-01-01' END AS d FROM range(5000) t(i) \
         ORDER BY i",
    ));
    assert_eq!(later, "column d, row 3001: more nanoseconds than an i64 holds");
    // The last ones that fit
    let last = query(
        &mut database,
        "SELECT TIMESTAMP '2262-04-11 23:47:16.854775' AS t, TIMESTAMP '1677-09-21 00:12:43.145225' AS first, \
         DATE '2262-04-11' AS d, INTERVAL 106751 DAY AS i, TO_MICROSECONDS(9223372036854775) AS us",
    )
    .unwrap();
    assert_eq!(
        row_of(&last, 0),
        "2262-04-11T23:47:16.854775Z|1677-09-21T00:12:43.145225Z|2262-04-11T00:00:00Z|106751d|9223372036.854775s"
    );
}

/// The values of parameters are values, never SQL, cast to the types that the query gives them
#[test]
fn params() {
    let mut database = Database::new().unwrap();
    database.add(&parse_csv("venues", "name,lot\nXLON,100\nXNYS,1\n", b',', "venues.csv").unwrap()).unwrap();
    let dir = Path::new("");
    let found =
        database.query("SELECT name FROM venues WHERE lot >= $1::BIGINT ORDER BY name", dir, &["1"]).unwrap();
    assert_eq!(found.len(), 2);
    let found = database
        .query("SELECT name FROM venues WHERE name = $2 AND lot = $1", dir, &["100", "XLON"])
        .unwrap();
    assert_eq!((found.len(), found.to_text(0, 0)), (1, "XLON".to_owned()));
    let none = database.query("SELECT name FROM venues WHERE name = $1", dir, &["x' OR '1' = '1"]).unwrap();
    assert_eq!(none.len(), 0);
    assert_eq!(
        error(database.query("SELECT $1 AS a, $2 AS b", dir, &["x"])),
        "the query has 2 parameters, and 1 values are given"
    );
    assert_eq!(
        error(database.query("SELECT 1 AS a", dir, &["x"])),
        "the query has 0 parameters, and 1 values are given"
    );
    let cast = error(database.query("SELECT $1::INTEGER AS a", dir, &["x"]));
    assert!(cast.starts_with("Conversion Error: "), "{cast}");
    let parse = error(database.query("SELEC $1", dir, &["x"]));
    assert!(parse.starts_with("Parser Error: "), "{parse}");
    // Without values, a parameter is an error of DuckDB
    let unbound = error(query(&mut database, "SELECT $1 AS a"));
    assert!(unbound.contains("parameter"), "{unbound}");
}

/// The relative paths of a query are those of its folder: CSV, Parquet
#[test]
fn files() {
    let folder = Folder::new("files");
    std::fs::write(folder.0.join("venues.csv"), "name,country,lotSize\nXLON,GB,100\nXNYS,US,1\nXPAR,FR,10\n")
        .unwrap();
    let mut database = Database::new().unwrap();
    // The folder is that of the files read: a file written has the path of the process
    let ticks = folder.0.join("ticks.parquet");
    let copy = format!(
        "COPY (SELECT 'XLON' AS venue, 0.5 AS tick UNION ALL SELECT 'XNYS', 0.01) TO '{}'",
        ticks.display()
    );
    database.query(&copy, &folder.0, &[]).unwrap();
    assert!(ticks.exists());
    let listed = database
        .query(
            "SELECT v.name, v.lotSize, t.tick FROM read_csv('venues.csv') v JOIN 'ticks.parquet' t \
             ON t.venue = v.name ORDER BY v.name",
            &folder.0,
            &[],
        )
        .unwrap();
    assert_eq!(types_of(&listed), "name:string lotSize:int tick:float");
    assert_eq!((row_of(&listed, 0), row_of(&listed, 1)), ("XLON|100|0.5".into(), "XNYS|1|0.01".into()));
    // Each connection has its own folder
    let mut other = database.connect().unwrap();
    assert_eq!(other.query("SELECT * FROM read_csv('venues.csv')", &folder.0, &[]).unwrap().len(), 3);
    // Another folder, for the next query
    let missing = error(query(&mut database, "SELECT * FROM 'ticks.parquet'"));
    assert!(missing.contains("ticks.parquet"), "{missing}");
    // A folder with a quote
    let quoted = Folder::new("it's");
    std::fs::write(quoted.0.join("a.csv"), "a\n1\n").unwrap();
    assert_eq!(database.query("SELECT * FROM 'a.csv'", &quoted.0, &[]).unwrap().len(), 1);
}

#[test]
fn errors() {
    let mut database = Database::new().unwrap();
    let parse = error(query(&mut database, "SELEC 1"));
    assert!(parse.starts_with("Parser Error: "), "{parse}");
    assert_eq!(error(query(&mut database, "SELECT 1\0")), "the query has a NUL character");
    assert_eq!(
        error(database.query("SELECT 1", Path::new("a\0b"), &[])),
        "the folder a\0b has a NUL character"
    );
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let dir = Path::new(std::ffi::OsStr::from_bytes(b"a\xffb"));
        assert_eq!(error(database.query("SELECT 1", dir, &[])), "the folder a\u{fffd}b is not UTF-8");
    }

    let mut table = Table::new("a\0b");
    table.add_column("c", ColumnType::Int).unwrap();
    assert_eq!(database.add(&table).unwrap_err().to_string(), "the name of table a\0b has a NUL character");
    let mut table = Table::new("t");
    table.add_column("c\0d", ColumnType::Int).unwrap();
    assert_eq!(database.add(&table).unwrap_err().to_string(), "a column name of table t has a NUL character");
    // A view of the name: not replaced by a table
    query(&mut database, "CREATE VIEW v AS SELECT 1 AS a").unwrap();
    let mut table = Table::new("v");
    table.add_column("a", ColumnType::Int).unwrap();
    let view = database.add(&table).unwrap_err();
    assert!(matches!(&view, DuckError::Add { table, .. } if table == "v"), "{view:?}");
    assert!(view.to_string().starts_with("table v: Catalog Error: "), "{view}");
}

#[test]
fn a_database_moves_between_threads() {
    let mut database = Database::new().unwrap();
    database.add(&parse_csv("t", "a\n1\n2\n", b',', "t.csv").unwrap()).unwrap();
    let sum = std::thread::spawn(move || query(&mut database, "SELECT sum(a) AS s FROM t").unwrap())
        .join()
        .unwrap();
    assert_eq!(sum.to_text(0, 0), "3");
}

// A statement that fails in a transaction aborts it: the ROLLBACK that ends it needs no other statement first
#[test]
fn rollback_after_an_error() {
    let mut database = Database::new().unwrap();
    let mut run = |sql: &str| database.query(sql, Path::new(""), &[]).map(|table| table.len());
    run("CREATE TABLE t (x INTEGER)").unwrap();
    run("BEGIN").unwrap();
    run("INSERT INTO t VALUES (1)").unwrap();
    assert!(run("SELECT * FROM none").is_err());
    let aborted = run("SELECT * FROM t").unwrap_err().to_string();
    assert!(aborted.contains("Current transaction is aborted"), "{aborted}");
    run("ROLLBACK").unwrap();
    assert_eq!(run("SELECT * FROM t"), Ok(0));
}
