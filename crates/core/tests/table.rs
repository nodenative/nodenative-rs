//! Tables: cells, types, conversions, the builder and the csv and json formats

use nodenative_core::table::{
    Cell, ColumnType, RowBuilder, Table, TableBuilder, TableError, check_delimiter, parse_csv,
    parse_json_rows,
};

fn types(table: &Table) -> Vec<(&str, ColumnType)> {
    table.columns().iter().map(|column| (column.name(), column.column_type())).collect()
}

fn texts(table: &Table) -> Vec<Vec<String>> {
    (0..table.len()).map(|row| (0..table.columns().len()).map(|c| table.to_text(row, c)).collect()).collect()
}

fn csv(text: &str) -> Result<Table, TableError> {
    parse_csv("t", text, b',', "t.csv")
}

fn error(result: Result<Table, TableError>) -> String {
    result.expect_err("an error").to_string()
}

#[test]
fn column_types_have_names() {
    for column_type in ColumnType::ALL {
        assert_eq!(ColumnType::parse(column_type.name()), Some(column_type));
        assert_eq!(column_type.to_string(), column_type.name());
    }
    let names: Vec<_> = ColumnType::ALL.iter().map(|t| t.name()).collect();
    assert_eq!(names, ["bool", "int", "uint", "float", "string", "timestamp", "duration"]);
    assert_eq!(ColumnType::parse("Int"), None);
}

/// A table with a column of each type and two rows, the second null
fn every_type() -> Table {
    let mut table = Table::new("all");
    let cells = [
        Cell::Bool(true),
        Cell::Int(-5),
        Cell::UInt(u64::MAX),
        Cell::Float(0.1),
        Cell::Text("XNAS"),
        Cell::Timestamp(1_766_224_800_500_000_000),
        Cell::Duration(1_500_000_000),
    ];
    let row = table.add_row();
    table.add_row();
    for (column_type, cell) in ColumnType::ALL.into_iter().zip(cells) {
        let column = table.add_column(column_type.name(), column_type).unwrap();
        table.set(row, column, cell).unwrap();
    }
    table
}

#[test]
fn cells_of_each_type() {
    let table = every_type();
    assert_eq!((table.name(), table.len(), table.is_empty()), ("all", 2, false));
    assert_eq!(table.cell(0, 2), Cell::UInt(u64::MAX));
    assert_eq!(table.cell(0, 4), Cell::Text("XNAS"));
    assert_eq!(table.cell(0, 5), Cell::Timestamp(1_766_224_800_500_000_000));
    let expected = ["true", "-5", "18446744073709551615", "0.1", "XNAS", "2025-12-20T10:00:00.5Z", "1.5s"]
        .map(String::from);
    assert_eq!(texts(&table), [expected.to_vec(), vec![String::new(); 7]]);
    for column in 0..7 {
        assert!(!table.is_null(0, column));
        assert!(table.is_null(1, column));
        assert_eq!(table.cell(1, column), Cell::Null);
    }
    assert!(Table::new("none").is_empty());
}

#[test]
fn a_cell_is_set_in_the_type_of_its_column() {
    let mut table = every_type();
    let error = table.set(0, 1, Cell::Float(1.0)).unwrap_err();
    assert_eq!(error.to_string(), "table all: column int is int, not float");
    let error = table.set(0, 4, Cell::Int(1)).unwrap_err();
    assert_eq!(error.to_string(), "table all: column string is string, not int");
    let error = table.set(0, 0, Cell::Text("x")).unwrap_err();
    assert_eq!(error.to_string(), "table all: column bool is bool, not string");
    assert_eq!(table.cell(0, 1), Cell::Int(-5), "a refused cell is not changed");
    // Null in any type
    table.set(0, 1, Cell::Null).unwrap();
    table.set(0, 4, Cell::Null).unwrap();
    assert!(table.is_null(0, 1) && table.is_null(0, 4));
    table.set(1, 4, Cell::Text("XLON")).unwrap();
    assert_eq!(table.cell(1, 4), Cell::Text("XLON"));
}

#[test]
fn columns_and_rows_added_later() {
    let mut table = Table::new("t");
    let a = table.add_column("a", ColumnType::Int).unwrap();
    table.add_row();
    table.set(0, a, Cell::Int(1)).unwrap();
    // Null in the rows already there
    let b = table.add_column("b", ColumnType::String).unwrap();
    assert_eq!(table.cell(0, b), Cell::Null);
    assert_eq!(table.add_row(), 1);
    assert_eq!(table.cell(1, a), Cell::Null);
    assert_eq!(table.find("b"), Some(1));
    assert_eq!(table.find("c"), None);
    let error = table.add_column("a", ColumnType::Bool).unwrap_err();
    assert_eq!(error, TableError::TwoColumns { table: "t".into(), column: "a".into() });
    assert_eq!(error.to_string(), "table t has two columns a");
    table.set_name("u");
    assert_eq!(table.name(), "u");
}

#[test]
fn columns_are_renamed_all_at_once() {
    let mut table = every_type();
    table.rename(&[(0, "int".into()), (1, "bool".into())]).unwrap();
    assert_eq!(table.find("int"), Some(0));
    assert_eq!(table.find("bool"), Some(1));

    let error = table.rename(&[(0, "a".into()), (0, "b".into())]).unwrap_err();
    assert_eq!(error.to_string(), "table all: the column int is renamed twice");
    let error = table.rename(&[(0, "float".into())]).unwrap_err();
    assert_eq!(error.to_string(), "table all would have two columns float");
    let error = table.rename(&[(6, "x".into()), (5, "x".into())]).unwrap_err();
    assert_eq!(error.to_string(), "table all would have two columns x");
    assert_eq!(table.find("int"), Some(0), "a refused rename changes nothing");
    assert_eq!(table.find("x"), None);
}

/// One column of `from` with the cells, converted to `to`: the texts, or the error
fn convert(from: ColumnType, cells: &[Cell<'_>], to: ColumnType) -> Result<Vec<String>, String> {
    let mut table = Table::new("t");
    table.add_column("c", from).unwrap();
    for cell in cells {
        let row = table.add_row();
        table.set(row, 0, *cell).unwrap();
    }
    table.convert(0, to).map_err(|e| e.to_string())?;
    assert_eq!(table.columns()[0].column_type(), to);
    Ok((0..table.len()).map(|row| table.to_text(row, 0)).collect())
}

fn converted(from: ColumnType, cells: &[Cell<'_>], to: ColumnType) -> Vec<String> {
    convert(from, cells, to).unwrap()
}

#[test]
fn conversions() {
    use ColumnType::*;
    fn text<'a>(texts: &[&'a str]) -> Vec<Cell<'a>> {
        texts.iter().map(|t| Cell::Text(t)).collect()
    }
    assert_eq!(
        converted(String, &text(&["true", "1", "false", "0"]), Bool),
        ["true", "true", "false", "false"]
    );
    assert_eq!(converted(Int, &[Cell::Int(1), Cell::Int(0)], Bool), ["true", "false"]);
    assert_eq!(
        converted(String, &text(&["-9223372036854775808", "-0", "007"]), Int),
        ["-9223372036854775808", "0", "7"]
    );
    assert_eq!(
        // Powers of 2 by casts, not powi: Miri makes powi inexact on purpose
        converted(Float, &[Cell::Float(i64::MIN as f64), Cell::Float(3.0)], Int),
        ["-9223372036854775808", "3"]
    );
    assert_eq!(converted(String, &text(&["18446744073709551615"]), UInt), ["18446744073709551615"]);
    assert_eq!(
        converted(Float, &[Cell::Float(u64::MAX as f64 - 2048.0), Cell::Float(0.0)], UInt),
        ["18446744073709549568", "0"]
    );
    assert_eq!(converted(Int, &[Cell::Int(5)], UInt), ["5"]);
    assert_eq!(
        converted(String, &text(&["nan", "inf", "-inf", "1e5", "-0.25"]), Float),
        ["nan", "inf", "-inf", "1e+05", "-0.25"]
    );
    assert_eq!(converted(Int, &[Cell::Int(-3)], Float), ["-3"]);
    assert_eq!(converted(UInt, &[Cell::UInt(u64::MAX)], Float), ["18446744073709551616"]);
    assert_eq!(converted(Int, &[Cell::Int(1_500_000_000)], Duration), ["1.5s"]);
    assert_eq!(converted(Int, &[Cell::Int(0)], Timestamp), ["1970-01-01T00:00:00Z"]);
    assert_eq!(converted(String, &text(&["2025-12-20 10:00"]), Timestamp), ["2025-12-20T10:00:00Z"]);
    assert_eq!(converted(String, &text(&["100ms"]), Duration), ["100ms"]);
    assert_eq!(converted(Float, &[Cell::Float(0.1), Cell::Float(1e21)], String), ["0.1", "1e+21"]);
    assert_eq!(converted(Duration, &[Cell::Duration(60_000_000_000)], String), ["1m"]);
    // To its own type, nothing changes
    assert_eq!(converted(Int, &[Cell::Int(7)], Int), ["7"]);
    assert_eq!(converted(Timestamp, &[Cell::Timestamp(0)], Timestamp), ["1970-01-01T00:00:00Z"]);
    assert_eq!(converted(Duration, &[Cell::Duration(1)], Duration), ["1ns"]);
    // A null stays null
    assert_eq!(converted(String, &[Cell::Null, Cell::Text("x")], String), ["", "x"]);
    assert_eq!(converted(String, &[Cell::Null, Cell::Text("2")], Int), ["", "2"]);
}

#[test]
fn cells_that_dont_convert() {
    use ColumnType::*;
    let fails = |from, cell, to, text: &str| {
        let message = convert(from, &[Cell::Null, cell], to).unwrap_err();
        assert_eq!(
            message,
            format!("table t, row 2, column c: {text} doesn't convert to {to}"),
            "{from} to {to}"
        );
    };
    fails(String, Cell::Text("yes"), Bool, "yes");
    fails(Int, Cell::Int(2), Bool, "2");
    fails(Bool, Cell::Bool(true), Int, "true");
    fails(String, Cell::Text("+5"), Int, "+5");
    fails(String, Cell::Text(""), Int, "");
    fails(String, Cell::Text("9223372036854775808"), Int, "9223372036854775808");
    fails(UInt, Cell::UInt(u64::MAX), Int, "18446744073709551615");
    fails(Float, Cell::Float(1.5), Int, "1.5");
    fails(Float, Cell::Float(-(i64::MIN as f64)), Int, "9223372036854775808");
    fails(Float, Cell::Float(f64::NAN), Int, "nan");
    fails(String, Cell::Text("1.0"), Int, "1.0");
    fails(String, Cell::Text("-1"), UInt, "-1");
    fails(String, Cell::Text("+1"), UInt, "+1");
    fails(Float, Cell::Float(-1.0), UInt, "-1");
    fails(Float, Cell::Float(1.8446744073709552e19), UInt, "18446744073709551616");
    fails(Float, Cell::Float(0.5), UInt, "0.5");
    fails(String, Cell::Text("1e999"), Float, "1e999");
    fails(String, Cell::Text(".5"), Float, ".5");
    fails(String, Cell::Text("NaN"), Float, "NaN");
    fails(Bool, Cell::Bool(true), Float, "true");
    fails(Float, Cell::Float(1.0), Timestamp, "1");
    fails(UInt, Cell::UInt(1), Duration, "1");
    fails(Duration, Cell::Duration(1), Timestamp, "1ns");
    fails(Timestamp, Cell::Timestamp(0), Duration, "1970-01-01T00:00:00Z");
    fails(String, Cell::Text("soon"), Timestamp, "soon");
    fails(String, Cell::Text("5"), Duration, "5");
    // The column is not changed
    let mut table = Table::new("t");
    table.add_column("c", String).unwrap();
    table.add_row();
    table.set(0, 0, Cell::Text("x")).unwrap();
    table.convert(0, Int).unwrap_err();
    assert_eq!(table.cell(0, 0), Cell::Text("x"));
    assert_eq!(table.columns()[0].column_type(), String);
}

/// Sets a cell of a row
type Set<'a> = &'a dyn Fn(&mut RowBuilder<'_>, usize);

/// One column of the cells a closure sets, one row each
fn built(set: &[Set<'_>]) -> Table {
    let mut builder = TableBuilder::new("b");
    let column = builder.column("c");
    for set in set {
        set(&mut builder.add_row(), column);
    }
    builder.finish()
}

#[test]
fn a_column_takes_the_type_of_its_values() {
    use ColumnType::*;
    let case = |set: &[Set<'_>]| {
        let table = built(set);
        (
            table.columns()[0].column_type(),
            texts(&table).into_iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        )
    };
    let int = |v: i64| move |row: &mut RowBuilder<'_>, c| row.set_int(c, v);
    let uint = |v: u64| move |row: &mut RowBuilder<'_>, c| row.set_uint(c, v);
    let float = |v: f64| move |row: &mut RowBuilder<'_>, c| row.set_float(c, v);
    let boolean = |v: bool| move |row: &mut RowBuilder<'_>, c| row.set_bool(c, v);
    let text = |v: &'static str| move |row: &mut RowBuilder<'_>, c| row.set_text(c, v);
    let csv = |v: &'static str| move |row: &mut RowBuilder<'_>, c| row.set_csv(c, v);
    let null = |_: &mut RowBuilder<'_>, _| {};

    assert_eq!(case(&[&int(1), &null, &int(-2)]), (Int, vec!["1".into(), "".into(), "-2".into()]));
    assert_eq!(case(&[&uint(5)]), (Int, vec!["5".into()]), "up to i64::MAX an int");
    assert_eq!(case(&[&uint(u64::MAX), &int(1)]), (UInt, vec!["18446744073709551615".into(), "1".into()]));
    assert_eq!(case(&[&uint(u64::MAX), &int(-1)]), (Float, vec!["18446744073709551616".into(), "-1".into()]));
    assert_eq!(case(&[&uint(u64::MAX), &int(0)]), (UInt, vec!["18446744073709551615".into(), "0".into()]));
    assert_eq!(case(&[&int(1), &float(0.5)]), (Float, vec!["1".into(), "0.5".into()]));
    assert_eq!(
        case(&[&uint(u64::MAX), &float(0.5)]),
        (Float, vec!["18446744073709551616".into(), "0.5".into()])
    );
    assert_eq!(case(&[&boolean(true), &null]), (Bool, vec!["true".into(), "".into()]));
    assert_eq!(
        case(&[&boolean(false), &int(1), &uint(u64::MAX), &float(0.1)]),
        (String, vec!["false".into(), "1".into(), "18446744073709551615".into(), "0.1".into()])
    );
    assert_eq!(case(&[&boolean(true), &text("x")]), (String, vec!["true".into(), "x".into()]));
    assert_eq!(
        case(&[&boolean(true), &uint(u64::MAX)]),
        (String, vec!["true".into(), "18446744073709551615".into()])
    );
    assert_eq!(case(&[&boolean(true), &float(0.5)]), (String, vec!["true".into(), "0.5".into()]));
    assert_eq!(
        case(&[&csv("1.50"), &text("x")]),
        (String, vec!["1.50".into(), "x".into()]),
        "a float keeps its text"
    );
    assert_eq!(case(&[&null, &null]), (Int, vec!["".into(), "".into()]));
    assert_eq!(case(&[]), (Int, vec![]));
    // The last value set counts
    assert_eq!(
        case(&[&|row: &mut _, c| {
            text("x")(row, c);
            int(3)(row, c)
        }]),
        (Int, vec!["3".into()])
    );
}

#[test]
fn csv_texts_take_types() {
    use ColumnType::*;
    let one = |text: &'static str| {
        let table = built(&[&move |row: &mut RowBuilder<'_>, c| row.set_csv(c, text)]);
        (table.columns()[0].column_type(), format!("{:?}", table.cell(0, 0)))
    };
    assert_eq!(one("true"), (Bool, "Bool(true)".into()));
    assert_eq!(one("false"), (Bool, "Bool(false)".into()));
    assert_eq!(one("True"), (String, "Text(\"True\")".into()));
    assert_eq!(one("-0"), (Int, "Int(0)".into()));
    assert_eq!(one("9223372036854775807"), (Int, "Int(9223372036854775807)".into()));
    assert_eq!(one("18446744073709551615"), (UInt, "UInt(18446744073709551615)".into()));
    assert_eq!(one("-9223372036854775809"), (Float, "Float(-9.223372036854776e18)".into()));
    assert_eq!(one("18446744073709551616"), (Float, "Float(1.8446744073709552e19)".into()));
    assert_eq!(one("1e5"), (Float, "Float(100000.0)".into()));
    assert_eq!(one("2.5E-1"), (Float, "Float(0.25)".into()));
    assert_eq!(one("1e999"), (String, "Text(\"1e999\")".into()));
    assert_eq!(one("007"), (String, "Text(\"007\")".into()));
    assert_eq!(one("+5"), (String, "Text(\"+5\")".into()));
    assert_eq!(one("1."), (String, "Text(\"1.\")".into()));
    assert_eq!(one("1e"), (String, "Text(\"1e\")".into()));
    assert_eq!(one(" 1"), (String, "Text(\" 1\")".into()));
    assert_eq!(one("nan"), (String, "Text(\"nan\")".into()));
    assert_eq!(one(""), (Int, "Null".into()));
}

#[test]
fn json_values_stay_what_they_are() {
    let mut builder = TableBuilder::new("b");
    let mut row = builder.add_row();
    let (a, b) = (row.column("a"), row.column("b"));
    row.set_text(a, "1");
    row.set_float(b, 1.0);
    let table = builder.finish();
    assert_eq!(types(&table), [("a", ColumnType::String), ("b", ColumnType::Float)]);
    assert_eq!(table.cell(0, 0), Cell::Text("1"));
}

#[test]
#[should_panic(expected = "column 1 of b is not there")]
fn a_cell_of_a_column_the_builder_doesnt_have() {
    let mut builder = TableBuilder::new("b");
    builder.column("a");
    builder.add_row().set_int(1, 0);
}

#[test]
fn csv_cells() {
    let table =
        csv("\u{feff}mic,name,tick,open\r\nXNAS,\"Nasdaq, \"\"Inc\"\"\",0.01,true\r\n\r\nXLON,,1,false\n")
            .unwrap();
    assert_eq!(
        types(&table),
        [
            ("mic", ColumnType::String),
            ("name", ColumnType::String),
            ("tick", ColumnType::Float),
            ("open", ColumnType::Bool)
        ]
    );
    assert_eq!(texts(&table), [["XNAS", "Nasdaq, \"Inc\"", "0.01", "true"], ["XLON", "", "1", "false"]]);
    assert!(table.is_null(1, 1));
    // A quote inside a cell that doesn't start with one is text; a quoted cell may be empty, or have line breaks
    let table = csv("a,b\nx\"y,\"\"\n\"1\n2\",\"\"\"\"\n\"\"").unwrap_err().to_string();
    assert_eq!(table, "t.csv:5: 1 cell, the header has 2");
    let table = csv("a,b\nx\"y,\"\"\n\"1\n2\",\"\"\"\"").unwrap();
    assert_eq!(texts(&table), [["x\"y", ""], ["1\n2", "\""]]);
    // No line break at the end, other delimiter, a CR alone
    let table = parse_csv("t", "a;b\r1;2,5\r3;x", b';', "t.csv").unwrap();
    assert_eq!(texts(&table), [["1", "2,5"], ["3", "x"]]);
    // A line of one quoted empty cell is a row
    let table = csv("a\n\"\"\n\n1\n").unwrap();
    assert_eq!(texts(&table), [[""], ["1"]]);
    // Only a header
    let table = csv("a,b\n").unwrap();
    assert_eq!((table.len(), table.columns().len()), (0, 2));
}

#[test]
fn csv_errors() {
    assert_eq!(error(csv("")), "t.csv: no header");
    assert_eq!(error(csv("\n\r\n")), "t.csv: no header");
    assert_eq!(error(csv("\u{feff}")), "t.csv: no header");
    assert_eq!(error(csv("\na,,b\n")), "t.csv:2: a column without a name");
    assert_eq!(error(csv("a,b,a\n")), "t.csv:1: two columns a");
    assert_eq!(error(csv("a,b\n1,2\n1,2,3\n")), "t.csv:3: 3 cells, the header has 2");
    assert_eq!(error(csv("a,b\n1\n")), "t.csv:2: 1 cell, the header has 2");
    assert_eq!(
        error(csv("a,b\r\n1,2\r\n\r\n1\r\n")),
        "t.csv:4: 1 cell, the header has 2",
        "CR LF is one line break"
    );
    // The line where the record starts, also after line breaks in quotes
    assert_eq!(error(csv("a,b\n\"1\n\n2\",2\n\"3")), "t.csv:5: a quoted cell has no end quote");
    assert_eq!(error(csv("a,b\n\"1\n2\",2\n3")), "t.csv:4: 1 cell, the header has 2");
    // The line of the end quote
    assert_eq!(error(csv("a,b\n\"1\n2\"x,2\n")), "t.csv:3: text after the end quote of a cell");
    assert_eq!(error(csv("a,b\n\"1\" ,2\n")), "t.csv:2: text after the end quote of a cell");
    for delimiter in [b'"', b'\n', b'\r', 0xC2] {
        assert_eq!(parse_csv("t", "a", delimiter, "t.csv"), Err(TableError::Delimiter));
    }
}

#[test]
fn delimiters_of_a_config() {
    assert_eq!(check_delimiter(";"), Ok(b';'));
    assert_eq!(check_delimiter("\t"), Ok(b'\t'));
    for wrong in ["", ";;", "\"", "\n", "\r", "§"] {
        let error = check_delimiter(wrong).unwrap_err();
        assert_eq!(error.to_string(), "delimiter: one character, not a quote or a line break", "{wrong:?}");
    }
}

#[test]
fn json_rows() {
    let text = r#" [
        {"venue": "XNAS", "fee": {"maker": -0.2, "taker": 0.3}, "tiers": [1, 18446744073709551615], "open": true},
        {"venue": "XLON", "fee": null, "extra": "x", "tiers": [2]}
    ]"#;
    let table = parse_json_rows("fees", text, "fees.json").unwrap();
    assert_eq!(
        types(&table),
        [
            ("venue", ColumnType::String),
            ("fee.maker", ColumnType::Float),
            ("fee.taker", ColumnType::Float),
            ("tiers.0", ColumnType::Int),
            ("tiers.1", ColumnType::UInt),
            ("open", ColumnType::Bool),
            ("extra", ColumnType::String),
        ]
    );
    assert_eq!(
        texts(&table),
        [
            ["XNAS", "-0.2", "0.3", "1", "18446744073709551615", "true", ""],
            ["XLON", "", "", "2", "", "", "x"]
        ]
    );
    // JSON lines, with empty lines
    let table = parse_json_rows("t", "{\"a\": 1}\n \r\n{\"a\": \"7\", \"b\": 1.0}\n", "t.json").unwrap();
    assert_eq!(types(&table), [("a", ColumnType::String), ("b", ColumnType::Float)]);
    assert_eq!(texts(&table), [["1", ""], ["7", "1"]]);
    assert_eq!(parse_json_rows("t", "", "t.json").unwrap().len(), 0);
    assert_eq!(parse_json_rows("t", "[]", "t.json").unwrap().len(), 0);
}

#[test]
fn json_errors() {
    let json = |text| error(parse_json_rows("t", text, "t.json"));
    assert_eq!(json("[{\"a\": 1}, 2]"), "t.json: a row is an object");
    assert_eq!(json("[{\"a\": 1},]"), "t.json: wrong JSON at 10: expected a value");
    assert_eq!(json("{\"a\": 1}\n\n[1]"), "t.json:3: a row is an object");
    assert_eq!(json("{\"a\": 1}\n{\"a\" 2}"), "t.json:2: wrong JSON at 5: expected : after the name");
}
