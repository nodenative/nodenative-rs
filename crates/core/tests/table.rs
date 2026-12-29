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
fn rows_cleared() {
    let mut table = every_type();
    let filled = table.clone();
    table.clear_rows();
    assert_eq!((table.len(), types(&table)), (0, types(&filled)), "the columns stay");
    for column in 0..table.columns().len() {
        assert_eq!(table.validity(column), [0u64; 0], "{column}");
    }
    assert_eq!(table.cells::<str>(4).unwrap().len(), 0);
    // Filled again, it is the table it was
    assert_eq!(table.add_row(), 0);
    table.add_row();
    for (column, cell) in (0..filled.columns().len()).map(|column| (column, filled.cell(0, column))) {
        table.set(0, column, cell).unwrap();
    }
    assert_eq!(table, filled);
    assert_eq!(table.null_count(4), 1);
}

/// The cells of a column in the type it keeps, and their bits: `Table_test.cpp` `Columns`
#[test]
fn columns_kept_by_type() {
    let mut table = Table::new("t");
    let mut add = |name, column_type| table.add_column(name, column_type).unwrap();
    let (b, i, u, f) = (
        add("b", ColumnType::Bool),
        add("i", ColumnType::Int),
        add("u", ColumnType::UInt),
        add("f", ColumnType::Float),
    );
    let (s, t, d) =
        (add("s", ColumnType::String), add("t", ColumnType::Timestamp), add("d", ColumnType::Duration));
    assert_eq!(table.add_rows(200), 0);
    assert_eq!(table.add_row(), 200);
    assert_eq!(table.len(), 201);
    assert_eq!(table.null_count(i), 201);
    assert_eq!(table.validity(i), [0; 4], "a bit per row");

    // From the row 3, 130 values: one of 3 is null
    let ints: Vec<i64> = (0..130).map(|k| k * 10 - 500).collect();
    let mut valid = [0_u64; 3];
    for k in (0..130).filter(|k| k % 3 != 0) {
        valid[k / 64] |= 1 << (k % 64);
    }
    table.set_cells::<i64>(i, 3, &ints, Some(&valid)).unwrap();
    assert_eq!(table.null_count(i), 201 - 86);
    let cells = table.cells::<i64>(i).unwrap();
    assert_eq!(cells.len(), 201);
    for (row, &cell) in cells.iter().enumerate() {
        let set = (3..133).contains(&row) && (row - 3) % 3 != 0;
        assert_eq!(table.is_null(row, i), !set, "{row}");
        assert_eq!(table.validity(i)[row / 64] >> (row % 64) & 1 != 0, set, "{row}");
        assert_eq!(cell, if set { (row as i64 - 3) * 10 - 500 } else { 0 }, "a null cell has 0: {row}");
        assert_eq!(table.cell(row, i), if set { Cell::Int(cell) } else { Cell::Null });
    }
    // Again, all with values
    table.set_cells::<i64>(i, 0, &[7; 201], None).unwrap();
    assert_eq!(table.null_count(i), 0);
    assert!(table.validity(i).is_empty(), "empty without nulls");
    assert_eq!(table.cell(200, i), Cell::Int(7));
    table.set_cells::<i64>(i, 199, &[1, 2], Some(&[2])).unwrap();
    assert_eq!(table.null_count(i), 1);
    assert!(table.is_null(199, i) && !table.is_null(200, i));
    assert_eq!(table.cells::<i64>(i).unwrap()[199], 0);
    table.set(199, i, Cell::Int(-1)).unwrap();
    assert_eq!(table.null_count(i), 0);
    table.set(199, i, Cell::Null).unwrap();
    assert_eq!((table.null_count(i), table.cells::<i64>(i).unwrap()[199]), (1, 0), "set to null: 0");

    table.set_cells::<bool>(b, 10, &[true, false, true], Some(&[3])).unwrap();
    assert_eq!(table.null_count(b), 199);
    assert_eq!(table.cells::<bool>(b).unwrap()[10..13], [true, false, false]);
    assert_eq!((table.cell(10, b), table.cell(12, b)), (Cell::Bool(true), Cell::Null));
    table.set_cells::<u64>(u, 0, &[u64::MAX], None).unwrap();
    assert_eq!((table.cell(0, u), table.cells::<u64>(u).unwrap()[0]), (Cell::UInt(u64::MAX), u64::MAX));
    table.set_cells::<f64>(f, 200, &[0.25], None).unwrap();
    assert_eq!((table.cell(200, f), table.cells::<f64>(f).unwrap()[200]), (Cell::Float(0.25), 0.25));
    table.set_cells::<str>(s, 5, &["abc", "not kept", "x"], Some(&[5])).unwrap();
    assert_eq!(table.cell(5, s), Cell::Text("abc"));
    let texts = table.cells::<str>(s).unwrap();
    assert_eq!(
        (table.cell(6, s), &texts[6]),
        (Cell::Null, ""),
        "a null cell has no text, whatever came with it"
    );
    assert_eq!((texts.get(7), texts.len()), ("x", 201));
    assert_eq!(texts.iter().filter(|text| !text.is_empty()).collect::<Vec<_>>(), ["abc", "x"]);
    table.set_cells::<i64>(t, 0, &[1_500_000_000], None).unwrap();
    table.set_cells::<i64>(d, 0, &[1_500_000_000], None).unwrap();
    assert_eq!(table.to_text(0, t), "1970-01-01T00:00:01.5Z");
    assert_eq!(table.to_text(0, d), "1.5s");

    let wrong = |error: TableError| error.to_string();
    assert_eq!(wrong(table.cells::<i64>(f).unwrap_err()), "table t: column f is float, not kept as i64");
    assert_eq!(wrong(table.cells::<i64>(u).unwrap_err()), "table t: column u is uint, not kept as i64");
    assert_eq!(wrong(table.cells::<str>(b).unwrap_err()), "table t: column b is bool, not kept as texts");
    assert_eq!(wrong(table.cells::<f64>(s).unwrap_err()), "table t: column s is string, not kept as f64");
    assert_eq!(wrong(table.cells::<u64>(t).unwrap_err()), "table t: column t is timestamp, not kept as u64");
    assert_eq!(wrong(table.cells::<bool>(d).unwrap_err()), "table t: column d is duration, not kept as bool");
    assert_eq!(
        wrong(table.set_cells::<f64>(i, 0, &[1.0], None).unwrap_err()),
        "table t: column i is int, not kept as f64"
    );
    assert_eq!(
        wrong(table.set_cells::<i64>(i, 200, &[1, 2], None).unwrap_err()),
        "table t: rows 200 to 202 of 201"
    );
    assert_eq!(
        table.set_cells::<i64>(i, usize::MAX, &[1], None),
        Err(TableError::RowsPast { table: "t".into(), first: usize::MAX, end: usize::MAX, rows: 201 })
    );
    assert_eq!(table.cell(200, i), Cell::Int(2), "unchanged");

    // Set to null: false, 0 or ""
    for (row, column) in [(10, b), (0, u), (200, f), (5, s), (0, t), (0, d)] {
        table.set(row, column, Cell::Null).unwrap();
    }
    assert!(!table.cells::<bool>(b).unwrap()[10]);
    assert_eq!(table.cells::<u64>(u).unwrap()[0], 0);
    assert_eq!(table.cells::<f64>(f).unwrap()[200], 0.0);
    assert_eq!(&table.cells::<str>(s).unwrap()[5], "");
    assert_eq!((table.cells::<i64>(t).unwrap()[0], table.cells::<i64>(d).unwrap()[0]), (0, 0));
    // Rows 11 of b and 7 of s keep their values
    assert_eq!([b, u, f, s, t, d].map(|column| table.null_count(column)), [200, 201, 201, 200, 201, 201]);
}

/// Fewer bits than values: a bug of the caller
#[test]
#[should_panic(expected = "64 bits for 65 values")]
fn bits_for_each_value() {
    let mut table = Table::new("t");
    table.add_column("i", ColumnType::Int).unwrap();
    table.add_rows(65);
    let _ = table.set_cells::<i64>(0, 0, &[1; 65], Some(&[u64::MAX]));
}

#[test]
#[should_panic(expected = "row 2 of 2 in table t")]
fn a_null_past_the_last_row() {
    let mut table = Table::new("t");
    table.add_column("i", ColumnType::Int).unwrap();
    table.add_rows(2);
    table.is_null(2, 0);
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn a_cell_past_the_last_row() {
    let mut table = Table::new("t");
    table.add_column("s", ColumnType::String).unwrap();
    table.add_rows(2);
    table.cell(2, 0);
}

/// The texts of a column, of any length, set again: `Table_test.cpp` `Texts`
#[test]
fn texts_of_a_column() {
    let text_of = |row: usize| {
        let letter = char::from(b'a' + (row % 26) as u8);
        if row == 1000 {
            "L".repeat(100_000)
        } else {
            format!("{}{row}", letter.to_string().repeat(row % 300))
        }
    };
    let mut table = Table::new("t");
    table.add_column("s", ColumnType::String).unwrap();
    table.add_rows(5000);
    for row in (0..table.len()).filter(|row| row % 9 != 4) {
        table.set(row, 0, Cell::Text(&text_of(row))).unwrap(); // copied: the string dies here
    }
    table.set(7, 0, Cell::Text("again")).unwrap();
    let kept = vec![table, Table::new("other")].swap_remove(0);
    assert_eq!(kept.null_count(0), 5000 / 9 + 1);
    for row in 0..kept.len() {
        let text = match row {
            7 => "again".to_owned(),
            _ if row % 9 == 4 => String::new(),
            _ => text_of(row),
        };
        assert_eq!(kept.to_text(row, 0), text, "{row}");
        assert_eq!(kept.is_null(row, 0), row % 9 == 4, "{row}");
    }
    assert_eq!(kept.to_text(1000, 0).len(), 100_000);
}

/// Tables are equal by their cells: a text set again, or a float that is not a number, as in a copy
#[test]
fn tables_equal_by_their_cells() {
    let mut a = Table::new("t");
    a.add_column("s", ColumnType::String).unwrap();
    a.add_column("f", ColumnType::Float).unwrap();
    a.add_rows(2);
    a.set(0, 0, Cell::Text("first")).unwrap();
    a.set(1, 1, Cell::Float(f64::NAN)).unwrap();
    let mut b = a.clone();
    assert_eq!(a, b);
    b.set(0, 0, Cell::Text("other")).unwrap();
    assert_ne!(a, b);
    b.set(0, 0, Cell::Text("first")).unwrap(); // after its old bytes
    assert_eq!(a, b);
    b.set(1, 1, Cell::Float(-f64::NAN)).unwrap();
    assert_ne!(a, b, "another float");
    b.set(1, 1, Cell::Float(f64::NAN)).unwrap();
    b.set(1, 0, Cell::Text("")).unwrap();
    assert_ne!(a, b, "an empty text is not null");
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
