//! The cells of a table, kept by column: a column is a vector of the type it keeps, and a bit per row for its nulls

use std::fmt;
use std::ops::Index;

use super::{Cell, ColumnType, Table, TableError};

/// The types that the columns keep, for [`Table::cells`] and [`Table::set_cells`]: `bool` in a `bool` column, `i64` in
/// `int`, `timestamp` and `duration` (nanoseconds), `u64` in `uint`, `f64` in `float`, and `str` in `string`. A null
/// cell has `false`, 0 or `""`.
pub trait Kept: sealed::Sealed {
    /// What [`Table::cells`] gives: a slice, or [`TextCells`]
    type Cells<'a>;
    /// What [`Table::set_cells`] takes: the type, or `&str`
    type Value<'a>: Copy;
}

mod sealed {
    use super::{Kept, Table};

    /// Only the types of [`Kept`]
    pub trait Sealed {
        /// Its name in the errors
        const NAME: &'static str;

        /// The cells of a column, `None` if it keeps another type
        fn cells(table: &Table, column: usize) -> Option<Self::Cells<'_>>
        where
            Self: Kept;

        /// Sets the cells of a column from the row `first`, false if it keeps another type. The rows are there.
        fn set(
            table: &mut Table,
            column: usize,
            first: usize,
            values: &[Self::Value<'_>],
            valid: Option<&[u64]>,
        ) -> bool
        where
            Self: Kept;
    }
}

macro_rules! kept {
    ($type:ty, $name:literal, $($variant:ident)|+) => {
        impl Kept for $type {
            type Cells<'a> = &'a [$type];
            type Value<'a> = $type;
        }

        impl sealed::Sealed for $type {
            const NAME: &'static str = $name;

            fn cells(table: &Table, column: usize) -> Option<&[$type]> {
                match &table.data[column].values {
                    $(Values::$variant(cells))|+ => Some(cells),
                    _ => None,
                }
            }

            fn set(table: &mut Table, column: usize, first: usize, values: &[$type], valid: Option<&[u64]>) -> bool {
                let data = &mut table.data[column];
                let Some(cells) = <$type as Scalar>::slice_mut(&mut data.values) else {
                    return false;
                };
                cells[first..first + values.len()].copy_from_slice(values);
                data.mark_run(first, values.len(), valid);
                true
            }
        }

        impl Scalar for $type {
            fn slice_mut(values: &mut Values) -> Option<&mut [$type]> {
                match values {
                    $(Values::$variant(cells))|+ => Some(cells),
                    _ => None,
                }
            }
        }
    };
}

/// The types of [`Kept`] but texts, for the writers that fill a column at once ([`Data::fill`])
pub(super) trait Scalar: Copy {
    /// The cells of a column that keeps this type
    fn slice_mut(values: &mut Values) -> Option<&mut [Self]>;
}

kept!(bool, "bool", Bool);
kept!(i64, "i64", Int | Timestamp | Duration);
kept!(u64, "u64", UInt);
kept!(f64, "f64", Float);

impl Kept for str {
    type Cells<'a> = TextCells<'a>;
    type Value<'a> = &'a str;
}

impl sealed::Sealed for str {
    const NAME: &'static str = "texts";

    fn cells(table: &Table, column: usize) -> Option<TextCells<'_>> {
        match &table.data[column].values {
            Values::Text(texts) => Some(TextCells { texts }),
            _ => None,
        }
    }

    fn set(table: &mut Table, column: usize, first: usize, values: &[&str], valid: Option<&[u64]>) -> bool {
        let data = &mut table.data[column];
        let Values::Text(texts) = &mut data.values else {
            return false;
        };
        for (k, text) in values.iter().enumerate() {
            texts.set(first + k, if has_bit(valid, k) { text } else { "" });
        }
        data.mark_run(first, values.len(), valid);
        true
    }
}

/// Whether the bit `k` of `valid` is 1, as in [`Table::validity`]; true without bits
fn has_bit(valid: Option<&[u64]>, k: usize) -> bool {
    valid.is_none_or(|bits| bits[k / 64] >> (k % 64) & 1 != 0)
}

impl Table {
    /// The cells of a column in the type it keeps ([`Kept`]): a slice, or [`TextCells`] for `str`. A null cell has
    /// `false`, 0 or `""`: [`validity`](Self::validity) tells them apart. Refuses another type.
    ///
    /// ```
    /// use nodenative_core::table::parse_csv;
    ///
    /// let trades = parse_csv("trades", "price,venue\n1.5,XNAS\n,XLON\n2,\n", b',', "trades.csv")?;
    /// let prices = trades.cells::<f64>(0)?;
    /// assert_eq!(prices.iter().sum::<f64>(), 3.5); // 0 for the null cell
    /// assert_eq!(&trades.cells::<str>(1)?[1], "XLON");
    /// let error = trades.cells::<i64>(0).unwrap_err();
    /// assert_eq!(error.to_string(), "table trades: column price is float, not kept as i64");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn cells<T: Kept + ?Sized>(&self, column: usize) -> Result<T::Cells<'_>, TableError> {
        T::cells(self, column).ok_or_else(|| self.not_kept(column, T::NAME))
    }

    /// The null cells of a column
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn null_count(&self, column: usize) -> usize {
        self.data[column].nulls
    }

    /// A bit per row, 1 for a cell with a value, as in Arrow and DuckDB: row `r` is the bit `r % 64` of the word
    /// `r / 64`. Empty if no cell of the column is null.
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn validity(&self, column: usize) -> &[u64] {
        let data = &self.data[column];
        if data.nulls == 0 { &[] } else { &data.valid }
    }

    /// Removes the rows, and keeps the columns and the room of their cells: for a table filled again and again, such as
    /// the batches of a node that writes into a database
    pub fn clear_rows(&mut self) {
        for data in &mut self.data {
            data.clear_rows();
        }
        self.rows = 0;
    }

    /// Adds `count` rows of null cells: the index of the first
    pub fn add_rows(&mut self, count: usize) -> usize {
        for data in &mut self.data {
            data.add_rows(self.rows, count);
        }
        self.rows += count;
        self.rows - count
    }

    /// Sets the cells of a column from the row `first`, for the readers of formats kept by column: `values` of the
    /// type that the column keeps ([`Kept`]), copied, texts too. `valid`, if given, has a bit per value as in
    /// [`validity`](Self::validity): a value without one is a null cell, and its value is not kept. Refuses another
    /// type, and rows past the last one.
    ///
    /// ```
    /// use nodenative_core::table::{ColumnType, Table};
    ///
    /// let mut table = Table::new("t");
    /// table.add_column("qty", ColumnType::Int)?;
    /// table.add_rows(3);
    /// table.set_cells::<i64>(0, 0, &[10, 20, 30], Some(&[0b101]))?;
    /// assert_eq!(table.cells::<i64>(0)?, [10, 0, 30]);
    /// assert_eq!((table.null_count(0), table.validity(0)), (1, &[0b101][..]));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Panics
    ///
    /// For a column that is not there, or `valid` with fewer bits than values.
    pub fn set_cells<T: Kept + ?Sized>(
        &mut self,
        column: usize,
        first: usize,
        values: &[T::Value<'_>],
        valid: Option<&[u64]>,
    ) -> Result<(), TableError> {
        if T::cells(self, column).is_none() {
            return Err(self.not_kept(column, T::NAME));
        }
        let end = first.saturating_add(values.len());
        if end > self.rows {
            return Err(TableError::RowsPast { table: self.name.clone(), first, end, rows: self.rows });
        }
        if let Some(bits) = valid {
            assert!(
                bits.len() >= values.len().div_ceil(64),
                "{} bits for {} values",
                bits.len() * 64,
                values.len()
            );
        }
        T::set(self, column, first, values, valid);
        Ok(())
    }

    fn not_kept(&self, column: usize, kept: &'static str) -> TableError {
        let Self { name, columns, .. } = self;
        let is = columns[column].column_type;
        TableError::NotKeptAs { table: name.clone(), column: columns[column].name.clone(), is, kept }
    }
}

/// The texts of a column, from [`Table::cells`]: `""` for a null cell
#[derive(Clone, Copy)]
pub struct TextCells<'a> {
    texts: &'a Texts,
}

impl<'a> TextCells<'a> {
    /// The number of rows
    pub fn len(&self) -> usize {
        self.texts.spans.len()
    }

    pub fn is_empty(&self) -> bool {
        self.texts.spans.is_empty()
    }

    /// The text of a row
    ///
    /// # Panics
    ///
    /// For a row that is not there.
    #[inline]
    pub fn get(&self, row: usize) -> &'a str {
        self.texts.get(row)
    }

    /// The texts, by row
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &'a str> + 'a {
        let texts = self.texts;
        (0..texts.spans.len()).map(move |row| texts.get(row))
    }
}

impl Index<usize> for TextCells<'_> {
    type Output = str;

    #[inline]
    fn index(&self, row: usize) -> &str {
        self.texts.get(row)
    }
}

impl fmt::Debug for TextCells<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// The cells of a column, in the type it keeps. A null cell has `false`, 0 or `""`.
#[derive(Clone, Debug)]
pub(super) enum Values {
    Bool(Vec<bool>),
    Int(Vec<i64>),
    UInt(Vec<u64>),
    Float(Vec<f64>),
    Text(Texts),
    /// Nanoseconds since the Unix epoch
    Timestamp(Vec<i64>),
    /// Nanoseconds
    Duration(Vec<i64>),
}

impl Values {
    /// `rows` null cells
    fn new(column_type: ColumnType, rows: usize) -> Self {
        match column_type {
            ColumnType::Bool => Self::Bool(vec![false; rows]),
            ColumnType::Int => Self::Int(vec![0; rows]),
            ColumnType::UInt => Self::UInt(vec![0; rows]),
            ColumnType::Float => Self::Float(vec![0.0; rows]),
            ColumnType::String => Self::Text(Texts { bytes: String::new(), spans: vec![(0, 0); rows] }),
            ColumnType::Timestamp => Self::Timestamp(vec![0; rows]),
            ColumnType::Duration => Self::Duration(vec![0; rows]),
        }
    }

    /// The cell of a row, as if it had a value
    #[inline]
    pub(super) fn cell(&self, row: usize) -> Cell<'_> {
        match self {
            Self::Bool(cells) => Cell::Bool(cells[row]),
            Self::Int(cells) => Cell::Int(cells[row]),
            Self::UInt(cells) => Cell::UInt(cells[row]),
            Self::Float(cells) => Cell::Float(cells[row]),
            Self::Text(texts) => Cell::Text(texts.get(row)),
            Self::Timestamp(cells) => Cell::Timestamp(cells[row]),
            Self::Duration(cells) => Cell::Duration(cells[row]),
        }
    }

    /// Sets a cell of the type of the column
    fn put(&mut self, row: usize, cell: Cell<'_>) {
        match (self, cell) {
            (Self::Bool(cells), Cell::Bool(value)) => cells[row] = value,
            (Self::Int(cells), Cell::Int(value))
            | (Self::Timestamp(cells), Cell::Timestamp(value))
            | (Self::Duration(cells), Cell::Duration(value)) => cells[row] = value,
            (Self::UInt(cells), Cell::UInt(value)) => cells[row] = value,
            (Self::Float(cells), Cell::Float(value)) => cells[row] = value,
            (Self::Text(texts), Cell::Text(text)) => texts.set(row, text),
            (values, cell) => unreachable!("{cell:?} in a column of {values:?}"),
        }
    }

    /// The value of a null cell: `false`, 0 or `""`
    fn clear(&mut self, row: usize) {
        match self {
            Self::Bool(cells) => cells[row] = false,
            Self::Int(cells) | Self::Timestamp(cells) | Self::Duration(cells) => cells[row] = 0,
            Self::UInt(cells) => cells[row] = 0,
            Self::Float(cells) => cells[row] = 0.0,
            Self::Text(texts) => texts.spans[row] = (0, 0),
        }
    }

    /// No cell, and the room of those there were
    fn clear_all(&mut self) {
        match self {
            Self::Bool(cells) => cells.clear(),
            Self::Int(cells) | Self::Timestamp(cells) | Self::Duration(cells) => cells.clear(),
            Self::UInt(cells) => cells.clear(),
            Self::Float(cells) => cells.clear(),
            Self::Text(texts) => {
                texts.bytes.clear();
                texts.spans.clear();
            }
        }
    }

    /// Adds `count` null cells
    fn grow(&mut self, count: usize) {
        match self {
            Self::Bool(cells) => cells.resize(cells.len() + count, false),
            Self::Int(cells) | Self::Timestamp(cells) | Self::Duration(cells) => {
                cells.resize(cells.len() + count, 0)
            }
            Self::UInt(cells) => cells.resize(cells.len() + count, 0),
            Self::Float(cells) => cells.resize(cells.len() + count, 0.0),
            Self::Text(texts) => texts.spans.resize(texts.spans.len() + count, (0, 0)),
        }
    }
}

/// The floats by their bits, so that a table with a `nan` equals its copy
impl PartialEq for Values {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) | (Self::Timestamp(a), Self::Timestamp(b)) => a == b,
            (Self::Duration(a), Self::Duration(b)) => a == b,
            (Self::UInt(a), Self::UInt(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => {
                a.iter().map(|v| v.to_bits()).eq(b.iter().map(|v| v.to_bits()))
            }
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

/// The texts of a column: their bytes one after the other, and the place of each. A text set again leaves its old
/// bytes there: the tables of reference data are set once.
#[derive(Clone, Debug)]
pub(super) struct Texts {
    /// Only grows, or is copied whole ([`Data::shrink`])
    bytes: String,
    /// The start and the end of the text of each row in `bytes`: `(0, 0)`, or the place of a whole `&str` that
    /// [`set`](Self::set) appended
    spans: Vec<(usize, usize)>,
}

impl Texts {
    #[inline]
    fn get(&self, row: usize) -> &str {
        let (start, end) = self.spans[row];
        // SAFETY: a span is (0, 0) or the place of a whole `&str` in `bytes`, which keeps its bytes: within it, on the
        // boundaries of characters. Checked, the slice read the bytes at both ends of each text (doc/benchmarks.md).
        unsafe { self.bytes.get_unchecked(start..end) }
    }

    pub(super) fn set(&mut self, row: usize, text: &str) {
        let start = self.bytes.len();
        self.bytes.push_str(text);
        self.spans[row] = (start, self.bytes.len());
    }
}

/// The same texts, wherever their bytes are
impl PartialEq for Texts {
    fn eq(&self, other: &Self) -> bool {
        self.spans.len() == other.spans.len()
            && (0..self.spans.len()).all(|row| self.get(row) == other.get(row))
    }
}

/// A column: its cells, and which are null
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Data {
    pub(super) values: Values,
    /// A bit per row, 1 for a value, as [`Table::validity`]. The bits past the last row are 0.
    valid: Vec<u64>,
    /// The rows whose bit is 0
    nulls: usize,
}

impl Data {
    /// A column of `rows` null cells
    pub(super) fn new(column_type: ColumnType, rows: usize) -> Self {
        Self { values: Values::new(column_type, rows), valid: vec![0; rows.div_ceil(64)], nulls: rows }
    }

    #[inline]
    pub(super) fn is_null(&self, row: usize) -> bool {
        self.valid[row / 64] >> (row % 64) & 1 == 0
    }

    /// Sets a cell of the type of the column
    pub(super) fn put(&mut self, row: usize, cell: Cell<'_>) {
        self.values.put(row, cell);
        self.mark(row, true);
    }

    pub(super) fn set_null(&mut self, row: usize) {
        self.values.clear(row);
        self.mark(row, false);
    }

    /// Gives the texts the room they take, no more: the readers call it once they are done. A copy, since a `realloc`
    /// to less keeps the whole block on macOS: 8.2 MB of texts grown one at a time held 12.6 MB.
    pub(super) fn shrink(&mut self) {
        if let Values::Text(texts) = &mut self.values
            && texts.bytes.capacity() > texts.bytes.len()
        {
            texts.bytes = texts.bytes.as_str().to_owned();
        }
    }

    fn clear_rows(&mut self) {
        self.values.clear_all();
        self.valid.clear();
        self.nulls = 0;
    }

    fn add_rows(&mut self, rows: usize, count: usize) {
        self.values.grow(count);
        self.valid.resize((rows + count).div_ceil(64), 0);
        self.nulls += count;
    }

    /// The bit of a row
    fn mark(&mut self, row: usize, value: bool) {
        let (word, bit) = (&mut self.valid[row / 64], 1 << (row % 64));
        match (*word & bit != 0, value) {
            (false, true) => self.nulls -= 1,
            (true, false) => self.nulls += 1,
            _ => {}
        }
        *word = if value { *word | bit } else { *word & !bit };
    }

    /// Sets the cells of the rows from `first` to `values`, all with a value
    ///
    /// # Panics
    ///
    /// For a column of another type, or rows that are not there.
    pub(super) fn fill<T: Scalar>(&mut self, first: usize, values: impl ExactSizeIterator<Item = T>) {
        let count = values.len();
        let cells = T::slice_mut(&mut self.values).expect("a column of the type of the values");
        for (cell, value) in cells[first..first + count].iter_mut().zip(values) {
            *cell = value;
        }
        self.mark_valid(first, count);
    }

    /// The texts of a column of texts
    pub(super) fn texts_mut(&mut self) -> Option<&mut Texts> {
        match &mut self.values {
            Values::Text(texts) => Some(texts),
            _ => None,
        }
    }

    /// Gives the rows from `first` a value: their bits set a word at a time, and the count of the nulls lowered by
    /// those that were 0
    pub(super) fn mark_valid(&mut self, first: usize, count: usize) {
        let (mut row, end) = (first, first + count);
        while row < end {
            let (word, bit) = (row / 64, row % 64);
            let n = (64 - bit).min(end - row);
            let mask = if n == 64 { u64::MAX } else { ((1 << n) - 1) << bit };
            let word = &mut self.valid[word];
            self.nulls -= n - (*word & mask).count_ones() as usize;
            *word |= mask;
            row += n;
        }
    }

    /// The bits of `count` rows from `first`, from `valid` as [`Table::set_cells`] takes it: the values of the null
    /// rows are cleared
    fn mark_run(&mut self, first: usize, count: usize, valid: Option<&[u64]>) {
        if valid.is_none() {
            return self.mark_valid(first, count);
        }
        for k in 0..count {
            let value = has_bit(valid, k);
            if !value {
                self.values.clear(first + k);
            }
            self.mark(first + k, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::parse_csv;

    fn room(table: &Table, column: usize) -> (usize, usize) {
        match &table.data[column].values {
            Values::Text(texts) => (texts.bytes.len(), texts.bytes.capacity()),
            _ => panic!("not texts"),
        }
    }

    /// The readers leave no room past the texts: the bench counts the bytes that a table holds
    #[test]
    fn texts_take_their_room() {
        let csv: String = (0..1000).map(|row| format!("note {row},{row}\n")).collect();
        let mut table = parse_csv("t", &format!("note,n\n{csv}"), b',', "t.csv").unwrap();
        let (len, capacity) = room(&table, 0);
        assert_eq!((len, capacity), (len, len));
        assert!(len > 5000, "{len}");
        table.convert(1, ColumnType::String).unwrap();
        let (len, capacity) = room(&table, 1);
        assert_eq!((len, capacity), (2890, 2890));
    }

    /// The text of a null cell is not kept, whatever came with it
    #[test]
    fn null_texts_take_no_room() {
        let mut table = Table::new("t");
        table.add_column("s", ColumnType::String).unwrap();
        table.add_rows(3);
        table.set_cells::<str>(0, 0, &["abc", "not kept", "x"], Some(&[0b101])).unwrap();
        assert_eq!(room(&table, 0).0, 4);
    }

    /// Cleared, a column of texts keeps the room of its bytes, not the bytes: a batch filled again takes no more
    #[test]
    fn cleared_texts_keep_their_room() {
        let mut table = Table::new("t");
        table.add_column("s", ColumnType::String).unwrap();
        table.add_rows(2);
        table.set_cells::<str>(0, 0, &["abc", "de"], None).unwrap();
        let (_, capacity) = room(&table, 0);
        table.clear_rows();
        assert_eq!(room(&table, 0), (0, capacity));
        table.add_rows(2);
        table.set_cells::<str>(0, 0, &["fgh", "ij"], None).unwrap();
        assert_eq!(room(&table, 0), (5, capacity));
    }
}
