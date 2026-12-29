//! The handles of DuckDB's C API, each freed when it is dropped, and the calls that need `unsafe`

use std::ffi::{CStr, CString, c_char, c_void};
use std::marker::PhantomData;
use std::ptr;
use std::slice;

use libduckdb_sys as sys;

use crate::DuckError;

/// A text for the C API, which ends at a NUL: refuses one inside
pub(crate) fn c_text(text: &str, what: impl FnOnce() -> String) -> Result<CString, DuckError> {
    CString::new(text).map_err(|_| DuckError::Nul { what: what() })
}

/// A text that DuckDB keeps, or `or` if there is none
///
/// # Safety
///
/// `text` is null, or a C string that lives during the call.
unsafe fn text_of(text: *const c_char, or: &str) -> String {
    if text.is_null() {
        return or.to_owned();
    }
    // SAFETY: a C string, as the caller says
    unsafe { CStr::from_ptr(text) }.to_string_lossy().into_owned()
}

/// A text that DuckDB gives away, freed here
///
/// # Safety
///
/// `text` is null, or a C string of DuckDB's allocator that nothing else frees.
unsafe fn owned_text(text: *mut c_char, or: &str) -> String {
    // SAFETY: null or a C string, as the caller says
    let owned = unsafe { text_of(text, or) };
    // SAFETY: DuckDB's allocation, freed once; null is nothing to free
    unsafe { sys::duckdb_free(text.cast()) };
    owned
}

/// The rows of a vector of DuckDB: 2048 in its releases
pub(crate) fn vector_size() -> usize {
    // SAFETY: a constant of the library
    unsafe { sys::duckdb_vector_size() as usize }
}

/// A database in memory, which its connections share
pub(crate) struct Db(sys::duckdb_database);

// SAFETY: DuckDB's database is thread-safe: any thread may connect to it, and its connections run at once
unsafe impl Send for Db {}
// SAFETY: as Send: `connect` is the only use of a shared database
unsafe impl Sync for Db {}

impl Db {
    /// A database in memory, with one thread, that installs and loads no extension on its own
    pub(crate) fn open() -> Result<Self, DuckError> {
        let mut config = ptr::null_mut();
        // SAFETY: an out parameter
        if unsafe { sys::duckdb_create_config(&mut config) } == sys::DuckDBError {
            return Err(DuckError::Open("no config".into()));
        }
        let config = Config(config);
        // One thread: reference data is small, and a query runs at the start. Nothing downloaded.
        for (name, value) in [
            (c"threads", c"1"),
            (c"autoinstall_known_extensions", c"false"),
            (c"autoload_known_extensions", c"false"),
        ] {
            // SAFETY: a config, and two C strings
            if unsafe { sys::duckdb_set_config(config.0, name.as_ptr(), value.as_ptr()) } == sys::DuckDBError
            {
                return Err(DuckError::Open(format!("no option {}", name.to_string_lossy())));
            }
        }
        let (mut database, mut error) = (ptr::null_mut(), ptr::null_mut());
        // SAFETY: no path is a database in memory; database and error are out parameters
        if unsafe { sys::duckdb_open_ext(ptr::null(), &mut database, config.0, &mut error) }
            == sys::DuckDBError
        {
            // SAFETY: null, or the error that DuckDB gives away
            return Err(DuckError::Open(unsafe { owned_text(error, "can't open") }));
        }
        Ok(Self(database))
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        // SAFETY: an open database, closed once, after the connections (Database drops its connection first)
        unsafe { sys::duckdb_close(&mut self.0) };
    }
}

struct Config(sys::duckdb_config);

impl Drop for Config {
    fn drop(&mut self) {
        // SAFETY: a config, destroyed once; duckdb_open_ext copies it
        unsafe { sys::duckdb_destroy_config(&mut self.0) };
    }
}

/// A connection to a [`Db`], which it must not outlive
pub(crate) struct Connection(sys::duckdb_connection);

impl Connection {
    pub(crate) fn new(database: &Db) -> Result<Self, DuckError> {
        let mut connection = ptr::null_mut();
        // SAFETY: an open database, and an out parameter
        if unsafe { sys::duckdb_connect(database.0, &mut connection) } == sys::DuckDBError {
            return Err(DuckError::Open("can't connect".into()));
        }
        Ok(Self(connection))
    }

    /// Runs SQL, its statements one after the other: the result of the last one, or the error of DuckDB
    pub(crate) fn query(&mut self, sql: &CStr) -> Result<QueryResult, String> {
        // SAFETY: a connection, a C string, and an out parameter
        QueryResult::run(|result| unsafe { sys::duckdb_query(self.0, sql.as_ptr(), result) })
    }

    /// A statement with parameters, or the error of DuckDB
    pub(crate) fn prepare(&mut self, sql: &CStr) -> Result<Prepared, String> {
        let mut statement = Prepared(ptr::null_mut());
        // SAFETY: a connection, a C string, and an out parameter, destroyed by Prepared even when it fails
        if unsafe { sys::duckdb_prepare(self.0, sql.as_ptr(), &mut statement.0) } == sys::DuckDBError {
            // SAFETY: a statement that failed has its error, which it keeps
            return Err(unsafe { text_of(sys::duckdb_prepare_error(statement.0), "can't prepare") });
        }
        Ok(statement)
    }

    /// An appender of the rows of `catalog.schema.table`, `None` for the default catalog or schema, into all its
    /// columns or those of [`Appender::add_column`]; or the error of DuckDB
    ///
    /// # Safety
    ///
    /// The appender is dropped before the connection.
    pub(crate) unsafe fn appender(
        &mut self,
        catalog: Option<&CStr>,
        schema: Option<&CStr>,
        table: &CStr,
    ) -> Result<Appender, String> {
        let mut appender = Appender(ptr::null_mut());
        let name = |part: Option<&CStr>| part.map_or(ptr::null(), CStr::as_ptr);
        // SAFETY: a connection, C strings or null for the defaults, and an out parameter, destroyed by Appender even
        // when it fails
        let created = unsafe {
            sys::duckdb_appender_create_ext(
                self.0,
                name(catalog),
                name(schema),
                table.as_ptr(),
                &mut appender.0,
            )
        };
        if created == sys::DuckDBError {
            return Err(appender.error());
        }
        Ok(appender)
    }

    /// An appender whose rows go through a query, as a table `rows` of these columns: `INSERT INTO t SELECT * FROM
    /// rows ON CONFLICT ...`; or the error of DuckDB
    ///
    /// # Safety
    ///
    /// The appender is dropped before the connection.
    pub(crate) unsafe fn query_appender(
        &mut self,
        sql: &CStr,
        rows: &CStr,
        columns: &[(&CStr, sys::duckdb_type)],
    ) -> Result<Appender, String> {
        let types: Vec<LogicalType> = columns.iter().map(|&(_, id)| LogicalType::of(id)).collect();
        let mut raw: Vec<sys::duckdb_logical_type> = types.iter().map(|logical| logical.0).collect();
        let mut names: Vec<*const c_char> = columns.iter().map(|(name, _)| name.as_ptr()).collect();
        let mut appender = Appender(ptr::null_mut());
        // SAFETY: a connection, C strings, arrays of a type and a name for each column, which DuckDB copies, and an
        // out parameter, destroyed by Appender even when it fails
        let created = unsafe {
            sys::duckdb_appender_create_query(
                self.0,
                sql.as_ptr(),
                columns.len() as u64,
                raw.as_mut_ptr(),
                rows.as_ptr(),
                names.as_mut_ptr(),
                &mut appender.0,
            )
        };
        if created == sys::DuckDBError {
            return Err(appender.error());
        }
        Ok(appender)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: a connection, closed once
        unsafe { sys::duckdb_disconnect(&mut self.0) };
    }
}

/// The result of a query
pub(crate) struct QueryResult(sys::duckdb_result);

impl QueryResult {
    /// The result that `run` writes, or its error
    fn run(run: impl FnOnce(*mut sys::duckdb_result) -> sys::duckdb_state) -> Result<Self, String> {
        // SAFETY: a C struct of pointers and integers, for which zeros are none; destroyed once DuckDB wrote it
        let mut result = Self(unsafe { std::mem::zeroed() });
        if run(&mut result.0) == sys::DuckDBError {
            // SAFETY: a result that failed has its error, which it keeps
            return Err(unsafe { text_of(sys::duckdb_result_error(&mut result.0), "the query failed") });
        }
        Ok(result)
    }

    pub(crate) fn column_count(&mut self) -> usize {
        // SAFETY: a result
        unsafe { sys::duckdb_column_count(&mut self.0) as usize }
    }

    /// The name of a column, which counts from 0
    pub(crate) fn column_name(&mut self, column: usize) -> String {
        // SAFETY: a result; null for a column that isn't there
        unsafe { text_of(sys::duckdb_column_name(&mut self.0, column as u64), "") }
    }

    /// The type of a column, which counts from 0
    pub(crate) fn column_type(&mut self, column: usize) -> LogicalType {
        // SAFETY: a result; the type is ours to destroy
        LogicalType(unsafe { sys::duckdb_column_logical_type(&mut self.0, column as u64) })
    }

    /// The next chunk of rows, `None` after the last
    pub(crate) fn next_chunk(&mut self) -> Option<Chunk> {
        // SAFETY: a result, passed by value as the C API takes it; the chunk is ours to destroy
        let chunk = unsafe { sys::duckdb_fetch_chunk(self.0) };
        (!chunk.is_null()).then_some(Chunk(chunk))
    }
}

impl Drop for QueryResult {
    fn drop(&mut self) {
        // SAFETY: a result, destroyed once
        unsafe { sys::duckdb_destroy_result(&mut self.0) };
    }
}

/// A statement with parameters
pub(crate) struct Prepared(sys::duckdb_prepared_statement);

impl Prepared {
    /// The number of its parameters
    pub(crate) fn params(&self) -> u64 {
        // SAFETY: a prepared statement
        unsafe { sys::duckdb_nparams(self.0) }
    }

    /// Binds a text to a parameter, which counts from 1: false if there is none
    pub(crate) fn bind_text(&mut self, param: u64, text: &str) -> bool {
        // SAFETY: a prepared statement, and the bytes of a text with their length
        let state = unsafe {
            sys::duckdb_bind_varchar_length(self.0, param, text.as_ptr().cast(), text.len() as u64)
        };
        state == sys::DuckDBSuccess
    }

    /// Runs it with the values bound: its result, or the error of DuckDB
    pub(crate) fn execute(&mut self) -> Result<QueryResult, String> {
        // SAFETY: a prepared statement, and an out parameter
        QueryResult::run(|result| unsafe { sys::duckdb_execute_prepared(self.0, result) })
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        // SAFETY: a statement, destroyed once; DuckDB destroys none for null
        unsafe { sys::duckdb_destroy_prepare(&mut self.0) };
    }
}

/// An appender of rows into a table, or through a query, which lives no longer than its connection: the functions
/// that create it are `unsafe` for that. Dropped, it writes nothing that [`flush`](Self::flush) or
/// [`close`](Self::close) didn't.
pub(crate) struct Appender(sys::duckdb_appender);

impl Appender {
    /// Fills this column of the table, by its name, then those of the next calls, in this order: the other columns get
    /// their default
    pub(crate) fn add_column(&mut self, name: &CStr) -> Result<(), String> {
        // SAFETY: an appender, and a C string
        if unsafe { sys::duckdb_appender_add_column(self.0, name.as_ptr()) } == sys::DuckDBError {
            return Err(self.error());
        }
        Ok(())
    }

    /// Appends the rows of a chunk, whose types DuckDB casts to those of the columns
    pub(crate) fn append(&mut self, chunk: &Chunk) -> Result<(), String> {
        // SAFETY: an appender, and a chunk that it copies
        if unsafe { sys::duckdb_append_data_chunk(self.0, chunk.0) } == sys::DuckDBError {
            return Err(self.error());
        }
        Ok(())
    }

    /// Writes the rows appended into the table, all of them or none. After an error, DuckDB may have invalidated the
    /// appender: drop it.
    pub(crate) fn flush(&mut self) -> Result<(), String> {
        // SAFETY: an appender
        if unsafe { sys::duckdb_appender_flush(self.0) } == sys::DuckDBError {
            return Err(self.error());
        }
        Ok(())
    }

    /// Flushes the rows into the table, and closes the appender
    pub(crate) fn close(mut self) -> Result<(), String> {
        // SAFETY: an appender
        let closed = unsafe { sys::duckdb_appender_close(self.0) };
        let result = if closed == sys::DuckDBError { Err(self.error()) } else { Ok(()) };
        // SAFETY: an appender, destroyed once: drop() finds null
        unsafe { sys::duckdb_appender_destroy(&mut self.0) };
        self.0 = ptr::null_mut();
        result
    }

    /// The error of the last call, or "can't append"
    fn error(&self) -> String {
        // SAFETY: an appender, or null; the error is ours to destroy
        let mut error = unsafe { sys::duckdb_appender_error_data(self.0) };
        if error.is_null() {
            return "can't append".into();
        }
        // SAFETY: an error, whose message lives until it is destroyed
        let message = unsafe { text_of(sys::duckdb_error_data_message(error), "can't append") };
        // SAFETY: an error, destroyed once
        unsafe { sys::duckdb_destroy_error_data(&mut error) };
        message
    }
}

impl Drop for Appender {
    fn drop(&mut self) {
        if self.0.is_null() {
            return;
        }
        // SAFETY: an appender, destroyed once. It would write what it kept: cleared first.
        unsafe {
            sys::duckdb_appender_clear(self.0);
            sys::duckdb_appender_destroy(&mut self.0);
        }
    }
}

/// A type of DuckDB, with its details: those of a DECIMAL, an ENUM...
pub(crate) struct LogicalType(sys::duckdb_logical_type);

impl LogicalType {
    /// The type without details of an id
    fn of(id: sys::duckdb_type) -> Self {
        // SAFETY: an id of the enum; the type is ours to destroy
        Self(unsafe { sys::duckdb_create_logical_type(id) })
    }

    pub(crate) fn id(&self) -> sys::duckdb_type {
        // SAFETY: a logical type
        unsafe { sys::duckdb_get_type_id(self.0) }
    }

    /// The integer type in which a DECIMAL keeps its values, and its scale: the digits after the point
    pub(crate) fn decimal(&self) -> (sys::duckdb_type, u8) {
        // SAFETY: a logical type; DuckDB checks that it is a DECIMAL
        unsafe { (sys::duckdb_decimal_internal_type(self.0), sys::duckdb_decimal_scale(self.0)) }
    }

    /// The integer type in which an ENUM keeps its codes, and its texts by code
    pub(crate) fn enumeration(&self) -> (sys::duckdb_type, Vec<String>) {
        // SAFETY: a logical type; DuckDB checks that it is an ENUM
        let (internal, size) =
            unsafe { (sys::duckdb_enum_internal_type(self.0), sys::duckdb_enum_dictionary_size(self.0)) };
        // SAFETY: an ENUM, a code below its size, and a text that DuckDB gives away
        let text = |code| unsafe { owned_text(sys::duckdb_enum_dictionary_value(self.0, code), "") };
        (internal, (0..u64::from(size)).map(text).collect())
    }
}

impl Drop for LogicalType {
    fn drop(&mut self) {
        // SAFETY: a logical type, destroyed once
        unsafe { sys::duckdb_destroy_logical_type(&mut self.0) };
    }
}

/// Rows of columns: [`vector_size`] at most
pub(crate) struct Chunk(sys::duckdb_data_chunk);

impl Chunk {
    /// An empty chunk of columns of these types
    pub(crate) fn new(types: &[sys::duckdb_type]) -> Self {
        let types: Vec<LogicalType> = types.iter().map(|&id| LogicalType::of(id)).collect();
        let mut raw: Vec<sys::duckdb_logical_type> = types.iter().map(|logical| logical.0).collect();
        // SAFETY: an array of logical types and its length; the chunk copies them, and is ours to destroy
        Self(unsafe { sys::duckdb_create_data_chunk(raw.as_mut_ptr(), raw.len() as u64) })
    }

    /// Its rows
    pub(crate) fn len(&self) -> usize {
        // SAFETY: a chunk
        unsafe { sys::duckdb_data_chunk_get_size(self.0) as usize }
    }

    /// Gives it `rows` rows, [`vector_size`] at most, whose cells were written
    pub(crate) fn set_len(&mut self, rows: usize) {
        assert!(rows <= vector_size(), "{rows} rows in a chunk");
        // SAFETY: a chunk, and a size within its capacity
        unsafe { sys::duckdb_data_chunk_set_size(self.0, rows as u64) };
    }

    /// No rows, and its vectors ready to be written again
    pub(crate) fn reset(&mut self) {
        // SAFETY: a chunk
        unsafe { sys::duckdb_data_chunk_reset(self.0) };
    }

    /// The cells of a column, which counts from 0, to read
    pub(crate) fn column(&self, column: usize) -> Column<'_> {
        // SAFETY: a chunk; a vector lives as long as it
        let vector = unsafe { sys::duckdb_data_chunk_get_vector(self.0, column as u64) };
        assert!(!vector.is_null(), "no column {column} in the chunk");
        let rows = self.len();
        // SAFETY: a vector; its validity is null when no cell is null, else a bit per row
        let valid = unsafe { sys::duckdb_vector_get_validity(vector) };
        Column {
            // SAFETY: a vector
            data: unsafe { sys::duckdb_vector_get_data(vector) },
            // SAFETY: a bit per row of the chunk, at least: words of the vector's capacity, which live as long as it
            valid: (!valid.is_null()).then(|| unsafe { slice::from_raw_parts(valid, rows.div_ceil(64)) }),
            rows,
            chunk: PhantomData,
        }
    }

    /// The cells of a column, which counts from 0, to write
    pub(crate) fn column_mut(&mut self, column: usize) -> ColumnMut<'_> {
        // SAFETY: a chunk; a vector lives as long as it
        let vector = unsafe { sys::duckdb_data_chunk_get_vector(self.0, column as u64) };
        assert!(!vector.is_null(), "no column {column} in the chunk");
        ColumnMut { vector, chunk: PhantomData }
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        // SAFETY: a chunk, destroyed once
        unsafe { sys::duckdb_destroy_data_chunk(&mut self.0) };
    }
}

/// The cells of a column of a chunk, to read: an array of the type in which DuckDB keeps them, and a bit per row, 1
/// for a cell with a value. The cells of the others may be anything: never read.
pub(crate) struct Column<'a> {
    data: *const c_void,
    valid: Option<&'a [u64]>,
    rows: usize,
    chunk: PhantomData<&'a Chunk>,
}

impl<'a> Column<'a> {
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// A bit per row, 1 for a cell with a value; `None` if all have one
    pub(crate) fn valid(&self) -> Option<&'a [u64]> {
        self.valid
    }

    /// Whether a row has a value
    pub(crate) fn has(&self, row: usize) -> bool {
        self.valid.is_none_or(|bits| bits[row / 64] >> (row % 64) & 1 != 0)
    }

    /// The cells, when they all have a value
    ///
    /// # Safety
    ///
    /// DuckDB keeps the cells of the column as `T` (`i64` for a BIGINT), and all have a value.
    pub(crate) unsafe fn all<T>(&self) -> &'a [T] {
        debug_assert!(self.valid.is_none(), "null cells");
        // SAFETY: an array of `rows` cells of T, aligned as DuckDB's C++ reads it, all written; it lives as long as
        // the chunk
        unsafe { slice::from_raw_parts(self.data.cast(), self.rows) }
    }

    /// The cell of a row
    ///
    /// # Safety
    ///
    /// DuckDB keeps the cells of the column as `T`, and the row has a value.
    pub(crate) unsafe fn at<T: Copy>(&self, row: usize) -> T {
        assert!(row < self.rows, "row {row} of {}", self.rows);
        // SAFETY: an array of `rows` cells of T, aligned as DuckDB's C++ reads it; the cell of a row with a value is
        // written
        unsafe { self.data.cast::<T>().add(row).read() }
    }

    /// The bytes of a VARCHAR cell, UTF-8 if DuckDB checked them
    ///
    /// # Safety
    ///
    /// The column is a VARCHAR, and the row has a value.
    pub(crate) unsafe fn bytes(&self, row: usize) -> &'a [u8] {
        assert!(row < self.rows, "row {row} of {}", self.rows);
        // SAFETY: a VARCHAR keeps a duckdb_string_t per row, in the chunk (not a copy: a short text is inside it)
        let string = unsafe { self.data.cast::<sys::duckdb_string_t>().add(row).cast_mut() };
        // SAFETY: the string of a row with a value: its length, and its bytes, inside it or in the chunk's heap, which
        // live as long as the chunk. DuckDB only reads it.
        unsafe {
            let length = sys::duckdb_string_t_length(*string) as usize;
            slice::from_raw_parts(sys::duckdb_string_t_data(string).cast(), length)
        }
    }
}

/// The cells of a column of a chunk, to write: the chunk's capacity of rows
pub(crate) struct ColumnMut<'a> {
    vector: sys::duckdb_vector,
    chunk: PhantomData<&'a mut Chunk>,
}

impl ColumnMut<'_> {
    /// Writes the cells of the first rows
    ///
    /// # Safety
    ///
    /// DuckDB keeps the cells of the column as `T`.
    pub(crate) unsafe fn write<T: Copy>(&mut self, cells: &[T]) {
        assert!(cells.len() <= vector_size(), "{} rows in a chunk", cells.len());
        // SAFETY: a vector
        let data = unsafe { sys::duckdb_vector_get_data(self.vector) };
        // SAFETY: an array of T with room for the chunk's capacity, aligned as DuckDB's C++ writes it, and another
        // array
        unsafe { ptr::copy_nonoverlapping(cells.as_ptr(), data.cast(), cells.len()) };
    }

    /// Writes the cells of the first rows, one at a time: the chunk's capacity at most
    ///
    /// # Safety
    ///
    /// DuckDB keeps the cells of the column as `T`.
    pub(crate) unsafe fn write_each<T>(&mut self, cells: impl Iterator<Item = T>) {
        // SAFETY: a vector
        let data = unsafe { sys::duckdb_vector_get_data(self.vector) }.cast::<T>();
        for (row, cell) in cells.take(vector_size()).enumerate() {
            // SAFETY: an array of T with room for the chunk's capacity, aligned as DuckDB's C++ writes it
            unsafe { data.add(row).write(cell) };
        }
    }

    /// Writes the bytes of a VARCHAR cell, which DuckDB copies
    ///
    /// # Safety
    ///
    /// The column is a VARCHAR.
    pub(crate) unsafe fn write_bytes(&mut self, row: usize, bytes: &[u8]) {
        assert!(row < vector_size(), "row {row} of a chunk");
        // SAFETY: a VARCHAR vector, a row within its capacity, and bytes with their length
        unsafe {
            sys::duckdb_unsafe_vector_assign_string_element_len(
                self.vector,
                row as u64,
                bytes.as_ptr().cast(),
                bytes.len() as u64,
            );
        }
    }

    /// Sets the bits of the first rows, 1 for a cell with a value, a word of 64 rows at a time
    pub(crate) fn write_valid(&mut self, words: &[u64]) {
        assert!(words.len() <= vector_size().div_ceil(64), "{} words of bits in a chunk", words.len());
        // SAFETY: a vector; its validity becomes a word per 64 rows of its capacity, ours to write
        unsafe {
            sys::duckdb_vector_ensure_validity_writable(self.vector);
            let valid = sys::duckdb_vector_get_validity(self.vector);
            ptr::copy_nonoverlapping(words.as_ptr(), valid, words.len());
        }
    }
}
