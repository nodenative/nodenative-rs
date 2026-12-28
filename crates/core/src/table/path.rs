//! A value that a path names in a record: through its arrays, and the symbols that its `SymbolIdOf` fields name

use std::sync::Arc;

use thiserror::Error;

use super::rows::RecordColumn;
use crate::record::{Dim, Field, FieldType, RecordInfo};
use crate::symbol::{SymbolId, SymbolStore, SymbolTables};
use crate::text::load_uint;

/// A path that a record doesn't have: `no field nope`, `levels: x is not an index`
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{0}")]
pub struct PathError(pub String);

/// A value of a record that a path names, as C++ `FieldPath`: a field, `price` or `inner.x`; an element of an array,
/// `levels[2]` (or `levels.2`, as the column of a CSV), of a fixed array or of the arrays of a vector record,
/// `legs[1].qty`; a field of the symbol that a [`SymbolIdOf`](crate::SymbolIdOf) names, `flow.max_qty`, through
/// several, `option.underlying.lot_size`, and in the arrays of a vector symbol, `flow.limits[1].qty`; or all the
/// elements of one array, `legs[].qty`. In a symbol, the fields of its parent go without the parent's name: `name`
/// for `h.name`. A `SymbolIdOf` at the end is a symbol of [`names`](Self::names).
///
/// NULL: an index past the elements of the array (those it has, for the arrays of a vector record), a `SymbolIdOf`
/// that names no symbol of its table ([`SymbolId::UNDEFINED`]), a field of a level that its symbol doesn't have filled
/// yet. With `[]`, each element that is NULL is.
///
/// It reads the symbols as they are when it reaches them: a version of a symbol never changes, so any thread can walk
/// a path while others fill the symbols.
#[derive(Clone, Debug)]
pub struct FieldPath {
    steps: Vec<Step>,
    field: &'static Field,
    names: Option<Arc<SymbolStore>>,
    many: bool,
    direct: bool,
}

#[derive(Clone, Debug)]
enum Step {
    /// Into the current struct
    Offset(usize),
    /// The symbol that the `SymbolIdOf` here names. `need`: the bytes of its struct that the rest of the path reads.
    Symbol { store: Arc<SymbolStore>, need: u32 },
    /// An element of an array of the record
    Element { index: u32, array: Array },
    /// Each element of an array
    All(Elements),
    /// An index past a fixed array
    Null,
}

/// An array of a vector record: which one, and where the descriptors of its arrays are
#[derive(Clone, Copy, Debug)]
struct Array {
    k: usize,
    dims_offset: u32,
}

impl Array {
    fn dim(self, record: &[u8]) -> Dim {
        let at = self.dims_offset as usize + self.k * size_of::<Dim>();
        bytemuck::pod_read_unaligned(&record[at..at + size_of::<Dim>()])
    }
}

#[derive(Clone, Copy, Debug)]
enum Elements {
    /// A fixed array, from `offset` in the current struct
    Fixed { offset: usize, count: u32, stride: u32 },
    /// An array of the record
    Record(Array),
}

impl FieldPath {
    /// The path of a value in the records of `info`. `tables`: those of the engine, for the symbols that the
    /// [`SymbolIdOf`](crate::SymbolIdOf) fields name. Refuses a path that the records don't have, and a `SymbolIdOf`
    /// on the way or at the end whose symbols have no table.
    pub fn new(info: &'static RecordInfo, path: &str, tables: &dyn SymbolTables) -> Result<Self, PathError> {
        if path.is_empty() {
            return Err(PathError("an empty path".into()));
        }
        let mut parser = Parser::new(info, tables);
        for segment in path.split('.') {
            parser.segment(path, segment).map_err(PathError)?;
        }
        parser.finish().map_err(PathError)
    }

    /// The path of a column of a record: its value, at its offset. Refuses a
    /// [`SymbolIdOf`](crate::SymbolIdOf) whose symbols have no table: the error is the name of their type.
    pub(super) fn of_column(column: &RecordColumn, tables: &dyn SymbolTables) -> Result<Self, &'static str> {
        let names = match column.field.ty {
            FieldType::SymbolIdOf(symbol_type) => Some(tables.find(symbol_type()).ok_or(symbol_type().name)?),
            _ => None,
        };
        Ok(Self {
            steps: vec![Step::Offset(column.at)],
            field: column.field,
            names,
            many: false,
            direct: true,
        })
    }

    /// The field of the value
    pub fn field(&self) -> &'static Field {
        self.field
    }

    /// With `[]`: all the elements of an array
    pub fn many(&self) -> bool {
        self.many
    }

    /// A [`SymbolIdOf`](crate::SymbolIdOf) value: the table of the symbols it names
    pub fn names(&self) -> Option<&Arc<SymbolStore>> {
        self.names.as_ref()
    }

    /// The value is always at [`offset`](Self::offset) in the record: a field of its struct, or an element of a fixed
    /// array
    pub fn direct(&self) -> bool {
        self.direct
    }

    /// Of a [`direct`](Self::direct) value
    pub fn offset(&self) -> usize {
        match self.steps.first() {
            Some(Step::Offset(offset)) => *offset,
            _ => 0,
        }
    }

    /// The value in `record`, a record of the path's type with its arrays: the bytes that hold it, the record or a
    /// symbol, and its offset in them; `None` for NULL. For a path without `[]`.
    ///
    /// # Panics
    ///
    /// For a record shorter than its struct.
    pub fn value<'a>(&'a self, record: &'a [u8]) -> Option<(&'a [u8], usize)> {
        let mut value = None;
        self.walk(0, record, 0, &mut |found| value = found);
        value
    }

    /// Each element of a path with `[]`, as [`value`](Self::value) gives it, in their order: `false`, and no element,
    /// when the path is NULL before the array.
    ///
    /// # Panics
    ///
    /// For a record shorter than its struct.
    pub fn elements<'a>(
        &'a self,
        record: &'a [u8],
        each: &mut impl FnMut(Option<(&'a [u8], usize)>),
    ) -> bool {
        self.walk(0, record, 0, each)
    }

    /// From step `from`, at `at` in `record`: `each` with the value, and true; false for NULL, without a call. After
    /// a step [`All`](Step::All), `each` for each element, `None` for those that are NULL.
    fn walk<'a>(
        &'a self,
        from: usize,
        mut record: &'a [u8],
        mut at: usize,
        each: &mut impl FnMut(Option<(&'a [u8], usize)>),
    ) -> bool {
        for (s, step) in self.steps.iter().enumerate().skip(from) {
            match step {
                Step::Offset(offset) => at += offset,
                Step::Null => return false,
                Step::Symbol { store, need } => {
                    let id = SymbolId(load_uint(record, at, 8));
                    // Filled first (acquire): the version that get() gives then has these fields. None for an ID that
                    // is not in the table, SymbolId::UNDEFINED too.
                    if store.filled(id).is_none_or(|filled| filled < *need) {
                        return false;
                    }
                    record = store.get(id).expect("below the size").bytes();
                    at = 0;
                }
                Step::Element { index, array } => {
                    let dim = array.dim(record);
                    let end = u64::from(dim.offset) + (u64::from(*index) + 1) * u64::from(dim.elem_size);
                    if *index >= dim.count || end > record.len() as u64 {
                        return false;
                    }
                    at = dim.offset as usize + *index as usize * dim.elem_size as usize;
                }
                Step::All(elements) => {
                    let (first, count, stride) = match *elements {
                        Elements::Fixed { offset, count, stride } => (at + offset, count, stride),
                        Elements::Record(array) => {
                            let dim = array.dim(record);
                            let end = u64::from(dim.offset) + u64::from(dim.count) * u64::from(dim.elem_size);
                            let count = if end <= record.len() as u64 { dim.count } else { 0 };
                            (dim.offset as usize, count, dim.elem_size)
                        }
                    };
                    for i in 0..count as usize {
                        if !self.walk(s + 1, record, first + i * stride as usize, each) {
                            each(None);
                        }
                    }
                    return true;
                }
            }
        }
        each(Some((record, at)));
        true
    }
}

/// Where a path is: in a struct, an array that needs an index (a fixed array, or one of the record), a
/// `SymbolIdOf`, or a value
#[derive(Clone, Copy, PartialEq)]
enum At {
    Struct,
    Array,
    Dim,
    Id,
    Value,
}

/// A path, read segment by segment into the steps of a [`FieldPath`]
struct Parser<'t> {
    tables: &'t dyn SymbolTables,
    steps: Vec<Step>,
    at: At,
    /// Of the current struct
    fields: &'static [Field],
    /// The current struct is a symbol, whose first field is a parent of this type: its fields go without its name
    parent: Option<&'static RecordInfo>,
    /// The record whose arrays the path may name
    dims: Option<&'static RecordInfo>,
    /// The last field named
    field: Option<&'static Field>,
    /// The array of `dims` named
    array: usize,
    /// From where the steps so far lead
    pos: usize,
    /// The step [`Symbol`](Step::Symbol) whose struct the path reads, the offset in that struct, and the end of what
    /// it reads there
    open: Option<usize>,
    abs: u32,
    end: u32,
    /// The path so far, for the errors
    done: String,
    many: bool,
}

/// A field that [`find_field`] found
struct Found {
    field: &'static Field,
    /// In the struct
    offset: u32,
    /// The parent of a symbol, its first field
    is_parent: bool,
    /// Of a parent: the parent of its own type
    parent: Option<&'static RecordInfo>,
}

/// A field of a struct by its name; in a symbol also one of its parent, the first field, at 0
fn find_field(fields: &'static [Field], name: &str, parent: Option<&'static RecordInfo>) -> Option<Found> {
    let parent_field = parent
        .and(fields.first())
        .filter(|field| field.offset == 0 && matches!(field.ty, FieldType::Record(_)));
    let grandparent = parent.and_then(|parent| parent.parent);
    if let Some(field) = fields.iter().find(|field| field.name == name) {
        let is_parent = parent_field.is_some_and(|parent| std::ptr::eq(parent, field));
        return Some(Found { field, offset: field.offset, is_parent, parent: grandparent });
    }
    let FieldType::Record(inner) = parent_field?.ty else { unreachable!("a struct") };
    find_field(inner.fields, name, grandparent)
}

fn is_an_array(done: &str) -> String {
    format!("{done} is an array: name an element, {done}[1], or all of them, {done}[]")
}

impl<'t> Parser<'t> {
    fn new(info: &'static RecordInfo, tables: &'t dyn SymbolTables) -> Self {
        Self {
            tables,
            steps: Vec::new(),
            at: At::Struct,
            fields: info.fields,
            parent: info.parent,
            dims: (!info.arrays.is_empty()).then_some(info),
            field: None,
            array: 0,
            pos: 0,
            open: None,
            abs: 0,
            end: 0,
            done: String::new(),
            many: false,
        }
    }

    /// The steps so far lead to `pos`
    fn offset(&mut self) {
        if self.pos != 0 {
            match self.steps.last_mut() {
                Some(Step::Offset(offset)) => *offset += self.pos,
                _ => self.steps.push(Step::Offset(self.pos)),
            }
            self.pos = 0;
        }
    }

    /// The struct of the symbol is read up to here
    fn close(&mut self) {
        if let Some(open) = self.open.take()
            && let Step::Symbol { need, .. } = &mut self.steps[open]
        {
            *need = self.end;
        }
    }

    fn reads(&mut self, from: u32, size: u32) {
        if self.open.is_some() {
            self.end = self.end.max(from + size);
        }
    }

    fn table_of(&self, field: &Field) -> Result<Arc<SymbolStore>, String> {
        let FieldType::SymbolIdOf(symbol_type) = field.ty else { unreachable!("a SymbolIdOf") };
        self.tables.find(symbol_type()).ok_or_else(|| {
            format!("{} names symbols of {}, which have no table here", self.done, symbol_type().name)
        })
    }

    /// At the element of the array just named, or the field itself
    fn value(&mut self, field: &'static Field) {
        self.at = match field.ty {
            FieldType::Record(inner) => {
                self.fields = inner.fields;
                At::Struct
            }
            FieldType::SymbolIdOf(_) => At::Id,
            _ => At::Value,
        };
    }

    /// An index of the array just named, `[]` for all
    fn index(&mut self, text: &str) -> Result<(), String> {
        let all = text.is_empty();
        let digits = text.bytes().all(|c| c.is_ascii_digit());
        let index = match text.parse::<u32>() {
            Ok(index) if digits => index,
            _ if all => 0,
            _ => return Err(format!("{}: {text} is not an index", self.done)),
        };
        if all && self.many {
            return Err(format!("{}: one [] in a path", self.done));
        }
        self.many |= all;
        match self.at {
            At::Array => {
                let field = self.field.expect("an array is a field");
                if all {
                    let elements =
                        Elements::Fixed { offset: self.pos, count: field.count, stride: field.size };
                    self.steps.push(Step::All(elements));
                    self.pos = 0;
                } else if index >= field.count {
                    self.steps.push(Step::Null); // past the array
                } else {
                    self.pos += index as usize * field.size as usize;
                    self.abs += index * field.size;
                }
                (self.parent, self.dims) = (None, None);
                self.value(field);
            }
            At::Dim => {
                self.offset();
                self.close(); // the elements are after the struct
                let dims = self.dims.expect("a record with arrays");
                let array = Array { k: self.array, dims_offset: dims.dims_offset };
                self.steps.push(if all {
                    Step::All(Elements::Record(array))
                } else {
                    Step::Element { index, array }
                });
                self.fields = dims.arrays[self.array].fields.fields;
                (self.parent, self.dims, self.field) = (None, None, None);
                self.at = At::Struct;
            }
            _ => return Err(format!("{} is not an array", self.done)),
        }
        Ok(())
    }

    /// The next segment of `path`: `name`, `name[i]`, `name[]`, or `i` after an array, as in the columns of a CSV
    fn segment(&mut self, path: &str, segment: &str) -> Result<(), String> {
        let not_a_segment = || format!("{path}: a segment is name, name[i] or name[]");
        let (name, element) = match segment.find('[') {
            None => (segment, None),
            Some(bracket) => {
                let element = segment[bracket + 1..].strip_suffix(']').filter(|inner| !inner.contains('['));
                match element {
                    Some(element) if bracket > 0 => (&segment[..bracket], Some(element)),
                    _ => return Err(not_a_segment()),
                }
            }
        };
        if !name.is_empty() && name.bytes().all(|c| c.is_ascii_digit()) {
            if element.is_some() || self.done.is_empty() {
                return Err(format!("{path}: {name} is not a field"));
            }
            self.index(name)?;
            self.done.push('.');
            self.done.push_str(name);
            return Ok(());
        }
        if name.is_empty() {
            return Err(format!("{path}: an empty field"));
        }
        if self.at == At::Id {
            // The symbol it names
            let store = self.table_of(self.field.expect("a SymbolIdOf is a field"))?;
            self.offset();
            self.close();
            let info = store.info();
            self.open = Some(self.steps.len());
            self.steps.push(Step::Symbol { store, need: 0 });
            (self.abs, self.end) = (0, 0);
            self.fields = info.fields;
            self.parent = info.parent;
            self.dims = (!info.arrays.is_empty()).then_some(info);
            self.at = At::Struct;
        }
        match self.at {
            At::Array | At::Dim => return Err(is_an_array(&self.done)),
            At::Value => return Err(format!("{} is a value: it has no field {name}", self.done)),
            _ => {}
        }
        if let Some(found) = find_field(self.fields, name, self.parent) {
            let field = found.field;
            self.field = Some(field);
            self.pos += found.offset as usize;
            self.abs += found.offset;
            self.reads(self.abs, field.size * field.count);
            if found.is_parent {
                self.parent = found.parent; // keeps the arrays of the record
            } else {
                (self.parent, self.dims) = (None, None);
            }
            if field.count > 1 {
                self.at = At::Array;
            } else {
                self.value(field);
            }
        } else if let Some(k) =
            self.dims.and_then(|dims| dims.arrays.iter().position(|array| array.name == name))
        {
            self.array = k;
            self.at = At::Dim;
        } else if self.done.is_empty() {
            return Err(format!("no field {name}"));
        } else {
            return Err(format!("{} has no field {name}", self.done));
        }
        if !self.done.is_empty() {
            self.done.push('.');
        }
        self.done.push_str(name);
        if let Some(element) = element {
            self.index(element)?;
            self.done.push('[');
            self.done.push_str(element);
            self.done.push(']');
        }
        Ok(())
    }

    fn finish(mut self) -> Result<FieldPath, String> {
        let names = match self.at {
            At::Struct => return Err(format!("{} is a struct: name one of its fields", self.done)),
            At::Array | At::Dim => return Err(is_an_array(&self.done)),
            At::Id => Some(self.table_of(self.field.expect("a SymbolIdOf is a field"))?),
            At::Value => None,
        };
        self.offset();
        self.close();
        let direct = matches!(self.steps[..], [] | [Step::Offset(_)]);
        let field = self.field.expect("a value is a field");
        Ok(FieldPath { steps: self.steps, field, names, many: self.many, direct })
    }
}
