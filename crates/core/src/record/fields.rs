use bytemuck::Pod;

use crate::record::RecordInfo;
use crate::symbol::{Symbol, SymbolId, SymbolIdOf};

/// What a field holds, for the text forms of records
#[derive(Clone, Copy, Debug)]
pub enum FieldType {
    /// A signed integer of 1, 2, 4 or 8 bytes
    Int,
    /// An unsigned integer of 1, 2, 4 or 8 bytes
    UInt,
    /// `f32` or `f64`
    Float,
    /// A `[u8; N]` marked `#[text]`: UTF-8 up to its first 0
    Text,
    /// An `i64` marked `#[timestamp]`: nanoseconds since the Unix epoch
    Timestamp,
    /// An `i64` marked `#[duration]`: nanoseconds
    Duration,
    /// A struct declared with `#[element]`, `#[message]` or `#[symbol]`
    Record(&'static Fields),
    /// A [`SymbolIdOf`]: the ID of a symbol of this type, 8 bytes. A function, so that a symbol can name its own table.
    SymbolIdOf(fn() -> &'static RecordInfo),
}

impl PartialEq for FieldType {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Record(a), Self::Record(b)) => a == b,
            // The types they name: two functions may give one type, and one function may have two addresses
            (Self::SymbolIdOf(a), Self::SymbolIdOf(b)) => (a().id, a().version) == (b().id, b().version),
            _ => std::mem::discriminant(self) == std::mem::discriminant(other),
        }
    }
}

/// One field of a record: a value, or an array of one dimension of them
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Field {
    pub name: &'static str,
    /// In bytes, from the start of the struct
    pub offset: u32,
    /// Of one value: the whole array for a [`Text`](FieldType::Text)
    pub size: u32,
    /// 1, or the length of an array of values
    pub count: u32,
    pub ty: FieldType,
}

/// The fields of a struct that have a text form, in their order: all but those whose name starts with `_`. The macros
/// make them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fields {
    /// Of the Rust struct, e.g. `BookLevel`
    pub name: &'static str,
    pub fields: &'static [Field],
    /// The bytes of the struct with the defaults of its fields, `T::DEFAULT`: those of `#[default(...)]`,
    /// `SymbolId::UNDEFINED` in a [`SymbolIdOf`], else 0. `None` when they are all 0.
    pub defaults: Option<&'static [u8]>,
}

/// A type whose values have a text form: integers, `f32`, `f64`, [`SymbolId`], [`SymbolIdOf`], the structs of the
/// record macros, and arrays of one dimension of them. Each field of a record has one, or a name that starts with `_`.
#[diagnostic::on_unimplemented(
    message = "a field of type `{Self}` has no text form",
    note = "use a number, a struct declared with #[element], or start the name of the field with _"
)]
pub trait TextForm: Pod {
    /// The field, without its name and offset
    const FIELD: Field;
}

impl Field {
    /// A field of type `T` at `offset` in its struct
    pub const fn of<T: TextForm>(name: &'static str, offset: usize) -> Self {
        assert!(offset < u32::MAX as usize, "a record has a size, in 32 bits");
        Self { name, offset: offset as u32, ..T::FIELD }
    }

    /// The field of a struct with these fields
    pub const fn record<T: Pod>(fields: &'static Fields) -> Self {
        Self { name: "", offset: 0, size: size_of::<T>() as u32, count: 1, ty: FieldType::Record(fields) }
    }

    /// `#[text]`: the array of bytes is a text
    pub const fn text(self) -> Self {
        assert!(
            matches!(self.ty, FieldType::UInt) && self.size == 1 && self.count > 1,
            "#[text] is for a [u8; N]"
        );
        Self { size: self.count, count: 1, ty: FieldType::Text, ..self }
    }

    /// `#[timestamp]`: nanoseconds since the Unix epoch
    pub const fn timestamp(self) -> Self {
        assert!(matches!(self.ty, FieldType::Int) && self.size == 8, "#[timestamp] is for an i64");
        Self { ty: FieldType::Timestamp, ..self }
    }

    /// `#[duration]`: nanoseconds
    pub const fn duration(self) -> Self {
        assert!(matches!(self.ty, FieldType::Int) && self.size == 8, "#[duration] is for an i64");
        Self { ty: FieldType::Duration, ..self }
    }

    /// The fields of a struct: those of a [`Record`](FieldType::Record), else empty
    pub const fn fields(&self) -> Option<&'static Fields> {
        match self.ty {
            FieldType::Record(fields) => Some(fields),
            _ => None,
        }
    }

    /// The symbol type that a [`SymbolIdOf`](FieldType::SymbolIdOf) names, else `None`
    pub fn symbol(&self) -> Option<&'static RecordInfo> {
        match self.ty {
            FieldType::SymbolIdOf(symbol_type) => Some(symbol_type()),
            _ => None,
        }
    }
}

macro_rules! scalars {
    ($ty:ident: $($t:ty),*) => {$(
        impl TextForm for $t {
            const FIELD: Field =
                Field { name: "", offset: 0, size: size_of::<$t>() as u32, count: 1, ty: FieldType::$ty };
        }
    )*};
}
scalars!(Int: i8, i16, i32, i64);
scalars!(UInt: u8, u16, u32, u64, SymbolId);
scalars!(Float: f32, f64);

impl<T: Symbol + ?Sized + 'static> TextForm for SymbolIdOf<T> {
    const FIELD: Field = Field {
        name: "",
        offset: 0,
        size: 8,
        count: 1,
        ty: FieldType::SymbolIdOf(SymbolIdOf::<T>::symbol_type),
    };
}

impl<T: TextForm, const N: usize> TextForm for [T; N] {
    const FIELD: Field = {
        assert!(T::FIELD.count == 1, "arrays of one dimension only");
        assert!(N < u32::MAX as usize);
        Field { count: N as u32, ..T::FIELD }
    };
}
