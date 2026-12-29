//! The defaults of the fields of a struct: what a record converted from an older version gets in the fields that the
//! older version doesn't have. The macros compute them at compile time, into `T::DEFAULT` and
//! [`Fields::defaults`](super::Fields::defaults).

use bytemuck::Pod;

use super::fields::{Field, FieldType};
use crate::symbol::SymbolId;

/// The bytes of a struct of `N` bytes with these fields, each with the default of its type: 0, `SymbolId::UNDEFINED`
/// in a [`SymbolIdOf`](crate::SymbolIdOf), and the defaults of the structs it holds. The macros then set those of
/// `#[default(...)]`. Fields that are not in the list (their name starts with `_`) are 0.
pub const fn defaults<const N: usize>(fields: &[Field]) -> [u8; N] {
    let mut bytes = [0; N];
    let mut f = 0;
    while f < fields.len() {
        let field = &fields[f];
        let mut i = 0;
        while i < field.count as usize {
            let at = field.offset as usize + i * field.size as usize;
            match field.ty {
                FieldType::SymbolIdOf(_) => write(&mut bytes, at, &SymbolId::UNDEFINED.0.to_ne_bytes()),
                FieldType::Record(inner) => {
                    if let Some(inner) = inner.defaults {
                        write(&mut bytes, at, inner);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        f += 1;
    }
    bytes
}

/// Writes `value` at `at` in `bytes`
const fn write(bytes: &mut [u8], at: usize, value: &[u8]) {
    let mut i = 0;
    while i < value.len() {
        bytes[at + i] = value[i];
        i += 1;
    }
}

/// `None` for bytes that are all 0: a conversion then fills the new fields with 0, as for a type without defaults
pub const fn nonzero(bytes: &'static [u8]) -> Option<&'static [u8]> {
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != 0 {
            return Some(bytes);
        }
        i += 1;
    }
    None
}

/// The bytes of a value, or a value from its bytes
#[repr(C)]
union Bytes<T: Copy, const N: usize> {
    value: T,
    bytes: [u8; N],
}

/// A value of `T`, of `N` bytes, from its bytes
pub const fn from_bytes<T: Pod, const N: usize>(bytes: [u8; N]) -> T {
    assert!(size_of::<T>() == N, "the bytes of a value of the type");
    // SAFETY: T is Pod, of N bytes: any N bytes are a value of it
    unsafe { Bytes::<T, N> { bytes }.value }
}

/// The `N` bytes of a value of `T`
pub const fn to_bytes<T: Pod, const N: usize>(value: T) -> [u8; N] {
    assert!(size_of::<T>() == N, "the bytes of a value of the type");
    // SAFETY: T is Pod, of N bytes, without padding: its N bytes are all set
    unsafe { Bytes::<T, N> { value }.bytes }
}
