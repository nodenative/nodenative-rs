//! Where a record holds IDs of symbols: its [`SymbolIdOf`](crate::SymbolIdOf) fields, for the nodes that translate the
//! IDs of another process into their own

use super::fields::{Field, FieldType};
use super::info::RecordInfo;
use crate::symbol::SymbolId;

/// A [`SymbolIdOf`](crate::SymbolIdOf) field of a record type, or a fixed array of them: in the struct, or in each
/// element of an array. As `SymbolRefPlace` of the C++ nodenative.
#[derive(Clone, Copy, Debug)]
pub struct SymbolIdPlace {
    /// Of its first ID, in bytes: from the start of the struct, or of each element of the array
    pub offset: u32,
    /// IDs one after the other: 1, or the length of a fixed array of them
    pub count: u32,
    /// `None`: in the struct; else in each element of this array
    pub array: Option<u32>,
    /// The symbol type it names
    pub symbols: &'static RecordInfo,
}

impl RecordInfo {
    /// The [`SymbolIdOf`](crate::SymbolIdOf) fields of the struct, in the order of the fields, then those of the
    /// elements of each array; in the fields of the structs it holds too. As `symbolRefPlaces` of the C++ nodenative.
    pub fn symbol_id_places(&self) -> Vec<SymbolIdPlace> {
        let mut places = Vec::new();
        add_places(&mut places, self.fields, 0, None);
        for (k, array) in (0..).zip(self.arrays) {
            add_places(&mut places, array.fields.fields, 0, Some(k));
        }
        places
    }

    /// Calls `f(place, id)` for each ID of `places` ([`symbol_id_places`](Self::symbol_id_places)) in a record of
    /// this layout: one of this process, or one that [`check_received`](Self::check_received) accepted. `fixed_size`:
    /// the bytes of its struct to read. The IDs beyond it are not there, nor those beyond the size of an element (an
    /// older version), nor the arrays if it ends before their descriptors (a symbol filled up to a parent). Panics for
    /// a record shorter than `fixed_size`, or whose arrays go past its end.
    #[inline]
    pub fn symbol_ids(
        &self,
        places: &[SymbolIdPlace],
        record: &[u8],
        fixed_size: u32,
        mut f: impl FnMut(usize, SymbolId),
    ) {
        let mut record = record;
        self.symbol_id_offsets(places, &mut record, fixed_size, |record, place, at| {
            f(place, read_id(record, at));
            true
        });
    }

    /// Whether `f(place, id)` is true for each ID, as [`symbol_ids`](Self::symbol_ids) reads them: it stops at the
    /// first that isn't
    #[inline]
    pub fn all_symbol_ids(
        &self,
        places: &[SymbolIdPlace],
        record: &[u8],
        fixed_size: u32,
        mut f: impl FnMut(usize, SymbolId) -> bool,
    ) -> bool {
        let mut record = record;
        self.symbol_id_offsets(places, &mut record, fixed_size, |record, place, at| {
            f(place, read_id(record, at))
        })
    }

    /// The same as [`symbol_ids`](Self::symbol_ids), and each ID becomes the one `f` returns
    #[inline]
    pub fn map_symbol_ids(
        &self,
        places: &[SymbolIdPlace],
        record: &mut [u8],
        fixed_size: u32,
        mut f: impl FnMut(usize, SymbolId) -> SymbolId,
    ) {
        self.symbol_id_offsets(places, record, fixed_size, |record: &mut [u8], place, at| {
            let id = f(place, read_id(record, at));
            record[at..at + 8].copy_from_slice(&id.0.to_ne_bytes());
            true
        });
    }

    /// `f(record, place, offset)` for each ID of the places, at `offset` in the record, until it returns false: then
    /// false. The descriptor of an array is read when a place in its elements comes: a record without arrays reads
    /// none.
    #[inline(always)]
    fn symbol_id_offsets<B: AsRef<[u8]> + ?Sized>(
        &self,
        places: &[SymbolIdPlace],
        record: &mut B,
        fixed_size: u32,
        mut f: impl FnMut(&mut B, usize, usize) -> bool,
    ) -> bool {
        let arrays = self.has_descriptors(fixed_size);
        for (p, place) in places.iter().enumerate() {
            let (offset, count) = (place.offset as usize, place.count as usize);
            let end = u64::from(place.offset) + u64::from(place.count) * 8;
            match place.array {
                None if end <= u64::from(fixed_size) => {
                    for i in 0..count {
                        if !f(record, p, offset + i * 8) {
                            return false;
                        }
                    }
                }
                Some(k) if arrays => {
                    let dim = self.dim(record.as_ref(), k as usize);
                    if end > u64::from(dim.elem_size) {
                        continue; // an older element, without it
                    }
                    for e in 0..dim.count as usize {
                        let element = dim.offset as usize + e * dim.elem_size as usize;
                        for i in 0..count {
                            if !f(record, p, element + offset + i * 8) {
                                return false;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        true
    }
}

fn add_places(places: &mut Vec<SymbolIdPlace>, fields: &[Field], base: u32, array: Option<u32>) {
    for field in fields {
        match field.ty {
            FieldType::SymbolIdOf(symbols) => places.push(SymbolIdPlace {
                offset: base + field.offset,
                count: field.count,
                array,
                symbols: symbols(),
            }),
            FieldType::Record(inner) => {
                for i in 0..field.count {
                    add_places(places, inner.fields, base + field.offset + i * field.size, array);
                }
            }
            _ => {}
        }
    }
}

#[inline(always)]
fn read_id(record: &[u8], at: usize) -> SymbolId {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&record[at..at + 8]);
    SymbolId(u64::from_ne_bytes(bytes))
}
