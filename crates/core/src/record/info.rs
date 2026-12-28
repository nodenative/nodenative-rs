use std::fmt;

use bytemuck::{Pod, Zeroable};

use super::convert::convert;
use super::fields::{Field, Fields, TextForm};
use crate::symbol::SymbolKey;

/// The most arrays a record can have
pub const MAX_ARRAYS: usize = 8;
/// The most levels of a symbol type that another process reads
pub const MAX_SYMBOL_LEVELS: usize = 16;

/// The ID of a record type: the 64-bit FNV-1a hash of its name, never 0. The same in every process, and in the C++
/// nodenative, so it can be sent with the data. The registry refuses two names with the same ID.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Pod, Zeroable)]
pub struct RecordId(pub u64);

impl RecordId {
    pub const fn of(name: &str) -> Self {
        let bytes = name.as_bytes();
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        let mut i = 0;
        while i < bytes.len() {
            hash = (hash ^ bytes[i] as u64).wrapping_mul(0x0100_0000_01b3);
            i += 1;
        }
        Self(if hash == 0 { 1 } else { hash })
    }
}

/// Where an array of a record is. `offset` is in bytes, from the start of the record.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct Dim {
    pub offset: u32,
    pub count: u32,
    pub capacity: u32,
    pub elem_size: u32,
}

/// An array of a record type
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ArrayInfo {
    pub name: &'static str,
    pub elem_size: u32,
    /// Of the element
    pub fields: &'static Fields,
}

impl ArrayInfo {
    /// An array of elements `E`, a struct declared with `#[element]`
    pub const fn of<E: TextForm>(name: &'static str) -> Self {
        assert!(size_of::<E>() > 0, "an element has a size");
        assert!(align_of::<E>() <= 8, "elements are aligned to 8 bytes at most");
        let Some(fields) = E::FIELD.fields() else {
            panic!("an element is a struct declared with #[element]")
        };
        Self { name, elem_size: size_of::<E>() as u32, fields }
    }
}

/// A level of a symbol type: the type, then its parent (its first field), up to the root
/// ([`symbol_levels`](RecordInfo::symbol_levels)). Each is the start of the struct before it. Another process gives
/// those of its table (network: in the Hello), so that a table of another level of the hierarchy reads its symbols.
/// As `SymbolLevel` of the C++ nodenative, and its bytes.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct SymbolLevel {
    pub type_id: RecordId,
    pub version: u32,
    /// Of its struct
    pub size: u32,
}

const _: () = assert!(size_of::<SymbolLevel>() == 16);

/// The `upgrade()` of a message type, `#[message(..., upgrade)]`: sets the fields of a record converted from an older
/// version that the older version doesn't have. Its arguments are the bytes of the record, in the layout of the type
/// and aligned to 8 (it panics otherwise), and the older version.
///
/// ```
/// # extern crate nodenative_core as nodenative;
/// use nodenative::{Record, message};
///
/// #[message("trading.Order", version = 1)]
/// struct OrderMsg { order_id: u64 }
///
/// #[message("trading.Order", version = 2, upgrade)]
/// struct OrderV2Msg { order_id: u64, flags: u32, _pad0: u32 }
///
/// impl OrderV2Msg {
///     fn upgrade(&mut self, from_version: u32) {
///         self.flags = 1; // version 1 orders are all of this kind
///     }
/// }
///
/// let mut out = [0_u64; 2];
/// let order = OrderMsg { order_id: 7 };
/// OrderV2Msg::INFO.convert_from(8, 1, order.raw().bytes(), bytemuck::cast_slice_mut(&mut out));
/// assert_eq!(out, [7, 1]);
/// ```
///
/// A type with `upgrade` has the function:
///
/// ```compile_fail
/// # extern crate nodenative_core as nodenative;
/// #[nodenative::message("trading.Order", version = 2, upgrade)]
/// struct OrderV2Msg { order_id: u64, flags: u32, _pad0: u32 }
/// ```
///
/// Symbols have none: a node reads them in its own version, which a table of a newer one fills.
///
/// ```compile_fail
/// # extern crate nodenative_core as nodenative;
/// #[nodenative::symbol("equity.Stock", version = 2, upgrade)]
/// struct StockSym { name: u64 }
/// impl StockSym { fn upgrade(&mut self, _: u32) {} }
/// ```
pub type Upgrade = fn(record: &mut [u8], from_version: u32);

/// The layout of one version of a record type. The macros make it, as a constant.
#[derive(Clone, Copy, Debug)]
pub struct RecordInfo {
    pub id: RecordId,
    pub name: &'static str,
    pub version: u32,
    /// Of the struct, without its arrays
    pub size: u32,
    pub align: u32,
    /// Where the descriptors of the arrays are in the struct
    pub dims_offset: u32,
    pub arrays: &'static [ArrayInfo],
    /// Those of the struct that have a text form, without the arrays
    pub fields: &'static [Field],
    /// A derived symbol: the layout of its first field
    pub parent: Option<&'static RecordInfo>,
    /// A symbol: the type whose `Eq` and `Hash` tell symbols apart
    pub identity: Option<RecordId>,
    /// A symbol: its identity's `Hash` and `Eq`, on bytes
    pub key: Option<SymbolKey>,
    /// A message with `upgrade()`, called after a conversion from an older version
    pub upgrade: Option<Upgrade>,
    /// A message: the bytes of its struct with the defaults of its fields, which a record converted from an older
    /// version gets in the fields that the older version doesn't have ([`Fields::defaults`]). `None`: 0, as for a
    /// symbol, whose fields that its table hasn't filled stay 0.
    pub defaults: Option<&'static [u8]>,
}

impl RecordInfo {
    pub const fn of<T: Pod>(name: &'static str, version: u32) -> Self {
        assert!(align_of::<T>() <= 8, "a record is aligned to 8 bytes at most");
        assert!(size_of::<T>() > 0 && size_of::<T>() < u32::MAX as usize, "a record has a size, in 32 bits");
        Self {
            id: RecordId::of(name),
            name,
            version,
            size: size_of::<T>() as u32,
            align: align_of::<T>() as u32,
            dims_offset: 0,
            arrays: &[],
            fields: &[],
            parent: None,
            identity: None,
            key: None,
            upgrade: None,
            defaults: None,
        }
    }

    pub const fn with_arrays(mut self, dims_offset: usize, arrays: &'static [ArrayInfo]) -> Self {
        assert!(!arrays.is_empty(), "inherit_arrays: the parent has no arrays");
        assert!(arrays.len() <= MAX_ARRAYS, "a record has 8 arrays at most");
        assert!(
            self.size.is_multiple_of(8),
            "a record with arrays has a multiple of 8 bytes: add a padding field"
        );
        assert!(dims_offset.is_multiple_of(align_of::<Dim>()));
        self.dims_offset = dims_offset as u32;
        self.arrays = arrays;
        self
    }

    pub const fn with_upgrade(mut self, upgrade: Upgrade) -> Self {
        self.upgrade = Some(upgrade);
        self
    }

    /// The defaults of the fields of a message, the bytes of its struct ([`Fields::defaults`])
    pub const fn with_defaults(mut self, defaults: Option<&'static [u8]>) -> Self {
        if let Some(defaults) = defaults {
            assert!(defaults.len() == self.size as usize, "the defaults of the fields of the struct");
        }
        self.defaults = defaults;
        self
    }

    pub const fn with_fields(mut self, fields: &'static [Field]) -> Self {
        self.fields = fields;
        self
    }

    pub const fn with_parent(mut self, parent: &'static RecordInfo) -> Self {
        if !parent.arrays.is_empty() {
            assert!(!self.arrays.is_empty(), "the parent has arrays: add inherit_arrays");
            assert!(self.dims_offset == parent.dims_offset, "only one type of a hierarchy declares arrays");
        }
        self.parent = Some(parent);
        self
    }

    pub const fn with_identity(mut self, identity: RecordId, key: SymbolKey) -> Self {
        self.identity = Some(identity);
        self.key = Some(key);
        self
    }

    /// Bytes for a record with these capacities, one for each array. `None` for another number of capacities, or a
    /// record of 4 GB or more.
    pub fn required_size(&self, capacities: &[u32]) -> Option<usize> {
        if capacities.len() != self.arrays.len() {
            return None;
        }
        let mut size = u64::from(self.size).next_multiple_of(8);
        for (array, &capacity) in self.arrays.iter().zip(capacities) {
            // Can't overflow: size has 32 bits here, and the product of two u32 leaves room for it in 64
            size += (u64::from(capacity) * u64::from(array.elem_size)).checked_next_multiple_of(8)?;
            if size > u64::from(u32::MAX) {
                return None;
            }
        }
        usize::try_from(size).ok()
    }

    /// Gives the struct of a record, its first [`size`](Self::size) bytes, the defaults of its fields:
    /// [`defaults`](Self::defaults), else 0. Panics for a record shorter than the struct.
    #[inline]
    pub fn set_defaults(&self, record: &mut [u8]) {
        let record = &mut record[..self.size as usize];
        match self.defaults {
            Some(defaults) => record.copy_from_slice(defaults),
            None => record.fill(0),
        }
    }

    /// The defaults of the elements of the array `k`, as [`defaults`](Self::defaults) are those of the struct
    /// ([`Fields::defaults`] of the element): `None` for a symbol, whose fields that its table hasn't filled stay 0.
    /// Panics for an array that the type doesn't have.
    #[inline]
    pub fn element_defaults(&self, k: usize) -> Option<&'static [u8]> {
        if self.identity.is_some() { None } else { self.arrays[k].fields.defaults }
    }

    /// Gives a record the defaults of its fields ([`set_defaults`](Self::set_defaults)), 0 after the struct, and
    /// places its arrays, empty, with these capacities: a buffer to read a record into, e.g. with
    /// [`from_json`](crate::text::from_json). Panics for another number of capacities, or a buffer smaller than
    /// [`required_size`](Self::required_size).
    pub fn init_record(&self, record: &mut [u8], capacities: &[u32]) {
        let size = self.required_size(capacities).expect("a capacity for each array, below 4 GB");
        assert!(record.len() >= size, "{} bytes, a record {self} needs {size}", record.len());
        self.set_defaults(record);
        record[self.size as usize..].fill(0);
        let mut offset = self.size.next_multiple_of(8);
        for (k, (array, &capacity)) in self.arrays.iter().zip(capacities).enumerate() {
            let dim = Dim { offset, count: 0, capacity, elem_size: array.elem_size };
            let at = self.dims_offset as usize + k * size_of::<Dim>();
            record[at..at + size_of::<Dim>()].copy_from_slice(bytemuck::bytes_of(&dim));
            // Below 4 GB: required_size checked it
            offset += (capacity * array.elem_size).next_multiple_of(8);
        }
    }

    /// Bytes for a copy of `record`, which has this layout, with its arrays compacted: capacity = count. A multiple of 8.
    #[inline]
    pub fn compact_size(&self, record: &[u8]) -> usize {
        let mut size = (self.size as usize).next_multiple_of(8);
        for (k, array) in self.arrays.iter().enumerate() {
            size += (self.dim(record, k).count as usize * array.elem_size as usize).next_multiple_of(8);
        }
        size
    }

    /// Copies `record`, which has this layout, with its arrays compacted. `out` has
    /// [`compact_size`](Self::compact_size) bytes. Panics for a record or `out` that is too small.
    #[inline]
    pub fn compact(&self, record: &[u8], out: &mut [u8]) {
        convert(self.size as usize, self, record, out);
    }

    /// The descriptor of an array of a record. They are at the same place in all versions. Panics for a record too
    /// small to have them: see [`check_received`](Self::check_received).
    #[inline(always)]
    pub fn dim(&self, record: &[u8], array: usize) -> Dim {
        let at = self.dims_offset as usize + array * size_of::<Dim>();
        bytemuck::pod_read_unaligned(&record[at..at + size_of::<Dim>()])
    }

    /// Whether bytes from outside the process (the network, shared memory) are a record of this type that a struct of
    /// `from_size` bytes wrote, in any version: aligned to 8, at least `from_size` bytes, and each array descriptor
    /// inside the bytes, after the struct. Then [`read_as_is`](Self::read_as_is) or
    /// [`convert_from`](Self::convert_from) can read it. As `validRecord` of the C++ nodenative.
    pub fn check_received(&self, from_size: u32, record: &[u8]) -> bool {
        let from_size = u64::from(from_size);
        if !record.as_ptr().cast::<u64>().is_aligned()
            || (record.len() as u64) < from_size
            || (!self.arrays.is_empty() && from_size < self.descriptors_end())
        {
            return false;
        }
        (0..self.arrays.len()).all(|k| {
            let dim = self.dim(record, k);
            dim.count <= dim.capacity
                && dim.elem_size != 0
                && dim.offset.is_multiple_of(8)
                && u64::from(dim.offset) >= from_size
                && u64::from(dim.offset) + u64::from(dim.count) * u64::from(dim.elem_size)
                    <= record.len() as u64
        })
    }

    /// Whether a reader of this version can read a record that [`check_received`](Self::check_received) accepted as it
    /// is: a struct of the same or a newer version, and elements at least as large
    pub fn read_as_is(&self, from_size: u32, record: &[u8]) -> bool {
        from_size >= self.size
            && (0..self.arrays.len()).all(|k| self.dim(record, k).elem_size >= self.arrays[k].elem_size)
    }

    /// Copies a record that [`check_received`](Self::check_received) accepted, written by a struct of `from_size`
    /// bytes, in this layout: fields it doesn't have get their [`defaults`](Self::defaults) (those of the elements of
    /// the arrays too), those it has in addition are dropped, arrays are compacted. Then, if `from_version` is older,
    /// the `upgrade()` of this type sets its new fields, with the arrays in place.
    /// `out` has at least [`required_size`](Self::required_size) with the counts of its arrays, and is aligned to 8 if
    /// the type has `upgrade()`: it panics otherwise. Returns the size.
    #[inline]
    pub fn convert_from(&self, from_size: u32, from_version: u32, record: &[u8], out: &mut [u8]) -> usize {
        let size = convert(from_size as usize, self, record, out);
        if from_version < self.version
            && let Some(upgrade) = self.upgrade
        {
            upgrade(&mut out[..size], from_version);
        }
        size
    }

    /// Whether a reader of `to` can read a record written as `self` as it is: `self` is the same or a newer version
    pub fn reads_as(&self, to: &RecordInfo) -> bool {
        self.size >= to.size
            && self.align >= to.align
            && self.arrays.len() == to.arrays.len()
            && self.dims_offset == to.dims_offset
            && self.arrays.iter().zip(to.arrays).all(|(from, to)| from.elem_size >= to.elem_size)
    }

    /// Whether both describe the same version with the same layout
    pub fn same_layout(&self, other: &RecordInfo) -> bool {
        self.id == other.id
            && self.version == other.version
            && self.size == other.size
            && self.align == other.align
            && self.arrays == other.arrays
    }

    /// Whether the first `size` bytes of a record hold the descriptors of its arrays: those of the type that declares
    /// them, or of a type derived from it. A parent's struct has none; a type without arrays neither.
    pub fn has_descriptors(&self, size: u32) -> bool {
        !self.arrays.is_empty() && u64::from(size) >= self.descriptors_end()
    }

    /// Where the descriptors of the arrays end in the struct
    fn descriptors_end(&self) -> u64 {
        u64::from(self.dims_offset) + (self.arrays.len() * size_of::<Dim>()) as u64
    }

    /// The level of a symbol, itself or one of its parents, with this type
    pub fn level(&self, id: RecordId) -> Option<&RecordInfo> {
        self.levels().find(|info| info.id == id)
    }

    /// Itself, then its parent, up to the root
    fn levels(&self) -> impl Iterator<Item = &RecordInfo> {
        std::iter::successors(Some(self), |info| info.parent)
    }

    /// The levels of a symbol type, from itself to the root, as another process reads them
    pub fn symbol_levels(&self) -> Vec<SymbolLevel> {
        self.levels()
            .map(|info| SymbolLevel { type_id: info.id, version: info.version, size: info.size })
            .collect()
    }

    /// The index in [`symbol_levels`](Self::symbol_levels) of the type whose `Hash` and `Eq` tell the symbols apart
    /// ([`identity`](Self::identity))
    pub fn identity_level(&self) -> u32 {
        self.levels().take_while(|level| Some(level.id) != self.identity).count() as u32
    }

    /// The bytes at the start of a symbol of another process's table, of the levels `theirs`, that a table of this type
    /// reads: the struct of the most detailed type both have, in the smaller of their two versions. `identity`: the
    /// type that tells their symbols apart, `None` when unknown (that of the common type here). 0 when they have no
    /// type in common, or tell symbols apart with another type than this one: a table would merge symbols that the
    /// other keeps apart, or keep apart those it merges. As `commonPrefix` of the C++ nodenative.
    pub fn common_prefix(&self, theirs: &[SymbolLevel], identity: Option<RecordId>) -> u32 {
        let Some((level, same)) = theirs.iter().find_map(|level| Some((level, self.level(level.type_id)?)))
        else {
            return 0;
        };
        // The most detailed type both have. Its identity is ours unless our type has its own, below it.
        if same.identity != self.identity || identity.is_some_and(|identity| Some(identity) != self.identity)
        {
            return 0;
        }
        level.size.min(same.size)
    }

    /// Why two layouts can't be versions of one type: one ID with two names, different arrays or parents, a newer
    /// version that doesn't only add fields at the end. `None` if they can, or are two types.
    pub fn conflict(&self, other: &RecordInfo) -> Option<String> {
        let (a, b) = (self, other);
        if a.id != b.id {
            return None;
        }
        if a.name != b.name {
            return Some(format!("same ID, different types: {a} and {b}"));
        }
        if a.arrays.len() != b.arrays.len() || a.dims_offset != b.dims_offset {
            return Some(format!("versions with different arrays: {a} and {b}"));
        }
        let same_parent = match (a.parent, b.parent) {
            (None, None) => true,
            (Some(a), Some(b)) => a.same_layout(b),
            _ => false,
        };
        if !same_parent {
            let parent =
                |info: &RecordInfo| info.parent.map_or("no parent".into(), |p| format!("parent {p}"));
            return Some(format!(
                "versions of a derived type must have the same parent, the fields after it would move: {a} has {}, \
                 {b} has {}",
                parent(a),
                parent(b)
            ));
        }
        let (older, newer) = if a.version <= b.version { (a, b) } else { (b, a) };
        let fits =
            if older.version == newer.version { older.same_layout(newer) } else { newer.reads_as(older) };
        (!fits).then(|| format!("a newer version must only add fields at the end: {older} and {newer}"))
    }
}

/// `trading.Order version 1 (24 bytes)`
impl fmt::Display for RecordInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} version {} ({} bytes)", self.name, self.version, self.size)
    }
}
