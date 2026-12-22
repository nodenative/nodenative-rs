use std::fmt;
use std::hash::{BuildHasher, Hash};

use foldhash::fast::FixedState;

use super::SymbolHeader;

/// The hash of an identity, the same for [`SymbolTable`](super::SymbolTable) and [`SymbolKey`]
#[inline]
pub(super) fn hash_identity<I: Hash + ?Sized>(identity: &I) -> u64 {
    FixedState::default().hash_one(identity)
}

/// What tells the symbols of a type apart, on their bytes: the `Hash` and `Eq` of its identity. For symbols whose
/// Rust type the code doesn't know, e.g. those another process sends. `#[symbol]` makes it, in
/// [`RecordInfo::key`](crate::RecordInfo::key).
#[derive(Clone, Copy)]
pub struct SymbolKey {
    hash: fn(&[u8]) -> u64,
    equal: fn(&[u8], &[u8]) -> bool,
}

/// The struct of a symbol at the start of its bytes. Panics if they are too short or not aligned.
fn header<H: SymbolHeader>(bytes: &[u8]) -> &H {
    bytemuck::from_bytes(&bytes[..size_of::<H>()])
}

impl SymbolKey {
    /// Of the symbol type whose struct is `H`
    pub const fn of<H: SymbolHeader>() -> Self {
        Self {
            hash: |bytes| hash_identity(header::<H>(bytes).identity()),
            equal: |a, b| header::<H>(a).identity() == header::<H>(b).identity(),
        }
    }

    /// The hash of a symbol, as [`SymbolTable`](super::SymbolTable) computes it. `bytes` start with the struct of the
    /// type, aligned to 8: panics otherwise.
    pub fn hash(&self, bytes: &[u8]) -> u64 {
        (self.hash)(bytes)
    }

    /// Whether two symbols have the same identity. Both start with the struct of the type, aligned to 8: panics
    /// otherwise.
    pub fn equal(&self, a: &[u8], b: &[u8]) -> bool {
        (self.equal)(a, b)
    }
}

impl fmt::Debug for SymbolKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SymbolKey")
    }
}
