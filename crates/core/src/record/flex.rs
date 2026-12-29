use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut, Index};
use std::ptr::{self, NonNull};

use bytemuck::Pod;

use super::{Dim, RawRecord, Record, RecordInfo};

/// A struct with arrays: the header of a [`Flex`].
///
/// # Safety
/// `INFO` has at least one array, and the descriptors are where it says. The macros implement it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no arrays",
    note = "use `{Self}` itself instead of `Flex<{Self}>`"
)]
pub unsafe trait ArrayHeader: Pod {
    /// The type that declares the arrays: `Self`, or the parent of a symbol with `inherit_arrays`
    type Owner;
    const INFO: &'static RecordInfo;
}

/// A record with arrays: the struct `H`, and after it the memory of its arrays, in one block.
///
/// It is Rust's form of a C struct with a flexible array member: the last field has no size known at compile time, so
/// a `&Flex<H>` is a pointer and a length, and covers the arrays too. The arrays are found through the descriptors in
/// `H`, never at a compile time offset, because a newer version of `H` or of an element moves them.
///
/// ```
/// # extern crate nodenative_core as nodenative;
/// use nodenative::{element, message};
///
/// #[element]
/// struct BookLevel { price: i64, qty: u64 }
///
/// #[message("md.Book", version = 1, arrays(levels: BookLevel))]
/// struct BookMsg { instrument: u64 }
///
/// let mut book = BookMsg::boxed(64);          // Box<Flex<BookMsg>>, one allocation
/// book.instrument = 7;                        // the fields of the struct
/// book.array_mut(BookMsg::LEVELS).push(BookLevel { price: 100, qty: 5 }).unwrap();
/// assert_eq!(book.array(BookMsg::LEVELS)[0].price, 100);
/// ```
#[repr(C)]
pub struct Flex<H> {
    header: H,
    /// Words, so that the record is aligned to 8 bytes
    tail: [u64],
}

/// An array of the record type `H`, with elements `E`: the macros declare one for each array, e.g. `BookMsg::LEVELS`
pub struct ArrayKey<H, E> {
    index: usize,
    _types: PhantomData<fn(&H) -> E>,
}

impl<H, E> ArrayKey<H, E> {
    #[doc(hidden)]
    pub const fn new(index: usize) -> Self {
        Self { index, _types: PhantomData }
    }
}

impl<H, E> Clone for ArrayKey<H, E> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<H, E> Copy for ArrayKey<H, E> {}

impl<H, E> fmt::Debug for ArrayKey<H, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ArrayKey({})", self.index)
    }
}

/// The descriptors are data that any code can write, so they are checked before use
#[cold]
#[inline(never)]
fn wrong_dim(dim: Dim) -> ! {
    panic!("the descriptor of an array doesn't fit its record: {dim:?}")
}

/// The array in the tail, whose first byte is at `header` in the record: its offset there, and the bytes of `count`
/// elements. Panics if it isn't in the tail, or its elements can't be read as `E`.
#[inline(always)]
fn locate<E: Pod>(dim: Dim, count: u32, header: usize, tail_len: usize) -> usize {
    let offset = (dim.offset as usize).wrapping_sub(header);
    let stride = dim.elem_size as usize;
    let fits = offset <= tail_len
        && u64::from(count) * u64::from(dim.elem_size) <= (tail_len - offset) as u64
        && offset.is_multiple_of(8)
        && stride >= size_of::<E>()
        && stride.is_multiple_of(align_of::<E>());
    if !fits {
        wrong_dim(dim);
    }
    offset
}

impl<H: ArrayHeader> Flex<H> {
    /// An empty record with these capacities, one for each array, whose fields have their defaults
    /// ([`RecordInfo::set_defaults`]). Panics for another number of capacities, or a record of 4 GB or more:
    /// `H::boxed()` takes the right number.
    pub fn boxed(capacities: &[u32]) -> Box<Self> {
        let info = <H as ArrayHeader>::INFO;
        let size = info.required_size(capacities).expect("one capacity for each array, less than 4 GB");
        let mut words = vec![0_u64; size / 8].into_boxed_slice();
        info.set_defaults(bytemuck::cast_slice_mut(&mut words));
        let ptr = Self::fat(Box::into_raw(words).cast(), size);
        // SAFETY: the allocation has the size and alignment of this Flex (fat()), and zeros are a valid record: Pod
        let mut record = unsafe { Box::from_raw(ptr) };
        // SAFETY: the record has the layout of info, with room for the capacities
        unsafe { init_dims(info, (&raw mut *record).cast(), capacities) };
        record
    }

    /// The record in `bytes`, e.g. a copy into memory of its own. Panics unless they are aligned to 8, and have the
    /// struct and a multiple of 8 bytes: the arrays are found through the descriptors when they are read.
    pub fn from_bytes_mut(bytes: &mut [u8]) -> &mut Self {
        let fits = bytes.as_ptr().cast::<u64>().is_aligned()
            && bytes.len() >= size_of::<H>()
            && bytes.len().is_multiple_of(8);
        assert!(
            fits,
            "{} bytes at {:p} are not a record {}",
            bytes.len(),
            bytes.as_ptr(),
            <H as ArrayHeader>::INFO.name
        );
        // SAFETY: aligned and as long as the struct and whole words of the tail, which H's size, a multiple of 8
        // (RecordInfo::with_arrays), starts on; any bytes are a valid H (Pod) and u64; borrowed mutably as bytes was
        unsafe { &mut *Self::fat(bytes.as_mut_ptr(), bytes.len()) }
    }

    /// The pointer to a record of `len` bytes, a multiple of 8
    #[inline(always)]
    fn fat(ptr: *mut u8, len: usize) -> *mut Self {
        // The length of an unsized struct is the one of its last field. The struct has a multiple of 8 bytes
        // (RecordInfo::with_arrays), so there is no padding before it.
        ptr::slice_from_raw_parts_mut(ptr.cast::<u64>(), (len - size_of::<H>()) / 8) as *mut Self
    }

    #[inline(always)]
    fn dim_offset(index: usize) -> usize {
        <H as ArrayHeader>::INFO.dims_offset as usize + index * size_of::<Dim>()
    }

    /// An array of the record. Panics if its descriptor doesn't fit the record.
    #[inline]
    pub fn array<E: Pod>(&self, key: ArrayKey<H::Owner, E>) -> ArrayRef<'_, E> {
        let at = Self::dim_offset(key.index);
        let dim: Dim = *bytemuck::from_bytes(&bytemuck::bytes_of(&self.header)[at..at + size_of::<Dim>()]);
        let tail: &[u8] = bytemuck::cast_slice(&self.tail);
        let offset = locate::<E>(dim, dim.count, size_of::<H>(), tail.len());
        ArrayRef {
            ptr: NonNull::from(&tail[offset..]).cast(),
            count: dim.count as usize,
            stride: dim.elem_size as usize,
            _elements: PhantomData,
        }
    }

    /// An array of the record, to add or change elements. Panics if its descriptor doesn't fit the record.
    #[inline]
    pub fn array_mut<E: Pod>(&mut self, key: ArrayKey<H::Owner, E>) -> ArrayMut<'_, E> {
        let at = Self::dim_offset(key.index);
        let dim: &mut Dim = bytemuck::from_bytes_mut(
            &mut bytemuck::bytes_of_mut(&mut self.header)[at..at + size_of::<Dim>()],
        );
        let tail: &mut [u8] = bytemuck::cast_slice_mut(&mut self.tail);
        if dim.count > dim.capacity {
            wrong_dim(*dim);
        }
        let offset = locate::<E>(*dim, dim.capacity, size_of::<H>(), tail.len());
        let size = dim.capacity as usize * dim.elem_size as usize;
        ArrayMut { memory: &mut tail[offset..offset + size], dim, _elements: PhantomData }
    }

    /// Empties the arrays, for the next message
    pub fn clear(&mut self) {
        let at = Self::dim_offset(0);
        let size = <H as ArrayHeader>::INFO.arrays.len() * size_of::<Dim>();
        let dims: &mut [Dim] =
            bytemuck::cast_slice_mut(&mut bytemuck::bytes_of_mut(&mut self.header)[at..at + size]);
        for dim in dims {
            dim.count = 0;
        }
    }
}

/// Places the arrays of a record, empty.
///
/// # Safety
/// `record` points to a record with the layout of `info` and room for the capacities, which nothing else accesses.
pub(crate) unsafe fn init_dims(info: &RecordInfo, record: *mut u8, capacities: &[u32]) {
    let mut offset = info.size.next_multiple_of(8);
    // SAFETY: the descriptors are inside the struct, aligned (RecordInfo::with_arrays)
    let dims = unsafe { record.add(info.dims_offset as usize) }.cast::<Dim>();
    for (k, (array, &capacity)) in info.arrays.iter().zip(capacities).enumerate() {
        // SAFETY: k is less than the number of descriptors
        unsafe { dims.add(k).write(Dim { offset, count: 0, capacity, elem_size: array.elem_size }) };
        offset += (capacity * array.elem_size).next_multiple_of(8);
    }
}

impl<H> Deref for Flex<H> {
    type Target = H;
    #[inline(always)]
    fn deref(&self) -> &H {
        &self.header
    }
}

impl<H> DerefMut for Flex<H> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut H {
        &mut self.header
    }
}

impl<H: fmt::Debug> fmt::Debug for Flex<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flex").field("header", &self.header).finish_non_exhaustive()
    }
}

// SAFETY: a header described by INFO, then words: no padding (with_arrays), so all its bytes are initialized
unsafe impl<H: ArrayHeader> Record for Flex<H> {
    type Header = H;
    const INFO: &'static RecordInfo = <H as ArrayHeader>::INFO;

    #[inline(always)]
    fn header(&self) -> &H {
        &self.header
    }

    #[inline(always)]
    fn raw(&self) -> RawRecord<'_> {
        // SAFETY: a &Flex covers the struct and its arrays, all plain data
        unsafe { RawRecord::from_parts(NonNull::from(self).cast(), size_of_val(self)) }
    }

    #[inline(always)]
    unsafe fn from_raw(raw: RawRecord<'_>) -> &Self {
        debug_assert!(raw.bytes().len() >= size_of::<H>() && raw.as_ptr().cast::<u64>().is_aligned());
        // SAFETY: the caller promises a record with arrays that reads as H: aligned to 8, at least as large as H
        unsafe { &*Self::fat(raw.as_ptr().as_ptr(), raw.bytes().len()) }
    }

    #[inline(always)]
    unsafe fn from_raw_mut<'a>(ptr: *mut u8, len: usize) -> &'a mut Self {
        // SAFETY: as in from_raw, and the caller has the only access
        unsafe { &mut *Self::fat(ptr, len) }
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        let len = size_of_val(self);
        // SAFETY: a &mut Flex covers the struct and its arrays, plain data that any bytes are (Pod and u64). The
        // descriptors are checked where they are used.
        unsafe { std::slice::from_raw_parts_mut(ptr::from_mut(self).cast::<u8>(), len) }
    }
}

/// The elements of an array. Steps with the element size of the writer, which may be a newer version of `E`.
pub struct ArrayRef<'a, E> {
    ptr: NonNull<u8>,
    count: usize,
    stride: usize,
    _elements: PhantomData<&'a [E]>,
}

impl<E> Clone for ArrayRef<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<E> Copy for ArrayRef<'_, E> {}

impl<'a, E: Pod> ArrayRef<'a, E> {
    #[inline]
    pub fn len(self) -> usize {
        self.count
    }

    #[inline]
    pub fn is_empty(self) -> bool {
        self.count == 0
    }

    #[inline]
    pub fn get(self, index: usize) -> Option<&'a E> {
        // SAFETY: locate() checked that count elements are in the record, large enough for E and aligned
        (index < self.count).then(|| unsafe { self.ptr.add(index * self.stride).cast::<E>().as_ref() })
    }

    /// The elements as a slice, if the writer has the same version of `E`
    #[inline]
    pub fn as_slice(self) -> Option<&'a [E]> {
        // SAFETY: as in get(), and the elements follow each other without gap
        (self.stride == size_of::<E>())
            .then(|| unsafe { std::slice::from_raw_parts(self.ptr.cast().as_ptr(), self.count) })
    }

    #[inline]
    pub fn iter(self) -> ArrayIter<'a, E> {
        ArrayIter { array: self }
    }
}

impl<E: Pod> Index<usize> for ArrayRef<'_, E> {
    type Output = E;
    #[inline]
    fn index(&self, index: usize) -> &E {
        self.get(index).expect("the index is in the array")
    }
}

impl<E: Pod + fmt::Debug> fmt::Debug for ArrayRef<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a, E: Pod> IntoIterator for ArrayRef<'a, E> {
    type Item = &'a E;
    type IntoIter = ArrayIter<'a, E>;
    #[inline]
    fn into_iter(self) -> ArrayIter<'a, E> {
        self.iter()
    }
}

/// See [`ArrayRef::iter`]
pub struct ArrayIter<'a, E> {
    /// What is left
    array: ArrayRef<'a, E>,
}

impl<E: Pod + fmt::Debug> fmt::Debug for ArrayIter<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.array.fmt(f)
    }
}

impl<'a, E: Pod> Iterator for ArrayIter<'a, E> {
    type Item = &'a E;

    #[inline]
    fn next(&mut self) -> Option<&'a E> {
        let first = self.array.get(0)?;
        // SAFETY: there is an element, so this is at most the end of the array
        self.array.ptr = unsafe { self.array.ptr.add(self.array.stride) };
        self.array.count -= 1;
        Some(first)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.array.count, Some(self.array.count))
    }
}

impl<E: Pod> ExactSizeIterator for ArrayIter<'_, E> {}

/// The array has as many elements as its capacity: gives the element back
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ArrayFull<E>(pub E);

impl<E> fmt::Debug for ArrayFull<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ArrayFull(..)")
    }
}
impl<E> fmt::Display for ArrayFull<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the array is full")
    }
}
impl<E> std::error::Error for ArrayFull<E> {}

/// The elements of an array, and its free capacity
pub struct ArrayMut<'a, E> {
    /// Of all the elements it can have
    memory: &'a mut [u8],
    dim: &'a mut Dim,
    _elements: PhantomData<&'a mut [E]>,
}

impl<E: Pod> ArrayMut<'_, E> {
    pub fn len(&self) -> usize {
        self.dim.count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.dim.count == 0
    }

    pub fn capacity(&self) -> usize {
        self.dim.capacity as usize
    }

    pub fn clear(&mut self) {
        self.dim.count = 0;
    }

    pub fn get_mut(&mut self, index: usize) -> Option<&mut E> {
        let stride = self.dim.elem_size as usize;
        (index < self.len())
            .then(|| bytemuck::from_bytes_mut(&mut self.memory[index * stride..][..size_of::<E>()]))
    }

    /// Adds an element, and 0 in the fields of a newer version that the record may have. Gives it back when the array
    /// is full.
    #[inline]
    pub fn push(&mut self, element: E) -> Result<(), ArrayFull<E>> {
        if self.dim.count >= self.dim.capacity {
            return Err(ArrayFull(element));
        }
        let stride = self.dim.elem_size as usize;
        let at = self.dim.count as usize * stride;
        // SAFETY: count < capacity, and memory has capacity elements of stride bytes (array_mut())
        let memory = unsafe { self.memory.get_unchecked_mut(at..at + stride) };
        let element = bytemuck::bytes_of(&element);
        if stride == size_of::<E>() {
            // A copy of a size known when it compiles: a few moves. fill() of the 0 bytes after it called bzero.
            memory.copy_from_slice(element);
        } else {
            let (known, newer) = memory.split_at_mut(size_of::<E>());
            known.copy_from_slice(element);
            newer.fill(0); // fields of a newer version of E
        }
        self.dim.count += 1;
        Ok(())
    }
}

impl<E: Pod + fmt::Debug> fmt::Debug for ArrayMut<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ArrayMut({} of {})", self.dim.count, self.dim.capacity)
    }
}
