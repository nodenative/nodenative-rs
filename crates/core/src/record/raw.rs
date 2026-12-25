use std::marker::PhantomData;
use std::ptr::NonNull;

use bytemuck::Pod;

use super::{Dim, RecordInfo};
use crate::text::{self, TextError};

/// A record without its Rust type: a pointer to its bytes and their number, arrays included.
///
/// Its bytes are initialized plain data, but nothing says that they are a record of some type: who reads them as one
/// has to know.
#[derive(Clone, Copy, Debug)]
pub struct RawRecord<'a> {
    ptr: NonNull<u8>,
    len: usize,
    _record: PhantomData<&'a [u8]>,
}

impl<'a> RawRecord<'a> {
    #[inline(always)]
    pub fn of_fixed<T: Pod>(record: &'a T) -> Self {
        Self { ptr: NonNull::from(record).cast(), len: size_of::<T>(), _record: PhantomData }
    }

    /// # Safety
    /// `ptr` points to `len` initialized bytes without interior mutability, which nobody writes during `'a`.
    #[inline(always)]
    pub unsafe fn from_parts(ptr: NonNull<u8>, len: usize) -> Self {
        Self { ptr, len, _record: PhantomData }
    }

    #[inline(always)]
    pub fn as_ptr(self) -> NonNull<u8> {
        self.ptr
    }

    /// The bytes of the record, e.g. to send it to another process
    #[inline(always)]
    pub fn bytes(self) -> &'a [u8] {
        // SAFETY: from_parts() and of_fixed() promise len initialized bytes for 'a
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// # Safety
    /// The record has the layout of `T`, or one that [reads as](RecordInfo::reads_as) it.
    #[inline(always)]
    pub unsafe fn as_fixed<T: Pod>(self) -> &'a T {
        debug_assert!(self.len >= size_of::<T>() && self.ptr.cast::<T>().is_aligned());
        // SAFETY: long enough and aligned by the caller's promise, and any bytes are a valid T: Pod
        unsafe { self.ptr.cast::<T>().as_ref() }
    }

    /// The descriptors of the arrays
    ///
    /// # Safety
    /// The record has the layout of `info`, or one that reads as it.
    #[inline(always)]
    pub(crate) unsafe fn dims(self, info: &RecordInfo) -> &'a [Dim] {
        // SAFETY: with_arrays() checked that the descriptors are aligned; they are inside the struct
        unsafe {
            std::slice::from_raw_parts(
                self.ptr.as_ptr().add(info.dims_offset as usize).cast(),
                info.arrays.len(),
            )
        }
    }
}

/// Bytes that were a record: from another thread or process
impl<'a> From<&'a [u8]> for RawRecord<'a> {
    #[inline(always)]
    fn from(bytes: &'a [u8]) -> Self {
        Self { ptr: NonNull::from(bytes).cast(), len: bytes.len(), _record: PhantomData }
    }
}

/// Plain data with a name, a version and a known layout: a struct declared with `#[message]` or `#[symbol]`, or a
/// [`Flex`](super::Flex) of one with arrays.
///
/// # Safety
/// `INFO` describes the layout of the type, and `raw()` gives all its bytes. The macros implement it.
pub unsafe trait Record: 'static {
    /// The struct: `Self`, or the `H` of a `Flex<H>`
    type Header: Pod;
    const INFO: &'static RecordInfo;

    fn header(&self) -> &Self::Header;
    fn raw(&self) -> RawRecord<'_>;

    /// # Safety
    /// `raw` was written as a type whose layout [reads as](RecordInfo::reads_as) `INFO`.
    unsafe fn from_raw(raw: RawRecord<'_>) -> &Self;

    /// # Safety
    /// As [`from_raw`](Self::from_raw), for `len` bytes at `ptr`, and nothing else accesses them during `'a`.
    unsafe fn from_raw_mut<'a>(ptr: *mut u8, len: usize) -> &'a mut Self;

    /// All the bytes of the record, those of its arrays included, to write them
    fn bytes_mut(&mut self) -> &mut [u8];

    /// Field names and values: `trading.Order{order_id: 7, price: 70, qty: 7}`. A [`SymbolIdOf`](crate::SymbolIdOf) is
    /// its ID: [`text::pretty`] with the tables of an engine writes the text of its symbol.
    fn pretty(&self) -> String {
        text::pretty(Self::INFO, self.raw().bytes(), None)
    }

    /// `{"order_id":7,"price":70,"qty":7}`, a [`SymbolIdOf`](crate::SymbolIdOf) as its ID
    fn to_json(&self) -> String {
        text::to_json(Self::INFO, self.raw().bytes(), None)
    }

    /// The names of the columns of [`to_csv`](Self::to_csv): `order_id,price,qty`
    fn csv_header() -> String {
        text::csv_header(Self::INFO)
    }

    /// A line of CSV, without its line break: `7,70,7`, a [`SymbolIdOf`](crate::SymbolIdOf) as its ID
    fn to_csv(&self) -> String {
        text::to_csv(Self::INFO, self.raw().bytes(), None)
    }

    /// Sets every field from JSON: those missing are 0. The arrays keep their capacity. A
    /// [`SymbolIdOf`](crate::SymbolIdOf) is an ID, or `null`.
    fn read_json(&mut self, json: &str) -> Result<(), TextError> {
        text::from_json(Self::INFO, json, self.bytes_mut(), None)
    }

    /// Sets every field from a line of CSV. The arrays keep their capacity. A [`SymbolIdOf`](crate::SymbolIdOf) is an
    /// ID, or an empty cell.
    fn read_csv(&mut self, line: &str) -> Result<(), TextError> {
        text::from_csv(Self::INFO, line, self.bytes_mut(), None)
    }

    /// A record without arrays from JSON: `Order::from_json(r#"{"order_id":7}"#)`
    fn from_json(json: &str) -> Result<Self, TextError>
    where
        Self: Pod,
    {
        let mut record = Self::zeroed();
        record.read_json(json)?;
        Ok(record)
    }

    /// A record without arrays from a line of CSV
    fn from_csv(line: &str) -> Result<Self, TextError>
    where
        Self: Pod,
    {
        let mut record = Self::zeroed();
        record.read_csv(line)?;
        Ok(record)
    }
}
