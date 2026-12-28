use super::{Dim, RecordInfo};

/// Copies `count` elements of which `size` bytes are the same in both versions. With `size` known by the compiler this
/// is a few moves for each element, instead of a call of `memcpy`: most of the time of a conversion.
#[inline(always)]
fn copy_elements(size: usize, count: usize, source: (&[u8], usize), target: (&mut [u8], usize)) {
    let (source, from_stride) = source;
    let (target, to_stride) = target;
    for i in 0..count {
        target[i * to_stride..][..size].copy_from_slice(&source[i * from_stride..][..size]);
    }
}

/// The same for a `size` only known when it runs
#[inline]
fn copy(size: usize, count: usize, source: (&[u8], usize), target: (&mut [u8], usize)) {
    match size {
        8 => copy_elements(8, count, source, target),
        16 => copy_elements(16, count, source, target),
        24 => copy_elements(24, count, source, target),
        32 => copy_elements(32, count, source, target),
        48 => copy_elements(48, count, source, target),
        64 => copy_elements(64, count, source, target),
        _ => copy_elements(size, count, source, target),
    }
}

/// Gives each of `count` elements of `stride` bytes in `target` the `size` bytes of `tail` at `at`: the defaults of the
/// fields that an older version of the element doesn't have. With `size` known by the compiler, a few moves for each,
/// and no bounds check in the loop over `chunks_exact_mut`: by index, 10 levels took 6 ns more.
#[inline(always)]
fn tails(size: usize, tail: &[u8], at: usize, count: usize, target: &mut [u8], stride: usize) {
    let tail = &tail[..size];
    let end = at + size;
    assert!(end <= stride, "a tail inside the element");
    for element in target[..count * stride].chunks_exact_mut(stride) {
        element[at..end].copy_from_slice(tail);
    }
}

/// The same for a size only known when it runs
#[inline]
fn fill_tails(tail: &[u8], at: usize, count: usize, target: &mut [u8], stride: usize) {
    match tail.len() {
        4 => tails(4, tail, at, count, target, stride),
        8 => tails(8, tail, at, count, target, stride),
        16 => tails(16, tail, at, count, target, stride),
        24 => tails(24, tail, at, count, target, stride),
        32 => tails(32, tail, at, count, target, stride),
        size => tails(size, tail, at, count, target, stride),
    }
}

/// Copies a record written with a struct of `from_size` bytes, another version, in the layout of `to`. The arrays are
/// compacted (capacity = count), new fields get their defaults (`RecordInfo::defaults`, `Fields::defaults` of the
/// elements), 0 without. `out` holds at least the required size of `to` with the counts. Returns the size.
///
/// Inline for the struct, the arrays out of line: as one function that the callers don't inline, its call saved 6
/// registers, 2.5 ns per copy.
#[inline]
pub(crate) fn convert(from_size: usize, to: &RecordInfo, record: &[u8], out: &mut [u8]) -> usize {
    let size = to.size as usize;
    let fixed = size.next_multiple_of(8);
    let known = from_size.min(size);
    out[..known].copy_from_slice(&record[..known]);
    match to.defaults {
        Some(defaults) if known < size => {
            out[known..size].copy_from_slice(&defaults[known..size]);
            if size < fixed {
                out[size..fixed].fill(0);
            }
        }
        _ if known < fixed => out[known..fixed].fill(0),
        _ => {}
    }
    if to.arrays.is_empty() { fixed } else { convert_arrays(to, record, out, fixed) }
}

/// The arrays of [`convert`], after the struct at `offset`. Returns the size of the record.
#[inline(never)]
fn convert_arrays(to: &RecordInfo, record: &[u8], out: &mut [u8], mut offset: usize) -> usize {
    for (k, array) in to.arrays.iter().enumerate() {
        let from = to.dim(record, k);
        let count = from.count as usize;
        let from_elem = from.elem_size as usize;
        let to_elem = array.elem_size as usize;
        let used = count * to_elem;
        let source = &record[from.offset as usize..][..count * from_elem];
        let target = &mut out[offset..offset + used.next_multiple_of(8)];
        if from_elem == to_elem {
            target[..used].copy_from_slice(source);
            if used < target.len() {
                target[used..].fill(0);
            }
        } else {
            target.fill(0);
            copy(from_elem.min(to_elem), count, (source, from_elem), (target, to_elem));
            // The elements of a symbol have none (RecordInfo::element_defaults)
            if let Some(defaults) = array.fields.defaults
                && from_elem < to_elem
                && to.identity.is_none()
            {
                fill_tails(&defaults[from_elem..to_elem], from_elem, count, target, to_elem);
            }
        }
        let dim = Dim {
            offset: offset as u32,
            count: from.count,
            capacity: from.count,
            elem_size: array.elem_size,
        };
        let at = to.dims_offset as usize + k * size_of::<Dim>();
        out[at..at + size_of::<Dim>()].copy_from_slice(bytemuck::bytes_of(&dim));
        offset += used.next_multiple_of(8);
    }
    offset
}
