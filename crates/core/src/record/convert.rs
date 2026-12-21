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

/// Copies a record written with a struct of `from_size` bytes, another version, in the layout of `to`. The arrays are
/// compacted (capacity = count), new fields are 0. `out` holds at least the required size of `to` with the counts.
/// Returns the size.
pub(crate) fn convert(from_size: usize, to: &RecordInfo, record: &[u8], out: &mut [u8]) -> usize {
    let size = to.size as usize;
    let fixed = size.next_multiple_of(8);
    let known = from_size.min(size);
    out[..known].copy_from_slice(&record[..known]);
    out[known..fixed].fill(0);
    let mut offset = fixed;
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
