//! Checked precondition wrappers for constructing slices from raw C pointers.
//!
//! These helpers enforce null, alignment, zero-length, and `isize::MAX` byte
//! span preconditions. Callers remain responsible for allocation validity,
//! initialization, single-allocation provenance, and aliasing.

use std::mem::{align_of, size_of};

pub(crate) fn byte_len_within_isize_max<T>(len: usize) -> bool {
    len.checked_mul(size_of::<T>())
        .is_some_and(|bytes| bytes <= isize::MAX as usize)
}

/// Constructs a shared slice after checking zero-length, null, alignment, and
/// `isize::MAX` byte-length preconditions.
///
/// # Safety
/// When `len > 0`, `ptr` must point to `len` initialized elements of `T` in a
/// single allocation valid for `'a` with no conflicting mutable borrows.
#[inline]
pub(crate) unsafe fn slice_from_raw_parts<'a, T>(ptr: *const T, len: usize) -> Option<&'a [T]> {
    if len == 0 {
        return Some(&[]);
    }
    if ptr.is_null() {
        return None;
    }
    if (ptr as usize) % align_of::<T>() != 0 {
        return None;
    }
    if !byte_len_within_isize_max::<T>(len) {
        return None;
    }
    // SAFETY: caller guarantees validity, initialization, provenance, and aliasing;
    // null, alignment, and `isize::MAX` byte length are verified above.
    Some(std::slice::from_raw_parts(ptr, len))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ffi_slice_guards_null_alignment_and_overflow() {
        // SAFETY: tests null/unaligned rejection and a valid stack array borrow.
        unsafe {
            assert_eq!(slice_from_raw_parts::<u32>(std::ptr::null(), 0), Some(&[][..]));
            assert_eq!(slice_from_raw_parts::<u32>(std::ptr::null(), 1), None);
            assert_eq!(slice_from_raw_parts::<u32>(std::ptr::null(), usize::MAX), None);

            let aligned = [10u32, 20, 30];
            assert_eq!(slice_from_raw_parts(aligned.as_ptr(), aligned.len()), Some(&aligned[..]));

            let unaligned = (aligned.as_ptr() as *const u8).add(1) as *const u32;
            assert_eq!(slice_from_raw_parts(unaligned, 1), None);
        }
        assert!(!byte_len_within_isize_max::<u64>((isize::MAX as usize / 8) + 1));
    }
}
