//! The `Record` trait and the skip-unknown-tail decode rule.
//!
//! The record data types (records, `rtype` bands, `Category`, `REGISTERED`, and the
//! `Record` impls) are generated from `schemas/records/l0_l3.yaml` into
//! `crate::generated`. This module carries only the logic layered on them: the trait
//! `decode_prefix` is bound to, and the trait itself.

use core::any::Any;

use crate::generated::{Definition, RecordHeader};

/// A fixed-layout record with a known rtype and header. `Copy` guarantees the
/// byte-pattern is trivially relocatable, which the tail-skip decode relies on;
/// `'static` lets [`decode_prefix`] tell [`Definition`] apart for its short read.
pub trait Record: Copy + 'static {
    /// This record's rtype byte.
    const RTYPE: u8;
    /// Borrow the common header.
    fn header(&self) -> &RecordHeader;
}

/// Decode the compiled prefix of record `T` from `buf`, returning the value and
/// the full on-wire length taken from the header (`length` words). Bytes beyond
/// `size_of::<T>()` are the skip-unknown-tail region: an older reader decodes
/// its known fields and advances by the returned length. Returns `None` if the
/// buffer is too short or the header length is smaller than `T`, except for a
/// [`Definition`] written before its tail ([`Definition::PRE_TAIL_LEN`] bytes),
/// which decodes with the tail absent and `hdr.length` set to the full record.
///
/// Precondition: `buf` holds a well-formed record produced by our own writer
/// (valid enum discriminants); this is not a validator for untrusted wire bytes.
pub fn decode_prefix<T: Record>(buf: &[u8]) -> Option<(T, usize)> {
    if buf.len() < core::mem::size_of::<RecordHeader>() {
        return None;
    }
    let total = (buf[0] as usize) * 4; // `length` is 32-bit words, at offset 0
    if buf.len() < total {
        return None;
    }
    if total < core::mem::size_of::<T>() {
        return decode_short::<T>(&buf[..total]).map(|rec| (rec, total));
    }
    let mut val = core::mem::MaybeUninit::<T>::uninit();
    // SAFETY: copy exactly size_of::<T>() bounds-checked bytes into an uninit T.
    // T is a Copy repr(C) record; a byte pattern our writer produced is a valid
    // value. Downcast to *mut u8 keeps the copy byte-wise, no alignment need.
    unsafe {
        core::ptr::copy_nonoverlapping(
            buf.as_ptr(),
            val.as_mut_ptr() as *mut u8,
            core::mem::size_of::<T>(),
        );
        Some((val.assume_init(), total))
    }
}

/// A record shorter than `T` decodes only when `T` is [`Definition`]. The
/// downcast is the type check, so no other record's bytes are read as one.
fn decode_short<T: Record>(image: &[u8]) -> Option<T> {
    let mut out: Option<T> = None;
    let slot = (&mut out as &mut dyn Any).downcast_mut::<Option<Definition>>()?;
    *slot = Definition::decode_pre_tail(image);
    out
}

#[cfg(test)]
mod exec_tests;
#[cfg(test)]
mod tests;
