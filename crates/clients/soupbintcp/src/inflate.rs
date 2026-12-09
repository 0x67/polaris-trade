//! The inflater a session reads a zlib stream through.
//!
//! The `compressed` feature decides whether `flate2` is compiled in. The
//! session's code is the same in both builds: without the feature the type
//! has no value, so a session never holds one.

#[cfg(feature = "compressed")]
pub(crate) use crate::compressed::CompressedReader as Inflater;

/// Stands in for the zlib reader in a build without `flate2`.
#[cfg(not(feature = "compressed"))]
pub(crate) enum Inflater {}

#[cfg(not(feature = "compressed"))]
impl Inflater {
    pub(crate) fn feed(
        &mut self,
        _compressed: &[u8],
    ) -> Result<(usize, &[u8]), crate::SoupBinError> {
        match *self {}
    }

    pub(crate) fn capped(&self) -> bool {
        match *self {}
    }
}
