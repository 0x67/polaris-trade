//! Document revisions of a venue protocol, shared by generated venue crates.

/// One revision of a venue protocol document inside a protocol major.
///
/// A venue revises its document without changing the protocol major: it adds
/// or retires message kinds and field values. Generated venue modules list
/// their revisions oldest first, and a session decodes under one of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Iteration {
    /// Identifier within the protocol major. Never 0, and ascending through a
    /// venue's table; a capture header stores it in one byte.
    pub id: u8,
    /// The venue's own version label for the document, such as `"5.0"`.
    pub doc_version: &'static str,
    /// First trade date the revision applies to, `YYYYMMDD`; 0 when unknown.
    pub effective: u32,
}
