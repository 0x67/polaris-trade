//! Shared by the test targets of this crate.

// each test target compiles this module on its own and uses part of it, so
// the rest would be reported as dead code there
#[cfg(feature = "bin")]
#[allow(dead_code)]
pub mod net;
#[allow(dead_code)]
pub mod pipe;
#[allow(dead_code)]
pub mod rig;
#[cfg(feature = "bin")]
pub mod secrets;
#[allow(dead_code)]
pub mod soup;
