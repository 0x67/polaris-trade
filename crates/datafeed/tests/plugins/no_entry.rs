//! A shared library that is no plugin: it does not export
//! `polaris_adapter_entry`.

/// The library's one export.
#[unsafe(no_mangle)]
pub extern "C" fn polaris_test_not_an_entry() {}
