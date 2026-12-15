//! Test plugin of the next plugin ABI version. Its one entry ends the process,
//! so a host that calls it before it checks the version does not survive.

use polaris_plugin::{POLARIS_PLUGIN_ABI_VERSION, PolarisAdapterVtable, PolarisVenue};

extern "C" fn venue(_out: *mut PolarisVenue) -> i32 {
    std::process::abort()
}

static VTABLE: PolarisAdapterVtable = PolarisAdapterVtable {
    abi_version: POLARIS_PLUGIN_ABI_VERSION + 1,
    venue: Some(venue),
    create: None,
    record_types: None,
    session: None,
    feed: None,
    drain: None,
    stats: None,
    set_session_anchor: None,
    destroy: None,
    complete: None,
};

/// Returns the vtable, as a plugin of this version does.
#[unsafe(no_mangle)]
pub extern "C" fn polaris_adapter_entry() -> *const PolarisAdapterVtable {
    &VTABLE
}
