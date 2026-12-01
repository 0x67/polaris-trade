//! Finding the test plugins. They are `[[example]]` targets of the package
//! under test with `crate-type = ["cdylib"]`, so cargo builds them when it
//! builds all of that package's tests, and not for a run of one target or a
//! bench.

use std::{
    env::{self, consts},
    path::PathBuf,
};

/// The shared library of the example `name`. Cargo puts it in
/// `<target>/<profile>/examples/`, above the test binary.
pub fn plugin(name: &str) -> PathBuf {
    let file = format!("{}{name}{}", consts::DLL_PREFIX, consts::DLL_SUFFIX);
    env::current_exe()
        .expect("test binary path")
        .ancestors()
        .map(|dir| dir.join("examples").join(&file))
        .find(|path| path.is_file())
        .unwrap_or_else(|| {
            panic!(
                "{file} is not built: run the whole package's tests, or first \
                 `cargo build -p {} --examples` with this binary's profile",
                env!("CARGO_PKG_NAME")
            )
        })
}
