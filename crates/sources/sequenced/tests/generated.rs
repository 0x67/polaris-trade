//! The checked-in generated code must equal what the generator writes from the
//! proto today. `BLESS=1 cargo nextest run -p polaris-source-sequenced --test
//! generated` rewrites it.

use std::{env, fs, path::Path};

const FILE: &str = "polaris.feed.v1.rs";

#[test]
fn checked_in_code_matches_the_proto() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("sequenced-generated");
    fs::create_dir_all(&out).expect("create the generator output directory");

    let descriptors = protox::compile(["polaris/feed/v1/feed.proto"], [root.join("proto")])
        .expect("the proto compiles");
    tonic_prost_build::configure()
        .bytes(".")
        .build_transport(false)
        .client_mod_attribute(".", r#"#[cfg(feature = "rpc")]"#)
        .server_mod_attribute(".", r#"#[cfg(feature = "rpc")]"#)
        .out_dir(&out)
        .compile_fds(descriptors)
        .expect("the generator runs");
    let fresh = fs::read_to_string(out.join(FILE)).expect("the generator wrote the file");

    let committed = root.join("src/generated").join(FILE);
    if env::var_os("BLESS").is_some() {
        fs::write(&committed, &fresh).expect("write the generated file");
        return;
    }
    let current = fs::read_to_string(&committed).unwrap_or_default();
    assert!(
        current == fresh,
        "src/generated/{FILE} is stale; run BLESS=1 cargo nextest run -p polaris-source-sequenced --test generated"
    );
}
