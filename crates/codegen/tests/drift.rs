//! Regenerates every schema under `schemas/` and asserts the committed output matches.
//!
//! Passes trivially with zero schema files (pre-authoring state). Tolerates a schema
//! still mid-edit by a concurrent author: an empty file, an unreadable file, or a file
//! whose bytes change across a 100ms read window is skipped, not failed. A schema that
//! is non-empty and stable (same bytes both reads) but still fails to load or validate
//! IS a real failure. A generated file that is missing on disk is drift, same as one
//! that differs: a layout mistake must fail here, not pass as "not generated yet".

use std::{thread::sleep, time::Duration};

use proto_codegen::{
    cli::{
        check_outputs, discover_schema_paths, repo_root, schema_rel_path, venue_crate_dir,
        write_outputs,
    },
    emit::generate,
    schema::SchemaFile,
};

/// directory of the fixture schema, which stands in for a venue crate: the
/// generated tree lands under it and `tests/iteration_fixture.rs` compiles it.
const FIXTURE_DIR: &str = "crates/codegen/tests/iteration_fixture";

// The fixture is the only compiled user of values, ranges and layouts, so a
// stale copy would let a generator change pass every other gate unseen. This
// test is in its own binary, apart from the one that compiles the fixture, so
// `FIXTURE_REGEN=1 cargo nextest run -p polaris-codegen --test drift` can
// rewrite the copy even when the committed one no longer builds.
#[test]
fn fixture_output_is_fresh() {
    let root = repo_root();
    let path = root.join(FIXTURE_DIR).join("schema.yaml");
    let bytes = std::fs::read(&path).expect("fixture schema is readable");
    let schema = SchemaFile::load(&path).expect("fixture schema loads");
    let files = generate(
        &schema,
        FIXTURE_DIR.as_ref(),
        &schema_rel_path(&root, &path),
        &bytes,
    )
    .expect("fixture schema generates");

    if std::env::var_os("FIXTURE_REGEN").is_some() {
        write_outputs(&root, &files).expect("fixture output is writable");
    }

    let drifted = check_outputs(&root, &files);
    assert!(
        drifted.is_empty(),
        "drift in {drifted:?}; rerun this test with FIXTURE_REGEN=1"
    );
}

#[test]
fn committed_output_is_fresh() {
    let root = repo_root();
    let schema_paths = discover_schema_paths(&root.join("schemas"));

    for path in &schema_paths {
        let Ok(first) = std::fs::read(path) else {
            eprintln!("skip {}: unreadable (concurrent author)", path.display());
            continue;
        };
        sleep(Duration::from_millis(100));
        let Ok(second) = std::fs::read(path) else {
            eprintln!(
                "skip {}: unreadable on re-read (concurrent author)",
                path.display()
            );
            continue;
        };
        if first != second {
            eprintln!(
                "skip {}: content changed mid-read (concurrent author)",
                path.display()
            );
            continue;
        }
        if second.is_empty() {
            eprintln!(
                "skip {}: empty file (concurrent author placeholder)",
                path.display()
            );
            continue;
        }

        // bytes stable and non-empty: a load/validate failure from here is real.
        let schema = match SchemaFile::load(path) {
            Ok(s) => s,
            Err(e) => panic!("stable schema {} failed to load: {e}", path.display()),
        };

        let rel = schema_rel_path(&root, path);
        let crate_dir = venue_crate_dir(&schema);
        let files = match generate(&schema, &crate_dir, &rel, &second) {
            Ok(f) => f,
            Err(e) => panic!("stable schema {} failed to generate: {e}", path.display()),
        };

        for f in &files {
            let disk_bytes = std::fs::read(root.join(&f.rel_path)).unwrap_or_else(|e| {
                panic!(
                    "drift: {} missing on disk ({e}); run `cargo run -p polaris-codegen`",
                    f.rel_path.display()
                )
            });
            assert_eq!(
                disk_bytes,
                f.contents.as_bytes(),
                "drift: {} does not match generate() output",
                f.rel_path.display()
            );
        }
    }
}
