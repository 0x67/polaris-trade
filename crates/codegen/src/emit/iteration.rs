//! `<ns>/iterations.rs`: the revisions of the venue document a schema records,
//! as a constant table the datafeed reads through the venue descriptor.

use crate::schema::SchemaFile;

/// table of the schema's iterations, oldest first, and the id of the newest.
/// A schema that declares none gets the one its `doc_version` implies, so every
/// generated module has a table with at least one entry.
pub(super) fn emit_iterations(s: &SchemaFile, header: &str) -> String {
    let iterations = s.iterations();
    let mut out = header.to_string();
    out.push_str("//! Revisions of the venue document inside this protocol major.\n\n");
    out.push_str("use proto_common::Iteration;\n\n");

    out.push_str("/// Every revision the schema records, oldest first.\n");
    out.push_str("pub const ITERATIONS: &[Iteration] = &[\n");
    for iteration in &iterations {
        out.push_str(&format!(
            "    Iteration {{\n        id: {},\n        doc_version: {:?},\n        effective: {},\n    }},\n",
            iteration.id,
            iteration.doc_version,
            iteration.effective.unwrap_or(0),
        ));
    }
    out.push_str("];\n\n");

    let latest = iterations.last().map_or(1, |iteration| iteration.id);
    out.push_str("/// Id of the newest revision, the one a live session decodes under.\n");
    out.push_str(&format!("pub const LATEST: u8 = {latest};\n"));
    out
}
