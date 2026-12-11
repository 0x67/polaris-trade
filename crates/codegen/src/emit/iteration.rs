//! Emission for the revisions of a venue document: the `<ns>/iterations.rs`
//! table the datafeed reads through the venue descriptor, the check of which
//! type bytes a revision has, and the constants and checks for field values.

use super::{
    doc_lines, doc_text,
    naming::{byte_literal, numeric_type_name},
};
use crate::schema::{
    CodeLiteral, CodeValue, Field, IterationRange, Kind, Layout, SchemaFile, TypeClass, WireValue,
};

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

/// `is_live(msg_type, iteration)`: whether the venue sends that type byte in
/// that iteration, over the received kinds. Emitted for every schema so a
/// venue descriptor can name it without knowing whether any kind has a range;
/// with none, every known byte is live and `iteration` is unused.
pub(super) fn emit_is_live(recv: &[&Kind]) -> String {
    let mut out = String::from(
        "/// Whether the venue sends `msg_type` in `iteration`. Unknown bytes are not live.\n",
    );
    let always: Vec<String> = recv
        .iter()
        .filter(|kind| iteration_pattern(&[kind.range]).is_none())
        .map(|kind| byte_literal(kind.byte))
        .collect();

    // clippy asks for `matches!` over a match whose arms are all `true`
    if always.len() == recv.len() {
        out.push_str(&format!(
            "pub const fn is_live(msg_type: u8, _iteration: u8) -> bool {{\n    matches!(msg_type, {})\n}}\n",
            always.join(" | ")
        ));
        return out;
    }

    out.push_str(
        "pub const fn is_live(msg_type: u8, iteration: u8) -> bool {\n    match msg_type {\n",
    );
    for kind in recv {
        if let Some(pattern) = iteration_pattern(&[kind.range]) {
            out.push_str(&format!(
                "        {} => matches!(iteration, {pattern}),\n",
                byte_literal(kind.byte)
            ));
        }
    }
    if !always.is_empty() {
        out.push_str(&format!("        {} => true,\n", always.join(" | ")));
    }
    out.push_str("        _ => false,\n    }\n}\n");
    out
}

/// One distinct wire value of a field: the constant that names it first in the
/// schema, its literal as source text, and every range it is valid in. A wire
/// value declared twice (one meaning retired, another introduced later) is one
/// arm with both ranges.
struct ValueArm {
    constant: String,
    literal: String,
    wire: WireValue,
    ranges: Vec<IterationRange>,
}

/// source text of a value: a byte literal where the schema wrote a character, a
/// number where it wrote one, a byte string for an alpha value.
fn value_literal(value: &CodeValue, wire: &WireValue) -> String {
    match (&value.value, wire) {
        (CodeLiteral::Text(_), WireValue::Int(n)) => byte_literal(*n as u8),
        (_, WireValue::Int(n)) => n.to_string(),
        (_, WireValue::Bytes(bytes)) => format!("b\"{}\"", bytes.escape_ascii()),
    }
}

/// type of a value constant, which is the type the field's accessor returns;
/// an alpha constant is a byte array of the field's width. Its `'static` is
/// spelled out because the `impl` block has a lifetime of its own in scope.
fn value_type(field: &Field) -> String {
    match field.class {
        TypeClass::Code => "u8".to_string(),
        TypeClass::Alpha => format!("&'static [u8; {}]", field.width),
        class => numeric_type_name(class).to_string(),
    }
}

/// the arms of `field`, in schema order of each wire value's first declaration.
fn value_arms(field: &Field) -> Vec<ValueArm> {
    let mut arms: Vec<ValueArm> = Vec::new();
    for value in &field.values {
        // validate() resolved every literal against this field already
        let Ok(wire) = value.value.resolve(field.class, field.width) else {
            continue;
        };
        match arms.iter_mut().find(|arm| arm.wire == wire) {
            Some(arm) => arm.ranges.push(value.range),
            None => arms.push(ValueArm {
                constant: value.const_name(&field.name),
                literal: value_literal(value, &wire),
                wire,
                ranges: vec![value.range],
            }),
        }
    }
    arms
}

/// pattern that matches every arm's value. Three or more consecutive numbers
/// become one range, which clippy asks for (`manual_range_patterns`); byte and
/// string literals stay as written, in schema order, ahead of the numbers.
fn value_pattern(arms: &[ValueArm]) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut numbers: Vec<i128> = Vec::new();
    for arm in arms {
        match arm.literal.parse::<i128>() {
            Ok(n) => numbers.push(n),
            Err(_) => parts.push(arm.literal.clone()),
        }
    }
    numbers.sort_unstable();

    let mut rest = numbers.as_slice();
    while let Some(&first) = rest.first() {
        let run = rest
            .iter()
            .zip(first..)
            .take_while(|(n, expected)| *n == expected)
            .count();
        if run >= 3 {
            parts.push(format!("{first}..={}", rest[run - 1]));
            rest = &rest[run..];
        } else {
            parts.push(first.to_string());
            rest = &rest[1..];
        }
    }
    parts.join(" | ")
}

/// pattern over `iteration` that matches the ids inside any of `ranges`. `None`
/// means every iteration matches: one of the ranges is open on both sides. A range
/// with no lower end starts at 0, because `matches!` refuses a pattern that
/// begins with `..=`.
fn iteration_pattern(ranges: &[IterationRange]) -> Option<String> {
    let mut parts = Vec::with_capacity(ranges.len());
    for range in ranges {
        parts.push(match (range.since, range.until) {
            (None, None) => return None,
            (Some(since), None) => format!("{since}.."),
            (None, Some(until)) => format!("0..={until}"),
            (Some(since), Some(until)) if since == until => since.to_string(),
            (Some(since), Some(until)) => format!("{since}..={until}"),
        });
    }
    Some(parts.join(" | "))
}

/// the layouts of `kind` that are not its newest, each with the pattern over
/// `iteration` that selects it. Empty for a kind with one layout. A range with
/// no lower end starts at 1: an id is never 0, and 0 stands for an unresolved
/// iteration, which takes the newest layout.
pub(super) fn older_layouts(kind: &Kind) -> Vec<(String, Layout)> {
    kind.layouts
        .iter()
        .filter(|layout| layout.name != kind.name)
        .map(|layout| {
            let pattern = match (layout.range.since, layout.range.until) {
                (since, None) => format!("{}..", since.unwrap_or(1)),
                (None, Some(1)) => "1".to_string(),
                (None, Some(until)) => format!("1..={until}"),
                (Some(since), Some(until)) if since == until => since.to_string(),
                (Some(since), Some(until)) => format!("{since}..={until}"),
            };
            (pattern, layout.clone())
        })
        .collect()
}

/// constants and the validity check for every field of `fields` that lists
/// values, as items of the view or builder `impl` block. Empty when no field
/// lists any: a schema without values generates what it did before.
pub(super) fn emit_field_values(fields: &[Field]) -> String {
    let mut out = String::new();
    for field in fields.iter().filter(|f| !f.values.is_empty()) {
        let ty = value_type(field);
        for value in &field.values {
            let Ok(wire) = value.value.resolve(field.class, field.width) else {
                continue;
            };
            if let Some(doc) = doc_text(&value.doc) {
                out.push_str(&doc_lines(doc, "    "));
            }
            out.push_str(&format!(
                "    pub const {}: {ty} = {};\n",
                value.const_name(&field.name),
                value_literal(value, &wire)
            ));
        }
        out.push('\n');
        out.push_str(&emit_value_check(field, &ty));
    }
    out
}

/// `<field>_is_valid(value, iteration)`: whether the venue document lists
/// `value` for the field in that iteration. A plain `match`, `const` for every
/// class but alpha, whose argument is a slice.
fn emit_value_check(field: &Field, ty: &str) -> String {
    let arms = value_arms(field);
    let conditions: Vec<Option<String>> = arms
        .iter()
        .map(|arm| iteration_pattern(&arm.ranges))
        .collect();
    let (qualifier, param) = match field.class {
        TypeClass::Alpha => ("fn", "&[u8]"),
        _ => ("const fn", ty),
    };

    let mut out = format!(
        "    /// Whether `value` is a `{0}` the venue document lists for `iteration`.\n    #[inline]\n",
        field.name
    );
    // every value holds in every iteration: one `matches!`, since clippy asks
    // for it over a match whose arms are all `true`
    if conditions.iter().all(Option::is_none) {
        out.push_str(&format!(
            "    pub {qualifier} {}_is_valid(value: {param}, _iteration: u8) -> bool {{\n        matches!(value, {})\n    }}\n\n",
            field.name,
            value_pattern(&arms)
        ));
        return out;
    }

    out.push_str(&format!(
        "    pub {qualifier} {}_is_valid(value: {param}, iteration: u8) -> bool {{\n        match value {{\n",
        field.name
    ));
    for (arm, condition) in arms.iter().zip(&conditions) {
        match condition {
            None => out.push_str(&format!("            {} => true,\n", arm.literal)),
            Some(pattern) => out.push_str(&format!(
                "            {} => matches!(iteration, {pattern}),\n",
                arm.literal
            )),
        }
    }
    out.push_str("            _ => false,\n        }\n    }\n\n");
    out
}

/// parity test for the value checks of one generated type (`type_name`, a view
/// or a builder): every declared value against every iteration of the schema,
/// plus one value the schema does not declare. Empty when no field lists values.
pub(super) fn emit_value_parity(
    s: &SchemaFile,
    type_name: &str,
    method: &str,
    fields: &[Field],
) -> String {
    if fields.iter().all(|f| f.values.is_empty()) {
        return String::new();
    }
    let iterations = s.iterations();
    let mut out = format!("#[test]\nfn values_{method}() {{\n");

    for field in fields.iter().filter(|f| !f.values.is_empty()) {
        let arms = value_arms(field);
        for arm in &arms {
            for iteration in &iterations {
                let valid = arm.ranges.iter().any(|range| range.contains(iteration.id));
                out.push_str(&format!(
                    "    assert!({}{type_name}::{}_is_valid({type_name}::{}, {}));\n",
                    if valid { "" } else { "!" },
                    field.name,
                    arm.constant,
                    iteration.id
                ));
            }
        }
        if let Some(undeclared) = undeclared_literal(field, &arms) {
            out.push_str(&format!(
                "    assert!(!{type_name}::{}_is_valid({undeclared}, LATEST));\n",
                field.name
            ));
        }
    }
    out.push_str("}\n\n");
    out
}

/// a value of the field's type that the schema does not declare: an all-zero
/// array for alpha (declared values are printable), else the smallest number
/// from 0 to 127, a span that fits every integer class.
fn undeclared_literal(field: &Field, arms: &[ValueArm]) -> Option<String> {
    if field.class == TypeClass::Alpha {
        return Some(format!("&[0u8; {}]", field.width));
    }
    (0..=127i64)
        .find(|n| arms.iter().all(|arm| arm.wire != WireValue::Int(*n)))
        .map(|n| n.to_string())
}
