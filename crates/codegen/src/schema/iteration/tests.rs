use super::*;

/// a schema at `doc_version` 7.0 with the given `iterations:` block and kinds.
fn schema(iterations: &str, kinds: &str) -> Result<SchemaFile, SchemaError> {
    let yaml = format!(
        "venue: toyv\nprotocol: toyp\ndoc_version: \"7.0\"\nmajor: 2\nendianness: be\n{iterations}\nkinds:\n{kinds}"
    );
    let schema: SchemaFile = serde_yaml_ng::from_str(&yaml).expect("fixture parses");
    schema.validate().map(|()| schema)
}

const THREE: &str = r#"iterations:
  - { id: 4, doc_version: "4.0", effective: 20250918 }
  - { id: 5, doc_version: "5.0" }
  - { id: 7, doc_version: "7.0", effective: 20261014 }"#;

/// one fixed kind `Case` whose only field `v` has `class`, `width` and `values`.
fn one_field(class: &str, width: u16, values: &str) -> String {
    format!(
        "  - name: Case\n    byte: \"C\"\n    byte_len: {}\n    fields:\n      - name: v\n        width: {width}\n        class: {class}\n        values:\n{values}",
        width + 1
    )
}

const PLAIN_KIND: &str = "  - name: Case\n    byte: \"C\"\n    byte_len: 2\n    fields:\n      - { name: v, width: 1, class: code }\n";

// Ids need not be contiguous and a date may be absent; the list must come back
// in file order because a range and the date lookup both walk it oldest first.
#[test]
fn iterations_parse_in_file_order() {
    let schema = schema(THREE, PLAIN_KIND).expect("valid schema");

    let got: Vec<(u8, &str, Option<u32>)> = schema
        .iterations
        .iter()
        .map(|decl| (decl.id, decl.doc_version.as_str(), decl.effective))
        .collect();
    assert_eq!(
        got,
        [
            (4, "4.0", Some(20250918)),
            (5, "5.0", None),
            (7, "7.0", Some(20261014))
        ]
    );
    assert_eq!(schema.iterations(), schema.iterations);
}

// Every schema written before the key existed is one revision. It gets id 1,
// never 0, because 0 in a capture header means no revision was recorded.
#[test]
fn file_without_iterations_implies_id_1() {
    let schema = schema("", PLAIN_KIND).expect("valid schema");

    assert!(schema.iterations.is_empty());
    assert_eq!(
        schema.iterations(),
        [IterationDecl {
            id: 1,
            doc_version: "7.0".to_string(),
            effective: None,
        }]
    );
}

// Bounds are inclusive on both ends: `until: 4` keeps the kind in 4 and drops
// it from 5, and `since: 5` is the reverse.
#[test]
fn kind_range_derives_kind_set() {
    let kinds = "  - name: Old\n    byte: \"C\"\n    until: 4\n    variable: true\n  - name: New\n    byte: \"N\"\n    since: 5\n    variable: true\n  - name: Always\n    byte: \"A\"\n    variable: true\n";
    let schema = schema(THREE, kinds).expect("valid schema");

    let live_at = |id: u8| -> Vec<&str> {
        schema
            .kinds
            .iter()
            .filter(|kind| kind.range.contains(id))
            .map(|kind| kind.name.as_str())
            .collect()
    };
    assert_eq!(live_at(4), ["Old", "Always"]);
    assert_eq!(live_at(5), ["New", "Always"]);
    assert_eq!(live_at(7), ["New", "Always"]);
}

// A code field takes a character or its number, an integer field a signed
// number, an alpha field a string that is padded to the field width.
#[test]
fn values_parse_on_each_class() {
    let code = schema(
        THREE,
        &one_field(
            "code",
            1,
            "          - { value: \"B\", name: buy }\n          - { value: 3, name: cancelled, since: 5 }\n",
        ),
    )
    .expect("code values");
    let field = &code.kinds[0].fields[0];
    assert_eq!(
        field.values[0].value.resolve(field.class, 1),
        Ok(WireValue::Int(66))
    );
    assert_eq!(
        field.values[1].value.resolve(field.class, 1),
        Ok(WireValue::Int(3))
    );
    assert_eq!(field.values[1].range.since, Some(5));

    let signed = schema(
        THREE,
        &one_field(
            "i8",
            1,
            "          - { value: -1, name: unset, until: 4 }\n",
        ),
    )
    .expect("i8 value");
    let field = &signed.kinds[0].fields[0];
    assert_eq!(
        field.values[0].value.resolve(field.class, 1),
        Ok(WireValue::Int(-1))
    );

    let alpha = schema(
        THREE,
        &one_field("alpha", 4, "          - { value: \"M\", name: main }\n"),
    )
    .expect("alpha value");
    let field = &alpha.kinds[0].fields[0];
    assert_eq!(
        field.values[0].value.resolve(field.class, 4),
        Ok(WireValue::Bytes(b"M   ".to_vec()))
    );
}

fn value_invalid(class: &str, width: u16, value: &str) -> String {
    let values = format!("          - {{ value: {value}, name: x }}\n");
    match schema(THREE, &one_field(class, width, &values)) {
        Err(SchemaError::ValueInvalid {
            kind,
            field,
            detail,
        }) => {
            assert_eq!((kind.as_str(), field.as_str()), ("Case", "v"));
            detail
        }
        other => panic!("expected ValueInvalid, got {other:?}"),
    }
}

#[test]
fn rejects_value_that_does_not_fit_its_field() {
    assert!(value_invalid("i8", 1, "200").contains("outside -128 to 127"));
    assert!(value_invalid("u8", 1, "-1").contains("outside 0 to 255"));
    assert!(value_invalid("code", 1, "256").contains("outside 0 to 255"));
    assert!(value_invalid("code", 1, "\"AB\"").contains("one printable ascii character"));
    assert!(value_invalid("i16", 2, "\"A\"").contains("must be an integer"));
    assert!(value_invalid("alpha", 4, "7").contains("quoted string"));
}

#[test]
fn alpha_value_longer_than_width_is_rejected() {
    assert!(value_invalid("alpha", 4, "\"MAINB\"").contains("1 to 4 printable"));
}

#[test]
fn rejects_value_name_that_is_not_an_identifier() {
    let values = "          - { value: 1, name: Main-Board }\n";
    let err = schema(THREE, &one_field("code", 1, values)).expect_err("bad name");
    assert!(matches!(err, SchemaError::ValueInvalid { .. }), "{err:?}");
}

fn iteration_invalid(iterations: &str) -> (u8, String) {
    match schema(iterations, PLAIN_KIND) {
        Err(SchemaError::IterationInvalid { id, detail }) => (id, detail),
        other => panic!("expected IterationInvalid, got {other:?}"),
    }
}

#[test]
fn rejects_iteration_id_zero() {
    let (id, _) = iteration_invalid("iterations:\n  - { id: 0, doc_version: \"7.0\" }");
    assert_eq!(id, 0);
}

#[test]
fn rejects_duplicate_iteration_id() {
    let (id, detail) = iteration_invalid(
        "iterations:\n  - { id: 6, doc_version: \"6.0\" }\n  - { id: 6, doc_version: \"7.0\" }",
    );
    assert_eq!(id, 6);
    assert!(detail.contains("greater than 6"), "{detail}");
}

#[test]
fn rejects_descending_ids_or_dates() {
    let (id, _) = iteration_invalid(
        "iterations:\n  - { id: 6, doc_version: \"6.0\" }\n  - { id: 5, doc_version: \"7.0\" }",
    );
    assert_eq!(id, 5);

    // the entry between the two dated ones has no date and is skipped
    let (id, detail) = iteration_invalid(
        "iterations:\n  - { id: 4, doc_version: \"4.0\", effective: 20260422 }\n  - { id: 5, doc_version: \"5.0\" }\n  - { id: 7, doc_version: \"7.0\", effective: 20260422 }",
    );
    assert_eq!(id, 7);
    assert!(detail.contains("must be after 20260422"), "{detail}");
}

#[test]
fn rejects_last_doc_version_mismatch() {
    let (id, detail) = iteration_invalid(
        "iterations:\n  - { id: 6, doc_version: \"6.0\" }\n  - { id: 7, doc_version: \"7.1\" }",
    );
    assert_eq!(id, 7);
    assert!(
        detail.contains("\"7.1\"") && detail.contains("\"7.0\""),
        "{detail}"
    );
}

#[test]
fn rejects_range_on_unknown_iteration() {
    let kind = "  - name: Old\n    byte: \"C\"\n    until: 6\n    variable: true\n";
    match schema(THREE, kind) {
        Err(SchemaError::RangeUnknownIteration { at, id }) => {
            assert_eq!((at.as_str(), id), ("kind Old", 6));
        }
        other => panic!("expected RangeUnknownIteration, got {other:?}"),
    }

    let values = "          - { value: 1, name: active, since: 9 }\n";
    match schema(THREE, &one_field("code", 1, values)) {
        Err(SchemaError::RangeUnknownIteration { at, id }) => {
            assert_eq!((at.as_str(), id), ("kind Case field v value active", 9));
        }
        other => panic!("expected RangeUnknownIteration, got {other:?}"),
    }
}

// The implied iteration has id 1, but a file that declares no list has no
// history to refer to, so `since: 1` is refused too.
#[test]
fn rejects_range_without_iterations() {
    let kind = "  - name: Old\n    byte: \"C\"\n    since: 1\n    variable: true\n";
    let err = schema("", kind).expect_err("range without a list");
    assert!(
        matches!(err, SchemaError::RangeUnknownIteration { id: 1, .. }),
        "{err:?}"
    );
}

#[test]
fn rejects_range_whose_since_is_after_until() {
    let kind = "  - name: Old\n    byte: \"C\"\n    since: 7\n    until: 4\n    variable: true\n";
    let err = schema(THREE, kind).expect_err("empty range");
    assert!(
        matches!(
            err,
            SchemaError::RangeEmpty {
                since: 7,
                until: 4,
                ..
            }
        ),
        "{err:?}"
    );
}

fn value_clash(values: &str) -> (String, u8) {
    match schema(THREE, &one_field("code", 1, values)) {
        Err(SchemaError::ValueClashInIteration {
            values, iteration, ..
        }) => (values, iteration),
        other => panic!("expected ValueClashInIteration, got {other:?}"),
    }
}

// The clash is reported at the first iteration both values are live in. A
// character and its number are one wire value.
#[test]
fn rejects_value_clash_in_one_iteration() {
    let (values, iteration) = value_clash(
        "          - { value: 3, name: cancelled, until: 5 }\n          - { value: 3, name: expired, since: 5 }\n",
    );
    assert_eq!((values.as_str(), iteration), ("cancelled, expired", 5));

    let (values, iteration) = value_clash(
        "          - { value: \"A\", name: ask }\n          - { value: 65, name: also_ask }\n",
    );
    assert_eq!((values.as_str(), iteration), ("ask, also_ask", 4));
}

fn value_invalid_detail(kinds: &str) -> String {
    match schema(THREE, kinds) {
        Err(SchemaError::ValueInvalid { detail, .. }) => detail,
        other => panic!("expected ValueInvalid, got {other:?}"),
    }
}

// Each value becomes a constant on the view type, so a name is taken once per
// field even when the two ranges never meet, and two fields of one kind cannot
// spell the same constant between them.
#[test]
fn rejects_values_that_generate_one_constant() {
    let detail = value_invalid_detail(&one_field(
        "code",
        1,
        "          - { value: 1, name: active, until: 5 }\n          - { value: 2, name: active, since: 7 }\n",
    ));
    assert!(detail.contains("V_ACTIVE"), "{detail}");

    let detail = value_invalid_detail(
        "  - name: Case\n    byte: \"C\"\n    byte_len: 3\n    fields:\n      - name: side\n        width: 1\n        class: code\n        values:\n          - { value: 1, name: kind_buy }\n      - name: side_kind\n        width: 1\n        class: code\n        values:\n          - { value: 1, name: buy }\n",
    );
    assert!(detail.contains("SIDE_KIND_BUY"), "{detail}");
}

// The check for a field's values is an associated function named after the
// field, so a second field of that name would define it twice.
#[test]
fn rejects_field_named_like_a_value_check() {
    let kinds = "  - name: Case\n    byte: \"C\"\n    byte_len: 3\n    fields:\n      - name: side\n        width: 1\n        class: code\n        values:\n          - { value: 1, name: buy }\n      - { name: side_is_valid, width: 1, class: code }\n";
    let err = schema(THREE, kinds).expect_err("field shadows the check");
    assert!(matches!(err, SchemaError::BadName { .. }), "{err:?}");
}

// A venue may give a wire value a new meaning in a later revision; the two
// declarations never coexist, so the schema is valid.
#[test]
fn value_reused_in_disjoint_ranges_is_allowed() {
    let values = "          - { value: 3, name: cancelled, until: 4 }\n          - { value: 3, name: expired, since: 5 }\n";
    schema(THREE, &one_field("code", 1, values)).expect("disjoint ranges do not clash");
}

// The generated dispatch matches on the type byte alone, so a byte cannot move
// to another kind in a later revision even when the two ranges never meet.
#[test]
fn shared_byte_is_rejected_even_when_ranges_are_disjoint() {
    let kinds = "  - name: Old\n    byte: \"C\"\n    until: 4\n    variable: true\n  - name: New\n    byte: \"C\"\n    since: 5\n    variable: true\n";
    let err = schema(THREE, kinds).expect_err("shared byte");
    assert!(
        matches!(err, SchemaError::DuplicateByte { byte: 'C', .. }),
        "{err:?}"
    );
}

/// kind `Price` on byte `Q` with a 5-byte and a 9-byte layout, each given a
/// name and a range line such as `until: 4`.
fn two_layouts(old: (&str, &str), new: (&str, &str)) -> String {
    format!(
        "  - name: Price\n    byte: \"Q\"\n    layouts:\n      - name: {}\n        {}\n        byte_len: 5\n        fields:\n          - {{ name: px, width: 4, class: u32 }}\n      - name: {}\n        {}\n        byte_len: 9\n        fields:\n          - {{ name: px, width: 8, class: u64 }}\n",
        old.0, old.1, new.0, new.1
    )
}

// Emitters walk one form: a kind written with `fields` is one layout under the
// kind's name, and a kind with `layouts` yields each of them.
#[test]
fn layouts_parse_and_resolve() {
    let kinds = format!(
        "{}{PLAIN_KIND}",
        two_layouts(("PriceShort", "until: 4"), ("Price", "since: 5"))
    );
    let schema = schema(THREE, &kinds).expect("valid schema");

    let shapes = |kind: &Kind| -> Vec<String> {
        kind.layouts_resolved()
            .iter()
            .map(|l| {
                format!(
                    "{} {:?}..{:?} len {} fields {}",
                    l.name,
                    l.range.since,
                    l.range.until,
                    l.byte_len,
                    l.fields.len()
                )
            })
            .collect()
    };
    assert_eq!(
        shapes(&schema.kinds[0]),
        [
            "PriceShort None..Some(4) len 5 fields 1",
            "Price Some(5)..None len 9 fields 1"
        ]
    );
    assert_eq!(shapes(&schema.kinds[1]), ["Case None..None len 2 fields 1"]);
}

#[test]
fn variable_kind_resolves_to_no_layout() {
    let kind = "  - name: Blob\n    byte: \"B\"\n    variable: true\n";
    let schema = schema(THREE, kind).expect("valid schema");
    assert!(schema.kinds[0].layouts_resolved().is_empty());
}

#[test]
fn rejects_overlapping_layouts() {
    let kinds = two_layouts(("PriceShort", "until: 5"), ("Price", "since: 5"));
    match schema(THREE, &kinds) {
        Err(SchemaError::LayoutOverlap {
            kind,
            layouts,
            iteration,
        }) => {
            assert_eq!(
                (kind.as_str(), layouts.as_str(), iteration),
                ("Price", "PriceShort, Price", 5)
            );
        }
        other => panic!("expected LayoutOverlap, got {other:?}"),
    }
}

#[test]
fn rejects_layout_gap() {
    let kinds = two_layouts(("PriceShort", "until: 4"), ("Price", "since: 7"));
    let err = schema(THREE, &kinds).expect_err("iteration 5 has no layout");
    assert!(
        matches!(&err, SchemaError::LayoutGap { kind, iteration: 5 } if kind == "Price"),
        "{err:?}"
    );
}

fn layout_invalid(iterations: &str, kinds: &str) -> String {
    match schema(iterations, kinds) {
        Err(SchemaError::LayoutInvalid { kind, detail }) => {
            assert_eq!(kind, "Price");
            detail
        }
        other => panic!("expected LayoutInvalid, got {other:?}"),
    }
}

#[test]
fn rejects_newest_layout_with_other_name() {
    let kinds = two_layouts(("Price", "until: 4"), ("PriceLong", "since: 5"));
    let detail = layout_invalid(THREE, &kinds);
    assert!(
        detail.contains("PriceLong") && detail.contains("must be named Price"),
        "{detail}"
    );
}

// The kind ends at 4, so a layout that starts at 5 can never be selected.
#[test]
fn rejects_layout_outside_the_kind_range() {
    let kinds = two_layouts(("Price", "until: 4"), ("PriceLong", "since: 5"))
        .replace("    byte: \"Q\"\n", "    byte: \"Q\"\n    until: 4\n");
    let detail = layout_invalid(THREE, &kinds);
    assert!(detail.contains("PriceLong covers no iteration"), "{detail}");
}

#[test]
fn rejects_layouts_beside_fields() {
    let kinds = two_layouts(("PriceShort", "until: 4"), ("Price", "since: 5"))
        .replace("    layouts:\n", "    byte_len: 9\n    layouts:\n");
    assert!(layout_invalid(THREE, &kinds).contains("never both"));
}

#[test]
fn rejects_layouts_without_iterations() {
    let kinds = "  - name: Price\n    byte: \"Q\"\n    layouts:\n      - name: Price\n        byte_len: 5\n        fields:\n          - { name: px, width: 4, class: u32 }\n";
    assert!(layout_invalid("", kinds).contains("declare iterations"));
}

// A layout name becomes a view type and a visitor method beside the kinds', so
// it obeys the same uniqueness rule.
#[test]
fn rejects_layout_name_taken_by_a_kind() {
    let kinds = format!(
        "  - name: PriceShort\n    byte: \"S\"\n    variable: true\n{}",
        two_layouts(("PriceShort", "until: 4"), ("Price", "since: 5"))
    );
    let err = schema(THREE, &kinds).expect_err("name collision");
    assert!(
        matches!(&err, SchemaError::BadName { kind, detail } if kind == "PriceShort" && detail == "duplicate kind name"),
        "{err:?}"
    );
}

// Each layout is checked by the same width rules as a plain kind, and the
// message says which layout failed.
#[test]
fn layout_fields_pass_the_width_rules() {
    let kinds = two_layouts(("PriceShort", "until: 4"), ("Price", "since: 5"))
        .replace("byte_len: 5", "byte_len: 6");
    match schema(THREE, &kinds) {
        Err(SchemaError::WidthSum {
            kind,
            declared,
            derived,
        }) => assert_eq!(
            (kind.as_str(), declared, derived),
            ("Price layout PriceShort", 6, 5)
        ),
        other => panic!("expected WidthSum, got {other:?}"),
    }
}
