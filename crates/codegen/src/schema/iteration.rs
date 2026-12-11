//! Revisions of a venue document inside one protocol major: the declared list,
//! the ranges that refer to it, the values a field enumerates, and the rules
//! that keep the three consistent.

use std::collections::HashSet;

use serde::Deserialize;

use super::{Field, Kind, SchemaError, SchemaFile, TypeClass, banned_doc_token, is_snake_ident};

/// One revision of the venue document, as the schema file declares it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct IterationDecl {
    /// identifier within the protocol major; never 0, ascending in file order.
    pub id: u8,
    /// the venue's own version label for the revision.
    pub doc_version: String,
    /// first trade date the revision applies to, `YYYYMMDD`. absent = unknown.
    pub effective: Option<u32>,
}

/// Inclusive iteration id bounds (`since`, `until`); an absent bound is open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub struct IterationRange {
    pub since: Option<u8>,
    pub until: Option<u8>,
}

impl IterationRange {
    /// whether iteration `id` lies inside the range.
    #[must_use]
    pub fn contains(self, id: u8) -> bool {
        self.since.is_none_or(|since| since <= id) && self.until.is_none_or(|until| id <= until)
    }
}

/// A value as the schema file spells it: a YAML integer or a string.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum CodeLiteral {
    Int(i64),
    Text(String),
}

/// A literal resolved against its field: the integer an accessor returns, or
/// the bytes an alpha field carries, right-padded with spaces to the width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireValue {
    Int(i64),
    Bytes(Vec<u8>),
}

/// One value the venue document enumerates for a field.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CodeValue {
    pub value: CodeLiteral,
    /// snake_case name of the value; the generated constant is named after it.
    pub name: String,
    /// iterations the value is valid in; open = every iteration.
    #[serde(flatten)]
    pub range: IterationRange,
    /// venue-doc prose for this value.
    pub doc: Option<String>,
}

/// One fixed layout of a kind, for the iterations in `range`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Layout {
    /// PascalCase name of the generated view. The layout that covers the newest
    /// iteration has the kind's own name.
    pub name: String,
    #[serde(flatten)]
    pub range: IterationRange,
    pub byte_len: u16,
    pub fields: Vec<Field>,
}

impl CodeValue {
    /// name of the generated constant for this value of `field`:
    /// `<FIELD>_<NAME>` in upper case.
    #[must_use]
    pub fn const_name(&self, field: &str) -> String {
        format!("{field}_{}", self.name).to_ascii_uppercase()
    }
}

impl CodeLiteral {
    /// resolve the literal for a field of `class` and `width`.
    ///
    /// A `code` field takes an integer 0 to 255 or one printable character, an
    /// integer field takes an integer its class can hold, and an alpha field
    /// takes a string no longer than the field.
    ///
    /// # Errors
    ///
    /// Returns the reason when the literal does not fit the field.
    pub fn resolve(&self, class: TypeClass, width: u16) -> Result<WireValue, String> {
        match (class, self) {
            (TypeClass::Alpha, CodeLiteral::Text(text)) => {
                if text.is_empty() || text.len() > usize::from(width) || !is_printable(text) {
                    return Err(format!(
                        "alpha value {text:?} must be 1 to {width} printable ascii characters"
                    ));
                }
                let mut bytes = text.clone().into_bytes();
                bytes.resize(usize::from(width), b' ');
                Ok(WireValue::Bytes(bytes))
            }
            (TypeClass::Code, CodeLiteral::Text(text)) => match text.as_bytes() {
                [byte] if is_printable(text) => Ok(WireValue::Int(i64::from(*byte))),
                _ => Err(format!(
                    "code value {text:?} must be one printable ascii character or an integer"
                )),
            },
            (_, CodeLiteral::Text(text)) => {
                Err(format!("value {text:?} must be an integer for this class"))
            }
            (_, CodeLiteral::Int(n)) => {
                let Some((min, max)) = int_bounds(class) else {
                    return Err(format!("alpha value {n} must be a quoted string"));
                };
                if *n < min || *n > max {
                    return Err(format!("value {n} is outside {min} to {max}"));
                }
                Ok(WireValue::Int(*n))
            }
        }
    }
}

fn is_printable(text: &str) -> bool {
    text.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
}

/// integers a field of `class` can carry; `None` for alpha, which has no
/// integer form. A `u64` value above `i64::MAX` cannot be written as a literal.
fn int_bounds(class: TypeClass) -> Option<(i64, i64)> {
    Some(match class {
        TypeClass::U8 | TypeClass::Code => (0, i64::from(u8::MAX)),
        TypeClass::U16 => (0, i64::from(u16::MAX)),
        TypeClass::U32 => (0, i64::from(u32::MAX)),
        TypeClass::U48 => (0, (1 << 48) - 1),
        TypeClass::U64 => (0, i64::MAX),
        TypeClass::I8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
        TypeClass::I16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
        TypeClass::I32 => (i64::from(i32::MIN), i64::from(i32::MAX)),
        TypeClass::I64 => (i64::MIN, i64::MAX),
        TypeClass::Alpha => return None,
    })
}

/// the declared list is well formed: no id 0, ids and stated effective dates
/// ascend, and the newest entry is the document the file transcribes.
pub(super) fn validate_declared(schema: &SchemaFile) -> Result<(), SchemaError> {
    let invalid = |id: u8, detail: String| Err(SchemaError::IterationInvalid { id, detail });
    let mut last_id = 0u8;
    let mut last_effective = 0u32;

    for decl in &schema.iterations {
        if decl.id == 0 {
            return invalid(
                0,
                "id 0 means a capture that records no iteration".to_string(),
            );
        }
        if decl.id <= last_id {
            return invalid(
                decl.id,
                format!("id must be greater than {last_id}, the one before it"),
            );
        }
        last_id = decl.id;

        if let Some(effective) = decl.effective {
            if effective <= last_effective {
                return invalid(
                    decl.id,
                    format!("effective date {effective} must be after {last_effective}"),
                );
            }
            last_effective = effective;
        }
    }

    if let Some(newest) = schema.iterations.last()
        && newest.doc_version != schema.doc_version
    {
        return invalid(
            newest.id,
            format!(
                "doc_version {:?} must equal the file's doc_version {:?}",
                newest.doc_version, schema.doc_version
            ),
        );
    }
    Ok(())
}

/// both bounds name a declared iteration and `since` is not after `until`. A
/// file that declares no list has nothing for a bound to name, so any bound
/// is refused there. `at` names the kind, field and value for the message.
pub(super) fn validate_range(
    declared: &[IterationDecl],
    range: IterationRange,
    at: impl Fn() -> String,
) -> Result<(), SchemaError> {
    for id in [range.since, range.until].into_iter().flatten() {
        if !declared.iter().any(|decl| decl.id == id) {
            return Err(SchemaError::RangeUnknownIteration { at: at(), id });
        }
    }
    if let (Some(since), Some(until)) = (range.since, range.until)
        && since > until
    {
        return Err(SchemaError::RangeEmpty {
            at: at(),
            since,
            until,
        });
    }
    Ok(())
}

/// every value of `field` has a usable name of its own, fits the field, and
/// shares its wire value with no other value in any iteration. `consts` holds
/// the constant names the layout has claimed so far; two fields whose values
/// would generate one constant name are refused.
pub(super) fn validate_values(
    schema: &SchemaFile,
    kind: &str,
    field: &Field,
    consts: &mut HashSet<String>,
) -> Result<(), SchemaError> {
    let value_invalid = |detail: String| SchemaError::ValueInvalid {
        kind: kind.to_string(),
        field: field.name.clone(),
        detail,
    };
    let iterations = schema.iterations();
    let mut seen: Vec<(WireValue, &CodeValue)> = Vec::with_capacity(field.values.len());

    for value in &field.values {
        if !is_snake_ident(&value.name) {
            return Err(value_invalid(format!(
                "value name {} is not a valid snake_case identifier",
                value.name
            )));
        }
        if let Some(doc) = &value.doc
            && let Some(token) = banned_doc_token(doc)
        {
            return Err(SchemaError::DocBannedToken {
                kind: kind.to_string(),
                field: Some(format!("{} value {}", field.name, value.name)),
                token,
            });
        }
        if !consts.insert(value.const_name(&field.name)) {
            return Err(value_invalid(format!(
                "value {} generates constant {}, which is already taken",
                value.name,
                value.const_name(&field.name)
            )));
        }
        validate_range(&schema.iterations, value.range, || {
            format!("kind {kind} field {} value {}", field.name, value.name)
        })?;
        let wire = value
            .value
            .resolve(field.class, field.width)
            .map_err(value_invalid)?;

        for (other_wire, other) in &seen {
            if *other_wire != wire {
                continue;
            }
            let shared = iterations
                .iter()
                .find(|decl| value.range.contains(decl.id) && other.range.contains(decl.id));
            if let Some(shared) = shared {
                return Err(SchemaError::ValueClashInIteration {
                    kind: kind.to_string(),
                    field: field.name.clone(),
                    values: format!("{}, {}", other.name, value.name),
                    iteration: shared.id,
                });
            }
        }
        seen.push((wire, value));
    }
    Ok(())
}

/// the layouts of `kind` replace `fields` and `byte_len`, and exactly one of
/// them covers each iteration the kind exists in. The one that covers the
/// newest such iteration has the kind's name, so the newest view keeps the
/// type name a kind with one layout has.
pub(super) fn validate_layouts(schema: &SchemaFile, kind: &Kind) -> Result<(), SchemaError> {
    let invalid = |detail: String| SchemaError::LayoutInvalid {
        kind: kind.name.clone(),
        detail,
    };
    if kind.byte_len.is_some() || !kind.fields.is_empty() {
        return Err(invalid(
            "a kind has fields with byte_len, or layouts, never both".to_string(),
        ));
    }
    if !kind.appendage.is_empty() {
        return Err(invalid(
            "layouts are not supported on a kind with an appendage".to_string(),
        ));
    }
    if schema.iterations.is_empty() {
        return Err(invalid(
            "layouts need the schema to declare iterations".to_string(),
        ));
    }

    let mut names: HashSet<&str> = HashSet::new();
    for layout in &kind.layouts {
        if !names.insert(&layout.name) {
            return Err(invalid(format!("duplicate layout name {}", layout.name)));
        }
        if layout.fields.is_empty() {
            return Err(invalid(format!("layout {} has no fields", layout.name)));
        }
        validate_range(&schema.iterations, layout.range, || {
            format!("kind {} layout {}", kind.name, layout.name)
        })?;
    }

    let mut used: HashSet<&str> = HashSet::new();
    let mut newest: Option<&Layout> = None;
    for decl in schema
        .iterations
        .iter()
        .filter(|d| kind.range.contains(d.id))
    {
        let mut covering = kind.layouts.iter().filter(|l| l.range.contains(decl.id));
        let Some(layout) = covering.next() else {
            return Err(SchemaError::LayoutGap {
                kind: kind.name.clone(),
                iteration: decl.id,
            });
        };
        if let Some(second) = covering.next() {
            return Err(SchemaError::LayoutOverlap {
                kind: kind.name.clone(),
                layouts: format!("{}, {}", layout.name, second.name),
                iteration: decl.id,
            });
        }
        used.insert(&layout.name);
        newest = Some(layout);
    }

    if let Some(unused) = kind
        .layouts
        .iter()
        .find(|l| !used.contains(l.name.as_str()))
    {
        return Err(invalid(format!(
            "layout {} covers no iteration the kind exists in",
            unused.name
        )));
    }
    if let Some(newest) = newest
        && newest.name != kind.name
    {
        return Err(invalid(format!(
            "layout {} covers the newest iteration and must be named {}",
            newest.name, kind.name
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
