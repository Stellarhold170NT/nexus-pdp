//! The composite record identity of the store keys (ADR-006, CONTRACT
//! §8): the reference image stores facts at record ids that carry the
//! identity, and the store keys follow the two observed forms — the
//! scalar numeric id style for actors (`actor:42`) and the composite id
//! of type plus id for instances (`instance:[document,123]`).
//!
//! [`RecordKey::parse`] normalizes every accepted spelling of one of the
//! two forms into the parsed identity, and [`RecordKey::reconstruct`]
//! rebuilds the one canonical key string of that identity. The read and
//! write paths resolve each key through both steps, so the same fact
//! lands on — and is read from — exactly one row, whatever spelling
//! carried it. A key in neither observed form passes through verbatim,
//! which preserves the identity of keys this grammar never claimed.

/// The id half of a shaped record key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecordId {
    /// `table:id` — the scalar, numeric id style actor facts carry
    /// (`actor:42`); a digit run folds to its one decimal form, so
    /// `actor:042` is the same identity as `actor:42`.
    Scalar(String),
    /// `table:[id0,id1,...]` — the composite id of type plus id instance
    /// facts carry (`instance:[document,123]`); the parts are strings and
    /// never fold, matching the `array<string>` ids of the reference.
    Composite(Vec<String>),
}

/// One record key: either one of the two observed identity forms, or a
/// key the grammar does not claim, carried verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecordKey {
    Shaped {
        table: String,
        id: RecordId,
    },
    /// Not one of the observed forms; the raw key is the identity.
    Verbatim(String),
}

impl RecordKey {
    /// Normalizes a raw store key into the parsed record identity.
    pub(crate) fn parse(raw: &str) -> Self {
        let Some((table, rest)) = raw.split_once(':') else {
            return Self::Verbatim(raw.to_string());
        };
        if !is_table(table) {
            return Self::Verbatim(raw.to_string());
        }
        if rest.starts_with('[') && rest.ends_with(']') {
            match split_parts(&rest[1..rest.len() - 1]) {
                Some(parts) => Self::Shaped {
                    table: table.to_string(),
                    id: RecordId::Composite(parts),
                },
                None => Self::Verbatim(raw.to_string()),
            }
        } else {
            match scalar(rest) {
                Some(scalar) => Self::Shaped {
                    table: table.to_string(),
                    id: RecordId::Scalar(scalar),
                },
                None => Self::Verbatim(raw.to_string()),
            }
        }
    }

    /// Rebuilds the canonical key string of the identity: the one string
    /// every spelling of this identity normalizes to.
    pub(crate) fn reconstruct(&self) -> String {
        match self {
            Self::Verbatim(raw) => raw.clone(),
            Self::Shaped { table, id } => match id {
                RecordId::Scalar(scalar) => format!("{table}:{scalar}"),
                RecordId::Composite(parts) => {
                    let parts: Vec<String> = parts.iter().map(|part| quoted(part)).collect();
                    format!("{table}:[{}]", parts.join(","))
                }
            },
        }
    }
}

/// Whether the text before the first colon is a table name: letters,
/// digits, or underscores, at least one of them.
fn is_table(table: &str) -> bool {
    !table.is_empty() && table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The scalar id of `table:rest`: trimmed, digits folded to the one
/// decimal form. `None` when the rest is empty or carries a quote the
/// grammar cannot re-express.
fn scalar(rest: &str) -> Option<String> {
    let token = rest.trim();
    if token.is_empty() || token.contains('\'') || token.contains('"') {
        return None;
    }
    Some(match token.parse::<u64>() {
        Ok(number) => number.to_string(),
        Err(_) => token.to_string(),
    })
}

/// Splits the inside of a composite id into its string parts: commas
/// separate parts outside quotes, a quoted run joins a part verbatim,
/// and outer whitespace plus one matching quote pair per part normalize
/// away. `None` when a quote never closes.
fn split_parts(inner: &str) -> Option<Vec<String>> {
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut raw_parts: Vec<String> = Vec::new();
    let mut raw = String::new();
    let mut quote: Option<char> = None;
    for ch in inner.chars() {
        match quote {
            Some(open) => {
                if ch == open {
                    quote = None;
                }
                raw.push(ch);
            }
            None if ch == ',' => raw_parts.push(std::mem::take(&mut raw)),
            None if ch == '\'' || ch == '"' => {
                quote = Some(ch);
                raw.push(ch);
            }
            None => raw.push(ch),
        }
    }
    if quote.is_some() {
        return None;
    }
    raw_parts.push(raw);
    raw_parts.iter().map(|raw| unquote(raw)).collect()
}

/// One raw part of a composite id: the string it carries once the outer
/// whitespace and one matching quote pair are gone. `None` when the part
/// still carries a quote the grammar cannot re-express.
fn unquote(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let body = match (trimmed.chars().next(), trimmed.chars().last()) {
        (Some(open), Some(close))
            if open == close && (open == '\'' || open == '"') && trimmed.len() >= 2 =>
        {
            &trimmed[1..trimmed.len() - 1]
        }
        _ => trimmed,
    };
    if body.contains('\'') || body.contains('"') {
        return None;
    }
    Some(body.to_string())
}

/// The canonical text of one composite part: quoted when the grammar
/// needs the quotes for the part to survive the split, bare otherwise.
fn quoted(part: &str) -> String {
    let bare = !part.is_empty()
        && part.chars().all(|c| {
            !c.is_whitespace() && !matches!(c, ',' | '[' | ']' | '\'' | '"')
        });
    if bare {
        part.to_string()
    } else {
        format!("'{part}'")
    }
}

#[cfg(test)]
#[path = "record_key_tests.rs"]
mod tests;
