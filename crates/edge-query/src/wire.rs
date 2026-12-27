//! The request side of the loopback protocol: how the ids and the filters
//! OPA's query plug-in puts on the request line are read back.
//!
//! The plug-in concatenates an id into the URL unescaped and lets its URL
//! library parse the result, so the request line does not always say which
//! id was meant:
//!
//! - `/` arrives as it is, so an id may span path segments. The id is the
//!   whole text between the route prefix and the final `/triples`.
//! - `?` moves the rest of the id and the `/triples` suffix into the query
//!   string. Such a request matches no route, or carries a raw `/` in its
//!   query string, which the plug-in never writes for a filter value; both
//!   are refused.
//! - `#` cuts the rest of the id and the suffix off, so the request
//!   matches no route. An id that itself contains `/triples#` arrives
//!   exactly like the shorter id in front of it; nothing on the request
//!   tells the two apart, so such keys must be refused before they reach
//!   the policy.
//! - `%XX` inside an id is sent as it is, while the library also writes
//!   `%XX` for characters such as a space or `|`. [`path_id`] resolves
//!   every case the text decides, and hands out the second reading where
//!   it does not.

/// The id one request path names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathId {
    /// The id the request is answered for.
    pub id: String,
    /// The second id that produces the same request line, if there is one:
    /// the id that literally contains the percent sequences. A record
    /// stored under it makes the request ambiguous.
    pub literal: Option<String>,
}

/// The filters of a triples request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriplesQuery {
    pub env_id: Option<String>,
    pub include_tenant_details: bool,
    /// The tenants the answer is limited to; empty means no limit.
    pub tenants: Vec<String>,
    /// The resource types the caller asks about; empty means every type.
    pub resources: Vec<String>,
    /// The `type:key` instances the caller asks about; empty means all.
    pub resource_instances: Vec<String>,
    /// The tenant roles the answer is limited to; empty means every role.
    /// The plug-in sends them when it asks for the users of a tenant.
    pub roles: Vec<String>,
}

/// The raw id text of a triples path: everything between the route prefix
/// and the last `/triples`. `None` when the path is no triples path.
pub(crate) fn triples_id<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    path.strip_prefix(prefix)?.strip_suffix("/triples")
}

/// Reads the raw path text of one id.
///
/// # Errors
/// Returns the reason when the text cannot be tied to one id.
pub(crate) fn path_id(raw: &str) -> Result<PathId, &'static str> {
    let exact = |id: &str| {
        Ok(PathId {
            id: id.to_string(),
            literal: None,
        })
    };
    if !raw.contains('%') {
        return exact(raw);
    }
    let bytes = percent_decode(raw.as_bytes()).ok_or("the id carries a broken percent sequence")?;
    if escape(&bytes) != raw {
        // The library never writes this form itself, so the percent
        // sequences are part of the id.
        return exact(raw);
    }
    // `?` and `#` cut the URL, `%` is decoded and a control character is
    // rejected, all before the request is written: none of them can stand
    // unescaped in the id, so their escaped form was in the id already.
    let only_escaped = |b: u8| matches!(b, b'%' | b'?' | b'#') || b.is_ascii_control();
    // These are escaped only next to a character that has to be; alone
    // they are sent as they are.
    let kept = |b: u8| b"!'()*[]".contains(&b);
    let escapes = escaped_bytes(raw);
    if escapes.iter().all(|&b| only_escaped(b) || kept(b)) {
        return exact(raw);
    }
    if escapes.iter().any(|&b| only_escaped(b)) {
        return Err("the id mixes literal percent sequences with escaped characters");
    }
    match String::from_utf8(bytes) {
        Ok(id) => Ok(PathId {
            id,
            literal: Some(raw.to_string()),
        }),
        // Ids are UTF-8 text, so the sequences were in the id.
        Err(_) => exact(raw),
    }
}

/// The bytes the percent sequences of an already validated text stand for.
fn escaped_bytes(raw: &str) -> Vec<u8> {
    raw.as_bytes()
        .windows(3)
        .filter(|window| window[0] == b'%')
        .filter_map(|window| Some(hex(window[1])? << 4 | hex(window[2])?))
        .collect()
}

/// The escaped path form Go's `net/url` writes.
fn escape(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric() || b"-_.~$&+,/:;=@".contains(&b) {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn percent_decode(raw: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(raw.len());
    let mut rest = raw;
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            let (&high, tail) = tail.split_first()?;
            let (&low, tail) = tail.split_first()?;
            out.push(hex(high)? << 4 | hex(low)?);
            rest = tail;
        } else {
            out.push(b);
            rest = tail;
        }
    }
    Some(out)
}

fn hex(b: u8) -> Option<u8> {
    char::from(b)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// Reads the query string of a triples request. Everything the plug-in
/// does not write is refused: an unexpected query string is what an id
/// with a `?` leaves behind, and answering it would answer another id.
///
/// # Errors
/// Returns the reason when the query string is not one the plug-in writes.
pub(crate) fn triples_query(raw: Option<&str>) -> Result<TriplesQuery, &'static str> {
    let mut query = TriplesQuery::default();
    let raw = raw.unwrap_or_default();
    if raw.contains('/') {
        return Err("the query string carries a part of the path");
    }
    let mut details = None;
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair
            .split_once('=')
            .ok_or("a query parameter has no value")?;
        let value = percent_decode(value.replace('+', " ").as_bytes())
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or("a query value is not encoded text")?;
        match key {
            "tenants" => query.tenants.push(value),
            "resources" => query.resources.push(value),
            "resource_instances" => query.resource_instances.push(value),
            "roles" => query.roles.push(value),
            "env_id" if query.env_id.is_none() => query.env_id = Some(value),
            "include_tenant_details" if details.is_none() => {
                details = Some(match value.as_str() {
                    "true" => true,
                    "false" => false,
                    _ => return Err("include_tenant_details is not a boolean"),
                });
            }
            _ => return Err("a query parameter is unknown or repeated"),
        }
    }
    query.include_tenant_details = details.unwrap_or(false);
    Ok(query)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact(id: &str) -> PathId {
        PathId {
            id: id.to_string(),
            literal: None,
        }
    }

    #[test]
    fn the_id_may_span_path_segments() {
        let id = |path| triples_id(path, "/v1/actors/");
        assert_eq!(id("/v1/actors/user:a/b/triples"), Some("user:a/b"));
        assert_eq!(
            id("/v1/actors/user:x/triples/triples"),
            Some("user:x/triples")
        );
        assert_eq!(id("/v1/actors/user:../z/triples"), Some("user:../z"));
        // What is left of `user:a?b` and `user:a#b`.
        assert_eq!(id("/v1/actors/user:a"), None);
    }

    #[test]
    fn a_plain_id_reads_as_it_is() {
        assert_eq!(path_id("user:a/b+c;d&e@f"), Ok(exact("user:a/b+c;d&e@f")));
    }

    #[test]
    fn an_escaped_character_decodes_and_names_its_second_reading() {
        for (raw, id) in [
            ("user:a%20b", "user:a b"),
            ("user:auth0%7C1", "user:auth0|1"),
            ("user:%C3%A9", "user:\u{e9}"),
            ("user:a%21b%20c", "user:a!b c"),
        ] {
            assert_eq!(
                path_id(raw),
                Ok(PathId {
                    id: id.to_string(),
                    literal: Some(raw.to_string())
                })
            );
        }
    }

    #[test]
    fn a_literal_percent_sequence_stays_part_of_the_id() {
        // None of these is a form the URL library writes for another id.
        for raw in [
            "user:a%2Fb",
            "user:a%2fb",
            "user:a%41",
            "user:a%7c1",
            "user:a%23b",
            "user:a%3Fb",
            "user:a%2541",
            "user:a%21b",
            "user:a!b%20c",
        ] {
            assert_eq!(path_id(raw), Ok(exact(raw)), "{raw}");
        }
    }

    #[test]
    fn an_undecidable_or_broken_id_is_refused() {
        assert!(path_id("user:a%20b%23c").is_err());
        assert!(path_id("user:a%zz").is_err());
        assert!(path_id("user:a%2").is_err());
    }

    #[test]
    fn the_filters_read_back() {
        assert_eq!(
            triples_query(Some("env_id=e%2Fn+v&include_tenant_details=true&resource_instances=doc%3A1&resources=doc&roles=a%2Fb&tenants=t1&tenants=t+2")),
            Ok(TriplesQuery {
                env_id: Some("e/n v".into()),
                include_tenant_details: true,
                tenants: vec!["t1".into(), "t 2".into()],
                resources: vec!["doc".into()],
                resource_instances: vec!["doc:1".into()],
                roles: vec!["a/b".into()],
            })
        );
        assert_eq!(triples_query(None), Ok(TriplesQuery::default()));
    }

    #[test]
    fn the_query_an_id_with_a_question_mark_leaves_is_refused() {
        for raw in [
            "y/triples&env_id=env",
            "resources=doc/triples&env_id=env",
            "tenants=t1/triples&env_id=env",
            "y&env_id=env",
            "y=1&env_id=env",
            "env_id=a&env_id=b",
            "include_tenant_details=yes",
        ] {
            assert!(triples_query(Some(raw)).is_err(), "{raw}");
        }
    }
}
