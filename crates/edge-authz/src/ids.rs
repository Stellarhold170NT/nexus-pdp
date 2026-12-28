//! The ids that must not reach the policy, because its lookup would be the
//! lookup of another id.
//!
//! The query plug-in of the bundled OPA writes an id into the path of a URL
//! as it is, and lets its URL library read the result. What arrives at the
//! query loopback is, byte for byte, the request for another id when the id
//! contains one of two characters:
//!
//! - `#` cuts off everything behind it: `x/triples#y` arrives as `x`.
//! - `%` with two hex digits is decoded as soon as another character of the
//!   id has to be escaped: `%62ig boss` arrives as `big boss`.
//!
//! Nothing behind the policy can tell the two apart, so an id with either
//! character is refused here, wherever a query names a record. A check of
//! such an id is the normal deny, a listing is empty. Every other character
//! reaches its own record or none:
//!
//! - `?` and control characters fail the lookup of the one id, and so does
//!   an empty id or one longer than a request line. The policy decides with
//!   what is left: a role in the tenant still counts on a resource whose
//!   own roles cannot be read.
//! - Dot segments, slashes, colons, spaces and letters of any script are
//!   looked up as they are. Bytes that are no UTF-8 never get past the
//!   parsing of the body.
//!
//! A colon matters in one place only. The policy names an instance as
//! `TYPE:KEY` and the first colon ends the type, so the type `a:b` with the
//! key `c` is the instance `b:c` of the type `a`.
//!
//! Not looked at, because no record is looked up by them: the action, the
//! attributes, the names and the email of a user, and the context.

use serde_json::Value;

/// Whether the id is looked up as itself.
pub(crate) fn is_own(id: &str) -> bool {
    !id.contains(['%', '#'])
}

/// Whether every record a check, or a query about one user or one resource,
/// names is looked up as itself.
pub(crate) fn names_own_records(query: &Value) -> bool {
    let text = |pointer: &str| query.pointer(pointer).and_then(Value::as_str);
    let ids = [
        "/user/key",
        "/tenant",
        "/resource/type",
        "/resource/key",
        "/resource/tenant",
    ];
    let split = text("/resource/type").is_some_and(|kind| kind.contains(':'))
        && text("/resource/key").is_some();
    !split && ids.iter().filter_map(|id| text(id)).all(is_own)
}

/// Whether an instance of a search is looked up as itself.
pub(crate) fn is_own_instance(kind: &str, id: &str) -> bool {
    is_own(kind) && is_own(id) && !kind.contains(':')
}

/// Takes the ids that would be looked up as others out of the filters of a
/// listing; false when a filter has none left, which must not read as no
/// filter.
pub(crate) fn keep_own_filters(query: &mut Value) -> bool {
    ["tenants", "resource_instances", "resource_types"]
        .iter()
        .all(|filter| {
            let Some(ids) = query.get_mut(*filter).and_then(Value::as_array_mut) else {
                return true;
            };
            let empty = ids.is_empty();
            ids.retain(|id| id.as_str().is_some_and(is_own));
            empty || !ids.is_empty()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn refuses_hash_percent_and_colon_in_type_with_key() {
        for bad in [
            "x/triples#y",
            "alice#admin",
            "%62ig boss",
            "a%20b",
            "100%",
        ] {
            assert!(!is_own(bad), "must refuse {bad:?}");
            assert!(!names_own_records(&json!({"user": {"key": bad}})));
            assert!(!names_own_records(&json!({"tenant": bad})));
            assert!(!names_own_records(&json!({"resource": {"type": bad}})));
            assert!(!names_own_records(&json!({"resource": {"type": "doc", "key": bad}})));
            assert!(!names_own_records(&json!({"resource": {"type": "doc", "tenant": bad}})));
        }
        assert!(!names_own_records(
            &json!({"resource": {"type": "doc:x", "key": "1"}})
        ));
        assert!(!is_own_instance("doc:x", "1"));
        assert!(!is_own_instance("doc#x", "1"));
        assert!(!is_own_instance("doc", "a%20b"));
    }

    #[test]
    fn accepts_ordinary_keys_and_non_confusing_characters() {
        for ok in [
            "alice@example.com",
            "org/team/doc",
            "a:b:c",
            "tên người dùng",
            "../other",
            "./same",
            "a?b=c",
            "a\nb",
            "a\x00b",
        ] {
            assert!(is_own(ok), "must allow {ok:?}");
            assert!(names_own_records(&json!({
                "user": {"key": ok},
                "resource": {"type": "doc", "key": ok, "tenant": ok}
            })));
        }
        assert!(is_own_instance("doc", "x:1"));
        assert!(names_own_records(&json!({"resource": {"type": "a:b"}})));
    }

    #[test]
    fn keep_own_filters_strips_ambiguous_ids_and_rejects_emptied_filter() {
        let mut q = json!({
            "user": {"key": "ann"},
            "tenants": ["t1", "t#2", "t%203"],
            "resource_instances": ["doc:1", "doc:2#x"],
            "resource_types": ["doc"]
        });
        assert!(keep_own_filters(&mut q));
        assert_eq!(q["tenants"], json!(["t1"]));
        assert_eq!(q["resource_instances"], json!(["doc:1"]));

        let mut all_bad = json!({"user": {"key": "ann"}, "tenants": ["t#2"]});
        assert!(!keep_own_filters(&mut all_bad));

        let mut originally_empty = json!({"user": {"key": "ann"}, "tenants": []});
        assert!(keep_own_filters(&mut originally_empty));
    }
}
