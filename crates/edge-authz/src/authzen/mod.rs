//! The `AuthZen` endpoints of CONTRACT §3.6: the two access-evaluation
//! endpoints, the three searches, and the discovery document. The request
//! and response shapes follow the replaced code base
//! (`pdp-server/src/api/authzen`); the Nexus divergences CONTRACT pins are
//! the bearer on every endpoint except discovery (CONTRACT §2, [A9]) and
//! the JSON 400 body for an empty `evaluations` array ([A9]).

pub(crate) mod common;
pub(crate) mod evaluation;
pub(crate) mod evaluations;
pub(crate) mod metadata;
pub(crate) mod schema;
pub(crate) mod search;
