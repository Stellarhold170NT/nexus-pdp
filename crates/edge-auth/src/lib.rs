//! The authentication path (CONTRACT §2): bearer verification of the Nexus
//! PDP API key in constant time with no network call, and the Nexus error
//! envelope with its body-before-token ordering.

pub mod credentials;
pub mod error;
pub mod extract;

pub use credentials::{NEXUS_PDP_API_KEY_ENV, constant_time_eq, verify_bearer};
pub use error::ApiError;
pub use extract::extract_token;
