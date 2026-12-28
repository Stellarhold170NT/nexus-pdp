//! The readiness and staleness state and the health surfaces of ports 7000
//! and 7001 (ADR-007: exactly one state owner; every server only reads).

mod router;
mod state;

pub use router::{health_router, public_health_router, BearerVerifier};
pub use state::{
    ChildDetail, ColdRebuild, Component, ComponentStatus, HealthReport, HealthState, HealthStateValue,
};
