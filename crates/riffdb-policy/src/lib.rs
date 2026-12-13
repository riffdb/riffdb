#![forbid(unsafe_code)]

//! Deny-by-default authorization over current capability state.

mod authorizer;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod ceiling_fixture;
mod clock;
mod command;
mod decision;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod defect_fixture;
mod export;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod leak_fixture;
mod maintenance;
mod migration;
mod mutation;
mod operation;
mod provenance;
mod reimport;
mod row_authority;
mod row_policy;
mod saga_derivation;
mod secret;
mod telemetry;

pub use authorizer::*;
pub use clock::*;
pub use command::*;
pub use decision::*;
pub use export::*;
pub use maintenance::*;
pub use migration::*;
pub use mutation::*;
pub use operation::*;
pub use provenance::*;
pub use reimport::*;
pub use row_authority::*;
pub use row_policy::*;
pub use saga_derivation::{
    SagaStepDerivationError, decode_saga_input_record, derive_saga_step_invocation,
    evaluate_saga_expression,
};
pub use secret::*;
pub use telemetry::*;
