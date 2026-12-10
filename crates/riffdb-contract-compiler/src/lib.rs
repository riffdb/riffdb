#![forbid(unsafe_code)]

//! Total compiler from the source-oriented grammar-v1 AST to checked executable IR.

pub mod diagnostic;
pub mod policy_index_alignment;

mod bundle_lowering;
mod command_analysis;
mod command_lowering;
mod compiler;
mod expression_lowering;
mod hir;
mod indexed_selection;
mod literal;
mod locality;
mod mcp_name;
mod migration;
mod projection_lowering;
mod row_policy_lowering;
mod saga_lowering;
mod schema_lowering;
mod symbols;
mod typecheck;
mod vector_history;
mod write_guard;

pub use compiler::{
    CompilationError, MigrationSuccessorCompilationError, MigrationSuccessorErrorSource,
    compile_contract_migration_successor, compile_contract_migration_successor_with_source,
    compile_contract_source, compile_contract_successor, compile_contract_successor_over_history,
    validate_contract_source,
};
pub use diagnostic::{
    CompilerBoundObservation, CompilerBoundResource, CompilerDiagnostic, CompilerDiagnosticCause,
    CompilerDiagnosticCode, CompilerDiagnostics, DiagnosticBoundsError,
};
pub use migration::compile_migration_source;
