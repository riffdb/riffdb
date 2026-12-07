//! Test-only probes for `ADR-0425` (`OBL-0425-4` and `OBL-0425-5`).

use std::sync::{Arc, Mutex, OnceLock};

use riffdb_conflict::{CancellationToken, ConflictManager, MutationLease};
use riffdb_storage_api::EntityTarget;
use riffdb_types::{CanonicalValue, CommandId};

use crate::command_attempt::PendingCommandAttempts;
use crate::{
    AdmissionClock, CommandExecutionError, CommandExecutionPreparation, CommandExecutionResult,
    ServiceUuidV7Source,
};

type TryAcquireCallback = Box<dyn Fn(CommandId, &[u8]) + Send + Sync>;

struct MutateAnyProbe {
    command_id: CommandId,
    held_primary_keys: Vec<Vec<CanonicalValue>>,
    on_try_acquire: TryAcquireCallback,
}

pub(crate) struct StagedInterveningCommand {
    pub(crate) preparation: CommandExecutionPreparation,
    pub(crate) conflicts: Arc<dyn ConflictManager>,
    pub(crate) admission_clock: Arc<dyn AdmissionClock>,
    pub(crate) service_uuids: Arc<dyn ServiceUuidV7Source>,
}

static PROBE: OnceLock<Mutex<Option<MutateAnyProbe>>> = OnceLock::new();
static BEFORE_COMMIT: OnceLock<Mutex<Option<StagedInterveningCommand>>> = OnceLock::new();
static BEFORE_COMMIT_RESULT: OnceLock<
    Mutex<Option<Result<CommandExecutionResult, CommandExecutionError>>>,
> = OnceLock::new();

fn probe_slot() -> &'static Mutex<Option<MutateAnyProbe>> {
    PROBE.get_or_init(|| Mutex::new(None))
}

fn before_commit_slot() -> &'static Mutex<Option<StagedInterveningCommand>> {
    BEFORE_COMMIT.get_or_init(|| Mutex::new(None))
}

fn before_commit_result_slot()
-> &'static Mutex<Option<Result<CommandExecutionResult, CommandExecutionError>>> {
    BEFORE_COMMIT_RESULT.get_or_init(|| Mutex::new(None))
}

/// Installs the `mutate any` conflict-acquisition probe for `OBL-0425-4`.
///
/// While active for `command_name`, every evaluation of that `mutate any`
/// command holds real `MutationLease`s on `held_primary_keys` in the
/// coordinator's [`ConflictManager`], and invokes `on_try_acquire` with
/// `(command_name, encoded_entity_key)` immediately before every
/// `try_acquire_mut` candidate attempt.
#[doc(hidden)]
pub fn install_mutate_any_acquisition_probe_for_test(
    command_id: CommandId,
    held_primary_keys: Vec<Vec<CanonicalValue>>,
    on_try_acquire: TryAcquireCallback,
) {
    let mut guard = probe_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(MutateAnyProbe {
        command_id,
        held_primary_keys,
        on_try_acquire,
    });
}

/// Stages one relationship command to execute between the next command
/// evaluation and its commit attempt (`OBL-0425-5`).
#[doc(hidden)]
pub fn stage_before_next_selection_commit_for_test(
    preparation: CommandExecutionPreparation,
    conflicts: Arc<dyn ConflictManager>,
    admission_clock: Arc<dyn AdmissionClock>,
    service_uuids: Arc<dyn ServiceUuidV7Source>,
) {
    *before_commit_result_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    *before_commit_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(StagedInterveningCommand {
        preparation,
        conflicts,
        admission_clock,
        service_uuids,
    });
}

/// Takes the result of the staged intervening command committed before the
/// previous command's commit verification (`OBL-0425-5`).
#[doc(hidden)]
pub fn take_before_selection_commit_result_for_test()
-> Option<Result<CommandExecutionResult, CommandExecutionError>> {
    before_commit_result_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

pub(crate) fn has_staged_before_selection_commit_for_test() -> bool {
    before_commit_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_some()
}

pub(crate) fn take_staged_before_selection_commit_for_test() -> Option<StagedInterveningCommand> {
    before_commit_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

pub(crate) fn record_before_selection_commit_result_for_test(
    result: Result<CommandExecutionResult, CommandExecutionError>,
) {
    *before_commit_result_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
}

pub(crate) fn hold_configured_leases_for_test(
    state: &PendingCommandAttempts,
    conflicts: &dyn ConflictManager,
) -> Vec<MutationLease> {
    let plan = state.plan_for_test_probe();
    let schema = state.schema_for_test_probe();
    let Some((binding, _)) = plan.indexed_selection() else {
        return Vec::new();
    };
    let Some(entity) = schema.entity(binding.entity_type()) else {
        return Vec::new();
    };
    let held_primary_keys = {
        let guard = probe_slot()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(probe) = guard.as_ref() else {
            return Vec::new();
        };
        if probe.command_id != plan.command_id() {
            return Vec::new();
        }
        probe.held_primary_keys.clone()
    };
    let mut leases = Vec::with_capacity(held_primary_keys.len());
    for key_values in &held_primary_keys {
        let Ok(entity_key) = entity.primary_key().encode_entity(key_values) else {
            continue;
        };
        let Ok(resolved) = riffdb_invariant::resolve_selected_command_targets(
            plan,
            schema,
            state.input_facts_for_test_probe(),
            Some(&entity_key),
        ) else {
            continue;
        };
        let mut candidate_keys = resolved.declared_conflict_keys().to_vec();
        candidate_keys.sort_unstable();
        candidate_keys.dedup();
        if let Ok(Some(lease)) = conflicts.try_acquire_mut(
            candidate_keys,
            state.deadline_for_test_probe(),
            CancellationToken::new(),
        ) {
            leases.push(lease);
        }
    }
    leases
}

pub(crate) fn observe_try_acquire_for_test(state: &PendingCommandAttempts, target: &EntityTarget) {
    let command_id = state.plan_for_test_probe().command_id();
    let guard = probe_slot()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(probe) = guard.as_ref()
        && probe.command_id == command_id
    {
        (probe.on_try_acquire)(command_id, target.key().as_bytes());
    }
}
