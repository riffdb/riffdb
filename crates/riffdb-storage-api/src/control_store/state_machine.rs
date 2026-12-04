//! Deterministic apply of the closed control entry set.
//!
//! Every member applies the same committed entries in log order, so every
//! refusal here is taken identically everywhere and leaves the state unchanged
//! apart from the applied position and the refusal count.

use riffdb_types::LeadershipEpochV1;

use super::{
    ControlDesignatePrimaryV1, ControlDesignationKindV1, ControlDesignationLinkV1,
    ControlEntryPayloadV1, ControlLogEntryV1, ControlLogIdV1, ControlMemberRoleV1,
    ControlStateMachineV1, MAX_DESIGNATION_CHAIN_V1,
};
use crate::error::{StorageError, StorageErrorKind};

/// Why a committed entry was applied as a refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRefusalV1 {
    /// A policy or designation arrived before cluster initialisation.
    NotInitialised,
    /// A second cluster initialisation.
    AlreadyInitialised,
    /// The designation's epoch is not the epoch base plus its own log id's term.
    EpochMismatch,
    /// A designation in a term that already has one (ADR-0387 decision 4).
    SecondDesignationInTerm,
    /// The designee is not a voter of the applied membership.
    DesigneeNotVoter,
    /// A `Continue` whose designee is not the latest designee and whose
    /// anchor is not at the latest designation's epoch: only the latest
    /// designee continues its own lineage, and only a switchover target
    /// continues it at the latest designee's `S_handoff`.
    ContinueNotLatestDesignee,
}

/// The result of applying one committed entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlApplyOutcomeV1 {
    /// The entry changed the applied state.
    Applied,
    /// The entry was committed but refused; the applied state is unchanged.
    Refused(ControlRefusalV1),
}

impl ControlStateMachineV1 {
    /// Applies one committed entry in log order.
    ///
    /// An entry out of log order is an invariant violation, never a refusal:
    /// the binding must stop rather than diverge.
    pub fn apply(
        &mut self,
        entry: &ControlLogEntryV1,
    ) -> Result<ControlApplyOutcomeV1, StorageError> {
        if let Some(last) = self.last_applied {
            let next = last.index.checked_add(1);
            if next != Some(entry.log_id.index) || entry.log_id.term < last.term {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
        }
        let outcome = match &entry.payload {
            ControlEntryPayloadV1::Blank => ControlApplyOutcomeV1::Applied,
            ControlEntryPayloadV1::Membership(membership) => {
                self.membership = membership.clone();
                self.membership_log_id = Some(entry.log_id);
                ControlApplyOutcomeV1::Applied
            }
            ControlEntryPayloadV1::ClusterInit(init) => {
                if self.cluster_init.is_some() {
                    ControlApplyOutcomeV1::Refused(ControlRefusalV1::AlreadyInitialised)
                } else {
                    self.cluster_init = Some(*init);
                    self.policy = Some(init.policy);
                    ControlApplyOutcomeV1::Applied
                }
            }
            ControlEntryPayloadV1::ReplicationPolicy(policy) => {
                if self.cluster_init.is_none() {
                    ControlApplyOutcomeV1::Refused(ControlRefusalV1::NotInitialised)
                } else {
                    self.policy = Some(*policy);
                    ControlApplyOutcomeV1::Applied
                }
            }
            ControlEntryPayloadV1::DesignatePrimary(designation) => {
                match self.designation_refusal(entry.log_id, designation) {
                    Some(refusal) => ControlApplyOutcomeV1::Refused(refusal),
                    None => {
                        self.designation = Some(*designation);
                        self.designation_log_id = Some(entry.log_id);
                        if self.designation_chain.len() == MAX_DESIGNATION_CHAIN_V1 {
                            self.designation_chain.remove(0);
                        }
                        self.designation_chain
                            .push(ControlDesignationLinkV1::of(designation));
                        ControlApplyOutcomeV1::Applied
                    }
                }
            }
        };
        if matches!(outcome, ControlApplyOutcomeV1::Refused(_)) {
            self.refused_entries = self.refused_entries.saturating_add(1);
        }
        self.last_applied = Some(entry.log_id);
        Ok(outcome)
    }

    /// The epoch a designation appended at `log_id` must carry: the epoch base
    /// plus the term of its own log id, never the term that commits it.
    #[must_use]
    pub fn designation_epoch(&self, log_id: ControlLogIdV1) -> Option<LeadershipEpochV1> {
        let base = self.cluster_init?.epoch_base;
        LeadershipEpochV1::new(base.checked_add(log_id.term)?)
    }

    fn designation_refusal(
        &self,
        log_id: ControlLogIdV1,
        designation: &ControlDesignatePrimaryV1,
    ) -> Option<ControlRefusalV1> {
        if self.cluster_init.is_none() {
            return Some(ControlRefusalV1::NotInitialised);
        }
        if self.designation_epoch(log_id) != Some(designation.epoch) {
            return Some(ControlRefusalV1::EpochMismatch);
        }
        if self
            .designation_log_id
            .is_some_and(|previous| previous.term >= log_id.term)
        {
            return Some(ControlRefusalV1::SecondDesignationInTerm);
        }
        if self.membership.role(designation.node_id) != Some(ControlMemberRoleV1::Voter) {
            return Some(ControlRefusalV1::DesigneeNotVoter);
        }
        // ADR-0387 decision 4: `Continue` applies to the latest designee at
        // its own head, or to a switchover target at `S_handoff`, a head in
        // the latest designation's epoch; the leader designates the target
        // only on that designee's `handed_off` report in its term
        // (Amendment 2 item 3).
        if designation.kind == ControlDesignationKindV1::Continue
            && self.designation.is_some_and(|latest| {
                latest.node_id != designation.node_id
                    && designation.anchor.leadership_epoch != latest.epoch.get()
            })
        {
            return Some(ControlRefusalV1::ContinueNotLatestDesignee);
        }
        None
    }
}
