//! A new primary's control-plane registration of a member's or learner's
//! membership hold (ADR-0410 decision 4 and Amendment 1).
//!
//! It is a commit-coordinator intent of its own, never a `RegisterFollower`
//! request: no policy or capability check runs, and it is authorized only by
//! the control plane bound to the coordinator's admission, which reads the
//! node's applied designation, vote and membership under the report lock while
//! the registration's write transaction is open. Only the server's
//! control-plane host builds one (the workspace architecture test proves no
//! request handler, configuration value, CLI command or public RPC names it).

use std::sync::Arc;

use riffdb_storage_api::{
    AuditPrincipalV1, ControlRegistrationOutcomeV1, ControlRegistrationPlacementV1,
    ControlRegistrationRefusalV1, ControlRegistrationRequestV1, FollowerHoldBudget,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, LeadershipEpochV1, ReplicationSourceHoldIdV1,
};

/// The fixed service principal of every control-plane registration, as of
/// every designation promotion (ADR-0405 decision 5).
pub const CONTROL_PLANE_PRINCIPAL: &str = "riffdb-control-plane";

/// The control plane's authority over its own registrations, implemented by
/// the server's control-plane host over its running plane.
pub trait ControlRegistrationAuthority: Send + Sync {
    /// Under the report lock: whether this node's latest applied designation
    /// names it at `epoch`, its persisted vote maps to `epoch`, and the
    /// applied membership records `hold` for a member or learner.
    fn authorizes(&self, epoch: LeadershipEpochV1, hold: ReplicationSourceHoldIdV1) -> bool;

    /// Whether the applied membership records `hold` for a current member or
    /// learner, whose registration is never retired (CPC-012).
    fn is_member_hold(&self, hold: ReplicationSourceHoldIdV1) -> bool;

    /// Under the report lock: whether this node's latest applied designation
    /// names it at `epoch` and its persisted vote maps to `epoch`, so it may
    /// record its switchover hand-off there (ADR-0387 Amendment 2 item 1).
    fn authorizes_handoff(&self, epoch: LeadershipEpochV1) -> bool {
        let _ = epoch;
        false
    }

    /// Under the report lock: whether this node may revert its switchover
    /// hand-off at `epoch` (ADR-0387 Amendment 5 item 1): its persisted vote
    /// term and its vote cell both still map to `epoch`, it leads that term,
    /// and its latest applied designation still names it at `epoch`.
    fn authorizes_handoff_revert(&self, epoch: LeadershipEpochV1) -> bool {
        let _ = epoch;
        false
    }
}

/// One control-plane registration for the coordinator to commit. It carries
/// no principal or authority of its caller's: the coordinator names the fixed
/// service principal and asks its bound control plane.
#[derive(Debug)]
pub struct ControlRegistrationIntent {
    hold: ReplicationSourceHoldIdV1,
    placement: ControlRegistrationPlacementV1,
    budget: FollowerHoldBudget,
}

impl ControlRegistrationIntent {
    /// Registers `hold` with `placement` and `budget`.
    #[must_use]
    pub const fn new(
        hold: ReplicationSourceHoldIdV1,
        placement: ControlRegistrationPlacementV1,
        budget: FollowerHoldBudget,
    ) -> Self {
        Self {
            hold,
            placement,
            budget,
        }
    }

    /// The membership hold it registers.
    #[must_use]
    pub const fn hold(&self) -> ReplicationSourceHoldIdV1 {
        self.hold
    }

    /// The storage request under the fixed service principal, with
    /// `capability` minted for this registration.
    pub(crate) fn request(&self, capability: CapabilityId) -> Option<ControlRegistrationRequestV1> {
        let principal = AuditPrincipalV1::new(
            ActorId::new(CONTROL_PLANE_PRINCIPAL).ok()?,
            ActorKind::Service,
            capability,
            std::num::NonZeroU64::MIN,
        );
        Some(ControlRegistrationRequestV1::new(
            self.hold,
            self.placement,
            self.budget,
            principal,
        ))
    }
}

/// One `Fork` designee's suffix receipt for the coordinator to commit
/// (ADR-0410 Amendment 8 decision 3), the sibling of a registration: it
/// carries no principal or authority of its caller's, and the coordinator
/// asks its bound control plane, under the report lock and inside the
/// receipt's write transaction, whether the latest applied designation names
/// this node at the store's epoch, the vote maps to it and the member's hold
/// is one the applied membership records.
#[derive(Debug)]
pub struct ControlSuffixDiscardIntent {
    hold: ReplicationSourceHoldIdV1,
    discard: riffdb_storage_api::StoredSuffixDiscardV1,
}

impl ControlSuffixDiscardIntent {
    /// Records `discard` against the member's registration of `hold`.
    #[must_use]
    pub const fn new(
        hold: ReplicationSourceHoldIdV1,
        discard: riffdb_storage_api::StoredSuffixDiscardV1,
    ) -> Self {
        Self { hold, discard }
    }

    /// The storage request under the fixed service principal.
    fn request(
        &self,
        capability: CapabilityId,
    ) -> Option<riffdb_storage_api::SuffixDiscardRequestV1> {
        let principal = AuditPrincipalV1::new(
            ActorId::new(CONTROL_PLANE_PRINCIPAL).ok()?,
            ActorKind::Service,
            capability,
            std::num::NonZeroU64::MIN,
        );
        Some(riffdb_storage_api::SuffixDiscardRequestV1::new(
            self.hold,
            self.discard,
            principal,
        ))
    }
}

/// One `riffdb follower rebootstrap` permission for the coordinator to
/// commit (ADR-0410 Amendment 8 decision 10.1). It carries the operator's
/// request id and principal, which the service authorized as capability
/// administration immediately before; the coordinator asks its bound control
/// plane, under the report lock and inside the record's write transaction,
/// whether the latest applied designation names this node at the store's
/// epoch, the vote maps to it and the member's hold is one the applied
/// membership records.
#[derive(Debug)]
pub struct ControlAcceptedLossPermissionIntent {
    request: riffdb_storage_api::AcceptedLossPermissionRequestV1,
}

impl ControlAcceptedLossPermissionIntent {
    /// Commits `request`'s permission.
    #[must_use]
    pub const fn new(request: riffdb_storage_api::AcceptedLossPermissionRequestV1) -> Self {
        Self { request }
    }
}

/// A designated primary's switchover hand-off for the coordinator to commit
/// (ADR-0387 Amendment 2 item 1, Amendment 4 item 1). It carries only the
/// check of the target's acknowledgement, which the writer asks at the
/// store's tail inside the write transaction; the coordinator asks its bound
/// control plane, under the report lock, whether its latest applied
/// designation names this node at the store's epoch and the vote maps to it.
pub struct ControlHandoffIntent {
    /// `None` for a revert (ADR-0387 Amendment 5 item 1).
    acknowledged:
        Option<Box<dyn FnMut(riffdb_storage_api::ChangelogHistoryPointV3) -> bool + Send>>,
}

impl std::fmt::Debug for ControlHandoffIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlHandoffIntent")
            .finish_non_exhaustive()
    }
}

impl ControlHandoffIntent {
    /// Records the hand-off once `acknowledged` finds that the target holds
    /// the store's tail.
    #[must_use]
    pub fn new(
        acknowledged: Box<dyn FnMut(riffdb_storage_api::ChangelogHistoryPointV3) -> bool + Send>,
    ) -> Self {
        Self {
            acknowledged: Some(acknowledged),
        }
    }

    /// Reverts this primary's hand-off while it still leads its term
    /// (ADR-0387 Amendment 5 item 1): `handed_off` returns to `Active` with
    /// the entries it replaced, and admission reopens. A row already
    /// `Active` is left as it is, and admission reopens too.
    #[must_use]
    pub fn revert() -> Self {
        Self { acknowledged: None }
    }

    /// Whether this intent reverts a hand-off.
    #[must_use]
    pub const fn is_revert(&self) -> bool {
        self.acknowledged.is_none()
    }
}

/// A control-plane intent the coordinator commits under its bound authority.
#[derive(Debug)]
pub(crate) enum ControlPlaneIntent {
    /// A member's registration (ADR-0410 decision 4).
    Registration(ControlRegistrationIntent),
    /// A member's suffix receipt (Amendment 8 decision 3).
    SuffixDiscard(ControlSuffixDiscardIntent),
    /// A member's accepted-loss permission (Amendment 8 decision 10.1).
    AcceptedLossPermission(ControlAcceptedLossPermissionIntent),
    /// The primary's switchover hand-off (ADR-0387 Amendment 2 item 1).
    Handoff(ControlHandoffIntent),
}

/// The outcome of a [`ControlPlaneIntent`].
#[derive(Debug)]
pub(crate) enum ControlPlaneOutcome {
    Registration(ControlRegistrationOutcomeV1),
    SuffixDiscard(riffdb_storage_api::SuffixDiscardOutcomeV1),
    AcceptedLossPermission(riffdb_storage_api::AcceptedLossPermissionOutcomeV1),
    Handoff(riffdb_storage_api::ControlHandoffOutcomeV1),
}

/// Commits `intent` through `repository` under the authority bound to the
/// coordinator's admission; without one, refuses with nothing written.
pub(crate) fn drive_handoff<R: riffdb_storage_api::ControlRegistrationPort + ?Sized>(
    repository: &R,
    authority: Option<Arc<dyn ControlRegistrationAuthority>>,
    intent: &mut ControlHandoffIntent,
    permissions: Vec<riffdb_storage_api::AcceptedLossPermissionV1>,
) -> Result<riffdb_storage_api::ControlHandoffOutcomeV1, riffdb_storage_api::StorageError> {
    let Some(authority) = authority else {
        return Ok(riffdb_storage_api::ControlHandoffOutcomeV1::Refused(
            ControlRegistrationRefusalV1::NotAuthorized,
        ));
    };
    match intent.acknowledged.as_mut() {
        Some(acknowledged) => repository.record_handoff(
            &mut |epoch| authority.authorizes_handoff(epoch),
            &mut **acknowledged,
        ),
        None => repository.revert_handoff(
            &mut |epoch| authority.authorizes_handoff_revert(epoch),
            permissions,
        ),
    }
}

/// Commits `intent` through `repository` under the authority bound to the
/// coordinator's admission; without one, refuses with nothing written.
pub(crate) fn drive_accepted_loss_permission<
    R: riffdb_storage_api::ControlRegistrationPort + ?Sized,
>(
    repository: &R,
    authority: Option<Arc<dyn ControlRegistrationAuthority>>,
    timestamp: riffdb_types::Timestamp,
    intent: &ControlAcceptedLossPermissionIntent,
) -> Result<riffdb_storage_api::AcceptedLossPermissionOutcomeV1, riffdb_storage_api::StorageError> {
    let Some(authority) = authority else {
        return Ok(
            riffdb_storage_api::AcceptedLossPermissionOutcomeV1::Refused(
                ControlRegistrationRefusalV1::NotAuthorized,
            ),
        );
    };
    let hold = intent.request.hold();
    repository.permit_accepted_loss(intent.request.clone(), timestamp, &mut |epoch| {
        authority.authorizes(epoch, hold)
    })
}

/// Commits `intent` through `repository` under the authority bound to the
/// coordinator's admission; without one, refuses with nothing written.
pub(crate) fn drive_suffix_discard<R: riffdb_storage_api::ControlRegistrationPort + ?Sized>(
    repository: &R,
    authority: Option<Arc<dyn ControlRegistrationAuthority>>,
    capability: Option<CapabilityId>,
    timestamp: riffdb_types::Timestamp,
    intent: &ControlSuffixDiscardIntent,
) -> Result<riffdb_storage_api::SuffixDiscardOutcomeV1, riffdb_storage_api::StorageError> {
    let Some(authority) = authority else {
        return Ok(riffdb_storage_api::SuffixDiscardOutcomeV1::Refused(
            ControlRegistrationRefusalV1::NotAuthorized,
        ));
    };
    let Some(request) = capability.and_then(|capability| intent.request(capability)) else {
        return Err(riffdb_storage_api::StorageError::new(
            riffdb_storage_api::StorageErrorKind::Unavailable,
            None,
        ));
    };
    let hold = intent.hold;
    repository.discard_member_suffix(request, timestamp, &mut |epoch| {
        authority.authorizes(epoch, hold)
    })
}

/// Commits `intent` through `repository` under the authority bound to the
/// coordinator's admission; without one, refuses with nothing written.
pub(crate) fn drive_control_registration<
    R: riffdb_storage_api::ControlRegistrationPort + ?Sized,
>(
    repository: &R,
    authority: Option<Arc<dyn ControlRegistrationAuthority>>,
    capability: Option<CapabilityId>,
    timestamp: riffdb_types::Timestamp,
    intent: &ControlRegistrationIntent,
) -> Result<ControlRegistrationOutcomeV1, riffdb_storage_api::StorageError> {
    let refused = Ok(ControlRegistrationOutcomeV1::Refused(
        ControlRegistrationRefusalV1::NotAuthorized,
    ));
    let Some(authority) = authority else {
        return refused;
    };
    let Some(request) = capability.and_then(|capability| intent.request(capability)) else {
        return Err(riffdb_storage_api::StorageError::new(
            riffdb_storage_api::StorageErrorKind::Unavailable,
            None,
        ));
    };
    let hold = intent.hold;
    repository.register_control_member(request, timestamp, &mut |epoch| {
        authority.authorizes(epoch, hold)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use riffdb_storage_api::{ControlRegistrationPort, StorageError};
    use riffdb_types::Timestamp;

    use super::*;

    /// Records each request and each epoch it asked the authority about.
    #[derive(Default)]
    struct Recording {
        requests: Mutex<Vec<(ControlRegistrationRequestV1, bool)>>,
    }

    impl ControlRegistrationPort for Recording {
        fn register_control_member(
            &self,
            request: ControlRegistrationRequestV1,
            _: Timestamp,
            authorize: &mut dyn FnMut(LeadershipEpochV1) -> bool,
        ) -> Result<ControlRegistrationOutcomeV1, StorageError> {
            let authorized = authorize(LeadershipEpochV1::new(7).unwrap());
            self.requests.lock().unwrap().push((request, authorized));
            Ok(if authorized {
                ControlRegistrationOutcomeV1::AlreadyRegistered
            } else {
                ControlRegistrationOutcomeV1::Refused(ControlRegistrationRefusalV1::NotAuthorized)
            })
        }

        fn discard_member_suffix(
            &self,
            _: riffdb_storage_api::SuffixDiscardRequestV1,
            _: Timestamp,
            _: &mut dyn FnMut(LeadershipEpochV1) -> bool,
        ) -> Result<riffdb_storage_api::SuffixDiscardOutcomeV1, StorageError> {
            Err(unmodelled())
        }

        fn permit_accepted_loss(
            &self,
            _: riffdb_storage_api::AcceptedLossPermissionRequestV1,
            _: Timestamp,
            _: &mut dyn FnMut(LeadershipEpochV1) -> bool,
        ) -> Result<riffdb_storage_api::AcceptedLossPermissionOutcomeV1, StorageError> {
            Err(unmodelled())
        }

        fn record_handoff(
            &self,
            _: &mut dyn FnMut(LeadershipEpochV1) -> bool,
            _: &mut dyn FnMut(riffdb_storage_api::ChangelogHistoryPointV3) -> bool,
        ) -> Result<riffdb_storage_api::ControlHandoffOutcomeV1, StorageError> {
            Err(unmodelled())
        }

        fn revert_handoff(
            &self,
            _: &mut dyn FnMut(LeadershipEpochV1) -> bool,
            _: Vec<riffdb_storage_api::AcceptedLossPermissionV1>,
        ) -> Result<riffdb_storage_api::ControlHandoffOutcomeV1, StorageError> {
            Err(unmodelled())
        }
    }

    /// The refusal of a write this double does not model.
    fn unmodelled() -> StorageError {
        StorageError::new(riffdb_storage_api::StorageErrorKind::Unavailable, None)
    }

    struct Only(LeadershipEpochV1, ReplicationSourceHoldIdV1);
    impl ControlRegistrationAuthority for Only {
        fn authorizes(&self, epoch: LeadershipEpochV1, hold: ReplicationSourceHoldIdV1) -> bool {
            epoch == self.0 && hold == self.1
        }
        fn is_member_hold(&self, hold: ReplicationSourceHoldIdV1) -> bool {
            hold == self.1
        }
    }

    /// ADR-0410 Amendment 1 (CPC-012): without a bound control-plane
    /// authority nothing reaches storage; with one, storage asks it at the
    /// store's epoch for exactly the intent's hold, and the request names
    /// only the fixed service principal.
    // req: CPC-012
    #[test]
    fn a_registration_is_authorized_only_by_the_bound_control_plane() {
        let hold = ReplicationSourceHoldIdV1::new([0x31; 16]).unwrap();
        let other = ReplicationSourceHoldIdV1::new([0x32; 16]).unwrap();
        let intent = |hold| {
            ControlRegistrationIntent::new(
                hold,
                ControlRegistrationPlacementV1::Anchor,
                FollowerHoldBudget::new(1).unwrap(),
            )
        };
        let mut bytes = [0x44; 16];
        bytes[6] = 0x74;
        bytes[8] = 0x84;
        let capability = Some(CapabilityId::from_bytes(bytes).expect("capability UUIDv7"));
        let at = Timestamp::new(1, 0).unwrap();
        let storage = Recording::default();
        assert_eq!(
            drive_control_registration(&storage, None, capability, at, &intent(hold)),
            Ok(ControlRegistrationOutcomeV1::Refused(
                ControlRegistrationRefusalV1::NotAuthorized
            ))
        );
        assert!(storage.requests.lock().unwrap().is_empty());
        let authority: Arc<dyn ControlRegistrationAuthority> =
            Arc::new(Only(LeadershipEpochV1::new(7).unwrap(), hold));
        assert_eq!(
            drive_control_registration(
                &storage,
                Some(Arc::clone(&authority)),
                capability,
                at,
                &intent(hold)
            ),
            Ok(ControlRegistrationOutcomeV1::AlreadyRegistered)
        );
        assert_eq!(
            drive_control_registration(&storage, Some(authority), capability, at, &intent(other)),
            Ok(ControlRegistrationOutcomeV1::Refused(
                ControlRegistrationRefusalV1::NotAuthorized
            ))
        );
        let requests = storage.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|(request, authorized)| (request.hold(), *authorized))
                .collect::<Vec<_>>(),
            [(hold, true), (other, false)]
        );
        for (request, _) in requests.iter() {
            assert_eq!(
                request.principal().principal_id().as_str(),
                CONTROL_PLANE_PRINCIPAL
            );
            assert_eq!(request.principal().actor_kind(), ActorKind::Service);
        }
    }
}
