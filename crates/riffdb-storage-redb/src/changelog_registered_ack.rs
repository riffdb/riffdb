//! Checked registered-fence lowering after the source barrier proves ancestry.
use riffdb_storage_api::{
    ChangelogHistoryStateV3 as History, ChangelogV3Error as Error,
    FollowerRegistrationPhaseV1 as Phase, ReplicationSourceHoldKindV1 as Kind,
    ReplicationSourceHoldV1 as Hold, ReplicationSourceHoldV2 as Policy,
};

pub(super) fn permits_delta_switchover_attach(prior: Policy, hold: Hold, history: History) -> bool {
    prior.phase() == Phase::AwaitingBootstrap
        && hold.kind() == Kind::FollowerAcknowledgement
        && history.anchor().sequence().get() > 1
        && prior.hold().id() == hold.id()
        && prior.hold().lineage() == hold.lineage()
        && history.minimum_resume().precedes_or_equals(hold.fence())
        && hold.fence().precedes_or_equals(history.tail())
        && (hold.fence().precedes_or_equals(prior.registered_at())
            || prior.registered_at().precedes_or_equals(hold.fence()))
}

/// The one lineage rule for an acknowledgement or open naming a registered
/// follower hold: the hold's own lineage, an earlier epoch of the same
/// incarnation that the hold's lineage continues past epoch steps, or a later
/// epoch that continues the hold's (ADR-0403 decision 6).
pub(super) fn names_registered_lineage(
    registered: riffdb_storage_api::ChangelogLineageV3,
    acknowledged: riffdb_storage_api::ChangelogLineageV3,
) -> bool {
    registered.continues_into(acknowledged) || acknowledged.continues_into(registered)
}

/// `acknowledged` under the lineage of `registered` when it names the same
/// hold under an earlier epoch of the same incarnation, which the registered
/// lineage continues past epoch steps (ADR-0403 decision 6): a source accepts
/// a point of its own published history on an ancestor lineage, and the hold
/// keeps its registered lineage. Any other acknowledgement is unchanged.
/// The caller must have checked that the point lies on the published history.
pub(super) fn on_registered_lineage(registered: Hold, acknowledged: Hold) -> Hold {
    if registered.id() == acknowledged.id()
        && registered.kind() == acknowledged.kind()
        && registered.lineage() != acknowledged.lineage()
        && acknowledged.lineage().continues_into(registered.lineage())
    {
        Hold::new(
            acknowledged.id(),
            acknowledged.kind(),
            registered.lineage(),
            acknowledged.fence(),
        )
    } else {
        acknowledged
    }
}

pub(super) fn advance(prior: Policy, hold: Hold, history: History) -> Result<Policy, Error> {
    if permits_delta_switchover_attach(prior, hold, history) {
        return with_fence(prior, hold, history);
    }
    if prior.phase() != Phase::Attached
        || prior.hold().id() != hold.id()
        || !prior.hold().lineage().continues_into(hold.lineage())
        || !prior.hold().fence().precedes_or_equals(hold.fence())
        || prior.hold().fence().sequence() >= hold.fence().sequence()
    {
        return Err(Error::PredecessorMismatch);
    }
    with_fence(prior, hold, history)
}

/// A pending registration already pins its predecessor. Its bootstrap may use
/// that exact cut or a later one. The same-pin registration receipt, immutable
/// generation and non-reusable ID bind custody; an older artifact is refused.
pub(super) fn permits_bootstrap(prior: Policy, bootstrap: Hold) -> bool {
    prior.phase() == Phase::AwaitingBootstrap
        && bootstrap.kind() == Kind::Bootstrap
        && prior.hold().id() == bootstrap.id()
        // A registration made before an epoch step bootstraps the stepped
        // state: the step continues its lineage (ADR-0403 decision 6).
        && prior.hold().lineage().continues_into(bootstrap.lineage())
        && prior.registered_at().precedes_or_equals(bootstrap.fence())
}

/// Whether an attached registration returns to awaiting bootstrap in the
/// transaction that writes `bootstrap` (ADR-0410 Amendment 3 decisions 1 and
/// 3): it has acknowledged nothing past the history's anchor, its persisted
/// hold being exactly there, and the bootstrap is cut on the store's current
/// lineage, which the registration's lineage continues into, at or after its
/// registration. The source decides from its own state alone.
pub(super) fn returns_to_bootstrap(prior: Policy, bootstrap: Hold, history: History) -> bool {
    prior.phase() == Phase::Attached
        && bootstrap.kind() == Kind::Bootstrap
        && prior.hold().kind() == Kind::FollowerAcknowledgement
        && prior.hold().id() == bootstrap.id()
        && prior.hold().fence() == history.anchor()
        && bootstrap.lineage() == history.lineage()
        && prior.hold().lineage().continues_into(bootstrap.lineage())
        && prior.registered_at().precedes_or_equals(bootstrap.fence())
}

/// Whether an attached registration has acknowledged a point past the
/// history's anchor, so it is never bootstrapped again and its bootstrap is
/// refused as `bootstrap_not_permitted` (ADR-0410 Amendment 3 decisions 2
/// and 6).
pub(super) fn refuses_bootstrap(prior: Policy, history: History) -> bool {
    prior.phase() == Phase::Attached && prior.hold().fence() != history.anchor()
}

/// The registration `prior` returned to awaiting bootstrap: its hold,
/// registration point, budget, expiry and degradation point kept (ADR-0410
/// Amendment 3 decision 3).
pub(super) fn awaiting_bootstrap(prior: Policy) -> Result<Policy, Error> {
    Policy::new(
        prior.hold(),
        prior.registered_at(),
        prior.budget(),
        prior.expires_at(),
        Phase::AwaitingBootstrap,
        prior.degraded_at(),
    )
}

/// Whether a bootstrap fence leads to `follower`, the point at which its
/// receiver attaches: the same hold, a follower hold, the fence's lineage or
/// a later epoch of it (`ADR-0403` decision 6), and the fence itself or a
/// later point. The caller checks both points on its published history.
pub(super) fn bootstrap_leads_to(bootstrap: Hold, follower: Hold) -> bool {
    bootstrap.kind() == Kind::Bootstrap
        && follower.kind() == Kind::FollowerAcknowledgement
        && bootstrap.id() == follower.id()
        && bootstrap.lineage().continues_into(follower.lineage())
        && reaches(bootstrap.fence(), follower.fence())
}

/// Whether `later` is `earlier` or a later point of the same history:
/// a higher sequence, or the identical point.
fn reaches(
    earlier: riffdb_storage_api::ChangelogHistoryPointV3,
    later: riffdb_storage_api::ChangelogHistoryPointV3,
) -> bool {
    later.sequence() > earlier.sequence() || later == earlier
}

/// Whether a registration already attached by the bootstrap that leads to
/// `follower` (an exact retry, or a retry from further along after the
/// attachment committed and the receiver tailed on): its hold is this one's,
/// on the same lineage rule, at or after the bootstrap fence and at or
/// before `follower`.
pub(super) fn attached_between(prior: Policy, bootstrap: Hold, follower: Hold) -> bool {
    let hold = prior.hold();
    prior.phase() == Phase::Attached
        && bootstrap_leads_to(bootstrap, follower)
        && hold.id() == follower.id()
        && hold.kind() == Kind::FollowerAcknowledgement
        && names_registered_lineage(hold.lineage(), follower.lineage())
        && reaches(bootstrap.fence(), hold.fence())
        && reaches(hold.fence(), follower.fence())
}

/// Attaches a registration awaiting bootstrap at `follower`, the point its
/// bootstrap leads to on the published history (`bootstrap_leads_to`): the
/// fence itself, or a later point a receiver fenced by its vote tailed to
/// before it could acknowledge. Nothing below that point is acknowledged.
pub(super) fn attach(
    prior: Policy,
    bootstrap: Hold,
    follower: Hold,
    history: History,
) -> Result<Policy, Error> {
    if !permits_bootstrap(prior, bootstrap)
        || !bootstrap_leads_to(bootstrap, follower)
        || !follower.fence().precedes_or_equals(history.tail())
    {
        return Err(Error::PredecessorMismatch);
    }
    with_fence(prior, follower, history)
}

fn with_fence(prior: Policy, hold: Hold, history: History) -> Result<Policy, Error> {
    let budget = prior.budget().observe(hold, history)?;
    let head = history
        .tail()
        .frontier()
        .application()
        .map_or(0, |s| s.get());
    let expired = prior
        .expires_at()
        .is_some_and(|expiry| head >= expiry.get());
    // An old degradation point may precede this acknowledgement or no longer
    // prove exhaustion. Recompute from the already validated same-pin head;
    // this records health only and cannot retire the registration or its fence.
    let degraded_at = (budget.is_exhausted() || expired).then_some(history.tail());
    Policy::new(
        hold,
        prior.registered_at(),
        prior.budget(),
        prior.expires_at(),
        Phase::Attached,
        degraded_at,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_storage_api::{
        ChangelogHistoryPointV3 as Point, ChangelogLineageV3 as Lineage,
        ChangelogTransactionSequence as Sequence, FollowerHoldBudget,
        ReplicationSourceHoldKindV1 as Kind,
    };
    use riffdb_types::{
        CommitSequence, DatabaseId, DualFrontier, LeadershipEpochV1, ReplicationSourceHoldIdV1,
    };

    fn point(sequence: u64, application: u64) -> Point {
        Point::new(
            Sequence::new(sequence).unwrap(),
            [sequence as u8; 32],
            DualFrontier::new(CommitSequence::new(application), None),
        )
    }

    // req: REP-006
    #[test]
    fn acknowledgement_recomputes_budget_and_expiry_without_changing_policy() {
        let lineage = Lineage::new_frozen_catalog_v1(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [1; 10]).unwrap(),
            1,
            LeadershipEpochV1::initial(),
        )
        .unwrap();
        let hold = |fence| {
            Hold::new(
                ReplicationSourceHoldIdV1::new([1; 16]).unwrap(),
                Kind::FollowerAcknowledgement,
                lineage,
                fence,
            )
        };
        let old = point(2, 2);
        let head = point(8, 7);
        let history =
            History::new_unstepped_for_test(lineage, point(1, 0), head, point(1, 0)).unwrap();
        for expiry in [None, CommitSequence::new(6)] {
            let original = Policy::new(
                hold(old),
                old,
                FollowerHoldBudget::new(3).unwrap(),
                expiry,
                Phase::Attached,
                Some(point(6, 5)),
            )
            .unwrap();
            for (ack, exhausted) in [(point(5, 4), true), (point(7, 6), false), (head, false)] {
                let advanced = advance(original, hold(ack), history).unwrap();
                assert_eq!(
                    advanced.degraded_at(),
                    (exhausted || expiry.is_some()).then_some(head)
                );
                assert_eq!(advanced.hold(), hold(ack));
                assert_eq!(advanced.phase(), Phase::Attached);
                assert_eq!(advanced.registered_at(), original.registered_at());
                assert_eq!(advanced.generation(), original.generation());
                assert_eq!(advanced.budget(), original.budget());
                assert_eq!(advanced.expires_at(), original.expires_at());
            }
            assert!(advance(original, original.hold(), history).is_err());
        }
    }

    // A registration awaiting bootstrap attaches at the point its bootstrap
    // fence leads to: the fence itself, or a later point of the history a
    // receiver fenced by its vote tailed to across an epoch step (ADR-0403
    // decision 6). A point before the fence, past the history's tail or of
    // another incarnation is refused, and a retry once attached at or after
    // the fence and at or before the point is recognised.
    // req: REP-006, CPC-011
    #[test]
    fn an_awaiting_registration_attaches_only_where_its_bootstrap_fence_leads() {
        let database =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [1; 10]).unwrap();
        let lineage = |incarnation, epoch| {
            Lineage::new_frozen_catalog_v1(
                database,
                incarnation,
                LeadershipEpochV1::new(epoch).unwrap(),
            )
            .unwrap()
        };
        let id = ReplicationSourceHoldIdV1::new([1; 16]).unwrap();
        let held = |kind, lineage, fence| Hold::new(id, kind, lineage, fence);
        let bootstrap = held(Kind::Bootstrap, lineage(1, 2), point(4, 3));
        let follower = |lineage, fence| held(Kind::FollowerAcknowledgement, lineage, fence);
        let history =
            History::new_unstepped_for_test(lineage(1, 4), point(1, 0), point(9, 7), point(1, 0))
                .unwrap();
        let awaiting = Policy::new(
            follower(lineage(1, 1), point(2, 1)),
            point(2, 1),
            FollowerHoldBudget::new(64).unwrap(),
            None,
            Phase::AwaitingBootstrap,
            None,
        )
        .unwrap();
        // The fence itself, and a later point on the stepped lineage.
        for at in [
            follower(lineage(1, 2), point(4, 3)),
            follower(lineage(1, 4), point(7, 6)),
        ] {
            let attached = attach(awaiting, bootstrap, at, history).unwrap();
            assert_eq!(attached.hold(), at);
            assert_eq!(attached.phase(), Phase::Attached);
            assert!(attached_between(attached, bootstrap, at));
            assert!(attached_between(
                attached,
                bootstrap,
                follower(lineage(1, 4), point(9, 7))
            ));
        }
        for refused in [
            // Before the fence.
            follower(lineage(1, 2), point(3, 2)),
            // At the fence's sequence, off its point.
            follower(
                lineage(1, 2),
                Point::new(
                    Sequence::new(4).unwrap(),
                    [0x95; 32],
                    DualFrontier::new(CommitSequence::new(3), None),
                ),
            ),
            // Past the history's tail.
            follower(lineage(1, 4), point(10, 8)),
            // Another incarnation, an epoch below the fence's, and a hold
            // of another kind.
            follower(lineage(2, 4), point(7, 6)),
            follower(lineage(1, 1), point(7, 6)),
            held(Kind::Bootstrap, lineage(1, 4), point(7, 6)),
        ] {
            assert!(attach(awaiting, bootstrap, refused, history).is_err());
        }
        let attached = attach(
            awaiting,
            bootstrap,
            follower(lineage(1, 4), point(7, 6)),
            history,
        )
        .unwrap();
        // A retry from before the attached point is not this attachment.
        assert!(!attached_between(
            attached,
            bootstrap,
            follower(lineage(1, 4), point(5, 4))
        ));
        assert!(!attached_between(
            awaiting,
            bootstrap,
            follower(lineage(1, 2), point(4, 3))
        ));
    }

    // A source accepts an acknowledgement at a point of its history on an
    // earlier epoch of the same incarnation, which the registered lineage
    // continues past epoch steps, and keeps the registered lineage; any other
    // lineage is left to the existing refusals (ADR-0403 decision 6).
    // req: REP-006, CPC-011
    #[test]
    fn an_acknowledgement_on_an_ancestor_epoch_keeps_the_registered_lineage() {
        let database =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [1; 10]).unwrap();
        let lineage = |incarnation, epoch| {
            Lineage::new_frozen_catalog_v1(
                database,
                incarnation,
                LeadershipEpochV1::new(epoch).unwrap(),
            )
            .unwrap()
        };
        let id = ReplicationSourceHoldIdV1::new([1; 16]).unwrap();
        let hold = |lineage, fence| Hold::new(id, Kind::FollowerAcknowledgement, lineage, fence);
        let registered = hold(lineage(2, 4), point(3, 2));
        let earlier = hold(lineage(2, 3), point(5, 4));
        assert!(on_registered_lineage(registered, earlier) == hold(lineage(2, 4), point(5, 4)));
        for unchanged in [
            hold(lineage(2, 4), point(5, 4)),
            hold(lineage(2, 5), point(5, 4)),
            hold(lineage(1, 3), point(5, 4)),
            Hold::new(
                ReplicationSourceHoldIdV1::new([2; 16]).unwrap(),
                Kind::FollowerAcknowledgement,
                lineage(2, 3),
                point(5, 4),
            ),
        ] {
            assert!(on_registered_lineage(registered, unchanged) == unchanged);
        }
    }
}
