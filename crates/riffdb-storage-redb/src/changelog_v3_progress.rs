//! Advisory source statistics over one immutable publication. Only the bounded
//! source-control table is visited; no receipt, entity or command population.
use super::*;
use redb::{ReadableTable, ReadableTableMetadata};
use riffdb_storage_api::{
    MAX_QUORUM_ACK_FOLLOWERS_V1, MAX_REPLICATION_SOURCE_HOLDS_V1,
    ReplicationSourceHoldKindV1 as Kind, ReplicationSourceProgressV3,
    proto_codec::decode_replication_source_hold,
};

fn insert_top_acknowledged(
    top: &mut [Option<ChangelogHistoryPointV3>; MAX_QUORUM_ACK_FOLLOWERS_V1],
    candidate: ChangelogHistoryPointV3,
) {
    let mut current = Some(candidate);
    for slot in top.iter_mut() {
        let Some(incoming) = current else {
            break;
        };
        match *slot {
            None => {
                *slot = Some(incoming);
                break;
            }
            Some(existing) if incoming.sequence() > existing.sequence() => {
                *slot = Some(incoming);
                current = Some(existing);
            }
            Some(_) => {}
        }
    }
}

/// Whether `hold`'s position is an acknowledgement a release, the
/// voter-removal barrier or a cutover count may rank (ADR-0410 Amendment 2).
/// A registration places its hold for retention: awaiting bootstrap it sits
/// at the tail it found, and a control-plane registration of a `Fork`
/// designee sits at the anchor, where the member has acknowledged nothing to
/// this primary. Neither counts until the member acknowledges a position past
/// the anchor under the lineage's current epoch, as Raft resets `matchIndex`
/// on election and counts only replies of the new term. The hold still pins
/// retention and its follower is still counted as registered.
fn acknowledges(
    state: riffdb_storage_api::ReplicationSourceHoldStateV1,
    hold: riffdb_storage_api::ReplicationSourceHoldV1,
    history: ChangelogHistoryStateV3,
) -> bool {
    let awaiting = matches!(
        state,
        riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy)
            if policy.phase() == riffdb_storage_api::FollowerRegistrationPhaseV1::AwaitingBootstrap
    );
    !awaiting
        && hold.fence() != history.anchor()
        && hold.lineage().leadership_epoch() == history.lineage().leadership_epoch()
}

/// One acknowledgement a primary process counted in memory: the hold, the
/// source lineage (and so the leadership epoch) it was received under, and
/// the point (`ADR-0413` Amendment 1 decision 1).
pub(crate) type CountedAcknowledgementV3 = (
    riffdb_storage_api::ReplicationSourceHoldIdV1,
    riffdb_storage_api::ChangelogLineageV3,
    ChangelogHistoryPointV3,
);

/// Which acknowledged point an observation ranks for each counted hold.
#[derive(Clone, Copy)]
pub(crate) enum Counting<'a> {
    /// The persisted hold: retention, reclamation and budget health.
    Persisted,
    /// Release (`ADR-0413` Amendment 1 decisions 1 and 2): only a point
    /// counted in memory under the current lineage ranks; a persisted hold
    /// never does. The slowest persisted hold stays retention state.
    InMemory(&'a [CountedAcknowledgementV3]),
    /// Health (Amendment 1 decision 5): the in-memory point once the
    /// follower acknowledged to this process, the persisted hold before.
    InMemoryElsePersisted(&'a [CountedAcknowledgementV3]),
}

/// The hold a follower's budget is judged against. Health judges the budget
/// from the follower's in-memory point `memory` once it acknowledged to this
/// process past its persisted hold (`ADR-0413` Amendment 1 decision 5), so a
/// hold persisted lazily (decisions 3 and 4, Amendment 2) never degrades a
/// caught-up follower; otherwise, and for every other counting, the
/// persisted `hold`. Retention keeps the persisted hold.
pub(crate) fn budget_judged_hold(
    counting: Counting<'_>,
    hold: riffdb_storage_api::ReplicationSourceHoldV1,
    memory: Option<ChangelogHistoryPointV3>,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
) -> riffdb_storage_api::ReplicationSourceHoldV1 {
    match (counting, memory) {
        (Counting::InMemoryElsePersisted(_), Some(point))
            if point.sequence() > hold.fence().sequence() =>
        {
            riffdb_storage_api::ReplicationSourceHoldV1::new(
                hold.id(),
                hold.kind(),
                history.lineage(),
                point,
            )
        }
        _ => hold,
    }
}

impl Counting<'_> {
    /// The in-memory point of `hold` that counts on `history`: received
    /// under exactly its lineage and epoch, and on its retained range.
    pub(crate) fn counted(
        self,
        hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
        history: riffdb_storage_api::ChangelogHistoryStateV3,
    ) -> Option<ChangelogHistoryPointV3> {
        let (Self::InMemory(points) | Self::InMemoryElsePersisted(points)) = self else {
            return None;
        };
        #[cfg(feature = "test-fixtures")]
        if crate::seam_storage_neg_controls::release_before_quorum() {
            return Some(history.tail());
        }
        points
            .iter()
            .find(|(id, _, _)| *id == hold)
            .filter(|(_, lineage, point)| {
                *lineage == history.lineage()
                    && point.sequence() >= history.minimum_resume().sequence()
                    && point.precedes_or_equals(history.tail())
            })
            .map(|(_, _, point)| *point)
    }
}

pub(crate) fn observe(
    access: &RedbReadAccess,
) -> Result<ReplicationSourceProgressV3, ChangelogCursorErrorV3> {
    observe_for_voters(access, None)
}

pub(crate) fn observe_for_voters(
    access: &RedbReadAccess,
    voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
) -> Result<ReplicationSourceProgressV3, ChangelogCursorErrorV3> {
    observe_counting(access, voters, Counting::Persisted)
}

pub(crate) fn observe_counting(
    access: &RedbReadAccess,
    voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
    counting: Counting<'_>,
) -> Result<ReplicationSourceProgressV3, ChangelogCursorErrorV3> {
    let (root, history) = match access {
        RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => (
            root.clone(),
            read_checkpoint_roots(root)?.ok_or_else(corrupt)?,
        ),
        RedbReadAccess::Composite(view) => {
            let history = view.changelog_suffix().history.ok_or_else(corrupt)?;
            if history.tail().frontier()
                != riffdb_types::DualFrontier::new(
                    view.overlay().published_application(),
                    view.overlay().published_administration(),
                )
            {
                return Err(corrupt().into());
            }
            (view.checkpoint_root_shared(), history)
        }
    };
    let table = root
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .map_err(table_error)?;
    if table.len().map_err(precommit_storage_error)? > MAX_REPLICATION_SOURCE_HOLDS_V1 {
        return Err(limit().into());
    }
    let mut count = 0_u32;
    let mut degraded = 0_u32;
    let mut maintenance_pending = false;
    let mut oldest: Option<ChangelogHistoryPointV3> = None;
    let mut top_acknowledged = [None; MAX_QUORUM_ACK_FOLLOWERS_V1];
    let mut counted_in_memory = [None; MAX_QUORUM_ACK_FOLLOWERS_V1];
    for (index, row) in table.iter().map_err(precommit_storage_error)?.enumerate() {
        if u64::try_from(index).map_err(|_| limit())? >= MAX_REPLICATION_SOURCE_HOLDS_V1 {
            return Err(limit().into());
        }
        let (key, value) = row.map_err(precommit_storage_error)?;
        let state = *decode_replication_source_hold(value.value())
            .map_err(crate::error::codec_error)?
            .value();
        let hold = match state {
            riffdb_storage_api::ReplicationSourceHoldStateV1::Legacy(hold) => hold,
            riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) => policy.hold(),
        };
        if key.value() != hold.storage_key() || !hold.lineage().continues_into(history.lineage()) {
            return Err(corrupt().into());
        }
        // Health and quorum rankings are counted over one population: follower
        // acknowledgement holds of the configured voters (every such hold when
        // no voter set is configured). A non-voter registration is validated
        // but never charged against the voter count.
        let counted = hold.kind() == Kind::FollowerAcknowledgement
            && voters.is_none_or(|voter_ids| voter_ids.contains(&hold.id()));
        // Only an attached hold's point counts: a registration awaiting
        // bootstrap has acknowledged nothing this process can count.
        let attached = match state {
            riffdb_storage_api::ReplicationSourceHoldStateV1::Legacy(_) => true,
            riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) => {
                policy.phase() == riffdb_storage_api::FollowerRegistrationPhaseV1::Attached
            }
        };
        let memory = (counted && attached)
            .then(|| counting.counted(hold.id(), history))
            .flatten();
        if let riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) = state {
            if !policy.registered_at().precedes_or_equals(history.tail())
                || policy.generation() > history.tail().sequence()
                || !hold.fence().precedes_or_equals(history.tail())
                || policy
                    .degraded_at()
                    .is_some_and(|point| !point.precedes_or_equals(history.tail()))
            {
                return Err(corrupt().into());
            }
            if policy.phase() == riffdb_storage_api::FollowerRegistrationPhaseV1::Retired {
                continue;
            }
            let exhausted = policy
                .budget()
                .observe(budget_judged_hold(counting, hold, memory, history), history)
                .map_err(value_error)?
                .is_exhausted();
            let expired = policy
                .expires_at()
                .is_some_and(|expiry| Some(expiry) <= history.tail().frontier().application());
            if counted {
                maintenance_pending |= expired || (exhausted && policy.degraded_at().is_none());
                if exhausted || expired {
                    degraded = degraded.checked_add(1).ok_or_else(limit)?;
                }
            }
        }
        // Startup and the source-control writer prove exact receipt ancestry.
        // This observational read checks shape/frontiers, never upgrades decoded
        // holds into retention permission or replays their receipt payloads.
        if !history.minimum_resume().precedes_or_equals(hold.fence())
            || !hold.fence().precedes_or_equals(history.tail())
        {
            return Err(corrupt().into());
        }
        if counted {
            count = count.checked_add(1).ok_or_else(limit)?;
            // An in-memory point was received under the current lineage and
            // epoch; it ranks once past the anchor (ADR-0410 Amendment 2). A
            // persisted hold ranks only under `acknowledges`.
            let memory = memory.filter(|point| *point != history.anchor());
            if let Some(point) = memory {
                insert_top_acknowledged(&mut counted_in_memory, point);
            }
            let (acknowledged, ranks) = match (counting, memory) {
                (Counting::InMemoryElsePersisted(_), Some(point)) => (point, true),
                _ => (hold.fence(), acknowledges(state, hold, history)),
            };
            if ranks {
                insert_top_acknowledged(&mut top_acknowledged, acknowledged);
            }
            if oldest.is_none_or(|point| acknowledged.sequence() < point.sequence()) {
                oldest = Some(acknowledged);
            } else if oldest.is_some_and(|point| {
                point.sequence() == acknowledged.sequence() && point != acknowledged
            }) {
                return Err(corrupt().into());
            }
        }
    }
    ReplicationSourceProgressV3::new(history, count, oldest)
        .and_then(|progress| progress.with_top_acknowledged(top_acknowledged))
        .and_then(|progress| match counting {
            Counting::InMemory(_) => progress.with_counted_acknowledged(counted_in_memory),
            Counting::Persisted | Counting::InMemoryElsePersisted(_) => Ok(progress),
        })
        .and_then(|progress| progress.with_degraded_followers(degraded))
        .and_then(|progress| progress.with_registration_maintenance_pending(maintenance_pending))
        .map_err(|e| value_error(e).into())
}

/// Registration facts for one follower retirement, observed from
/// `SOURCE_HOLDS` in a single composite read (`D-09`).
///
/// This carries no liveness judgement: how far a hold trails the tail says
/// nothing about whether its follower is alive. Liveness evidence belongs to the
/// caller, which passes the voters it has not ruled out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FollowerRetireAssessmentV3 {
    /// Whether the target follower holds a non-retired acknowledgement hold.
    pub target_registered: bool,
    /// Non-retired acknowledgement holds, other than the target, that belong to
    /// the supplied voter set (every other hold when no set is supplied).
    pub other_registered_followers: u32,
}

pub(crate) fn observe_follower_retire_assessment_for_voters(
    access: &RedbReadAccess,
    voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
    target_hold_id: riffdb_storage_api::ReplicationSourceHoldIdV1,
) -> Result<FollowerRetireAssessmentV3, ChangelogCursorErrorV3> {
    let (root, history) = match access {
        RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => (
            root.clone(),
            read_checkpoint_roots(root)?.ok_or_else(corrupt)?,
        ),
        RedbReadAccess::Composite(view) => {
            let history = view.changelog_suffix().history.ok_or_else(corrupt)?;
            if history.tail().frontier()
                != riffdb_types::DualFrontier::new(
                    view.overlay().published_application(),
                    view.overlay().published_administration(),
                )
            {
                return Err(corrupt().into());
            }
            (view.checkpoint_root_shared(), history)
        }
    };
    let table = root
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .map_err(table_error)?;
    if table.len().map_err(precommit_storage_error)? > MAX_REPLICATION_SOURCE_HOLDS_V1 {
        return Err(limit().into());
    }
    let mut target_registered = false;
    let mut other_registered_followers = 0_u32;
    for (index, row) in table.iter().map_err(precommit_storage_error)?.enumerate() {
        if u64::try_from(index).map_err(|_| limit())? >= MAX_REPLICATION_SOURCE_HOLDS_V1 {
            return Err(limit().into());
        }
        let (key, value) = row.map_err(precommit_storage_error)?;
        let state = *decode_replication_source_hold(value.value())
            .map_err(crate::error::codec_error)?
            .value();
        let hold = match state {
            riffdb_storage_api::ReplicationSourceHoldStateV1::Legacy(hold) => hold,
            riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) => policy.hold(),
        };
        if key.value() != hold.storage_key() || !hold.lineage().continues_into(history.lineage()) {
            return Err(corrupt().into());
        }
        if let riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) = state
            && policy.phase() == riffdb_storage_api::FollowerRegistrationPhaseV1::Retired
        {
            continue;
        }
        if hold.kind() != Kind::FollowerAcknowledgement {
            continue;
        }
        if hold.id() == target_hold_id {
            target_registered = true;
        } else if voters.is_none_or(|voter_ids| voter_ids.contains(&hold.id())) {
            other_registered_followers = other_registered_followers
                .checked_add(1)
                .ok_or_else(limit)?;
        }
    }
    Ok(FollowerRetireAssessmentV3 {
        target_registered,
        other_registered_followers,
    })
}
