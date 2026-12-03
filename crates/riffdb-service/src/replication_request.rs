//! Pure request selection before source admission or intrinsic audit start.
use super::{ReplicationFailure, ReplicationPhase, ReplicationRequest, ReplicationStreamErrorV3};
use riffdb_auth::ReplicationBootstrapManifestV1;
use riffdb_types::{
    DualFrontier, LeadershipEpochV1, ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1,
    ServiceAuditTargetV1, ServiceAuditTargetsV1,
};

fn invalid() -> ReplicationFailure {
    ReplicationFailure::Source(ReplicationStreamErrorV3::InvalidPosition)
}

impl ReplicationRequest {
    /// The registration hold this request names, if any: a follower's or a
    /// bootstrap's own, an attachment manifest's, or a fence-evidence
    /// target's. It only reads the request: a named hold proves nothing, and
    /// a request the source would refuse as invalid may still name one. A
    /// transport binds a stream naming a control-plane member's hold to that
    /// member (ADR-0393 decision 8) before the source sees it.
    #[must_use]
    pub fn named_hold(&self) -> Option<ReplicationSourceHoldIdV1> {
        match &self.phase {
            ReplicationPhase::Tail => None,
            ReplicationPhase::Follower { hold_id } => ReplicationSourceHoldIdV1::new(*hold_id),
            ReplicationPhase::Bootstrap { hold_id, .. } => ReplicationSourceHoldIdV1::new(*hold_id),
            ReplicationPhase::Attach { manifest } => {
                if manifest.is_empty() || manifest.len() > 512 {
                    return None;
                }
                ReplicationBootstrapManifestV1::decode(manifest)
                    .ok()
                    .map(|manifest| manifest.fence().hold_id())
            }
            ReplicationPhase::FenceEvidence { request } => Some(request.target().hold_id()),
        }
    }

    /// Uses only checked caller selection. A decoded manifest proves neither
    /// source origin nor retention, acknowledgement, publication or promotion.
    pub(crate) fn checked_audit_targets(
        &self,
    ) -> Result<ServiceAuditTargetsV1, ReplicationFailure> {
        if self.history_incarnation == 0
            || self.readable_format.is_empty()
            || self.readable_format.len() > 128
        {
            return Err(invalid());
        }
        let epoch = LeadershipEpochV1::new(self.leadership_epoch).ok_or_else(invalid)?;
        if !self
            .cutover_reports
            .admissible_on(matches!(self.phase, ReplicationPhase::Follower { .. }))
        {
            return Err(invalid());
        }
        let hold = match &self.phase {
            ReplicationPhase::FenceEvidence { request } if self.after_sequence != 0 => {
                let target = request.target();
                if target.database_id() != self.database_id
                    || target.history_incarnation() != self.history_incarnation
                    || target.leadership_epoch() != epoch
                {
                    return Err(invalid());
                }
                Some(target.hold_id())
            }
            ReplicationPhase::Tail if self.after_sequence != 0 => None,
            ReplicationPhase::Follower { hold_id } if self.after_sequence != 0 => {
                Some(ReplicationSourceHoldIdV1::new(*hold_id).ok_or_else(invalid)?)
            }
            ReplicationPhase::Attach { manifest } if self.after_sequence != 0 => {
                Some(self.checked_attachment(manifest)?.fence().hold_id())
            }
            ReplicationPhase::Bootstrap {
                hold_id,
                resume_manifest,
                after_page,
            } if self.after_sequence == 0
                && self.after_hash == [0; 32]
                && self.after_frontier == DualFrontier::INITIAL
                && *after_page <= 1_048_576 =>
            {
                let hold = ReplicationSourceHoldIdV1::new(*hold_id).ok_or_else(invalid)?;
                if resume_manifest.is_empty() {
                    if *after_page != 0 {
                        return Err(invalid());
                    }
                } else {
                    let manifest = self.checked_manifest(resume_manifest)?;
                    if manifest.fence().hold_id() != hold || *after_page > manifest.page_count() {
                        return Err(invalid());
                    }
                }
                Some(hold)
            }
            _ => return Err(invalid()),
        };
        let Some(hold) = hold else {
            return Ok(ServiceAuditTargetsV1::empty());
        };
        let target = ReplicationFollowerAuditTargetV1::new(
            self.database_id,
            self.history_incarnation,
            epoch,
            hold,
        )
        .ok_or_else(invalid)?;
        ServiceAuditTargetsV1::new([ServiceAuditTargetV1::ReplicationFollower(target)])
            .map_err(|_| invalid())
    }

    /// A resumed bootstrap's manifest. The request names the receiver's own
    /// lineage. A source cuts the artifact on its lineage when the bootstrap
    /// hold is written: on a later incarnation a `Fork` minted after the one
    /// the request names (ADR-0410 Amendment 4 decision 2), which the source
    /// checks against its own minting fact, or within the request's
    /// incarnation at or above the request's epoch (ADR-0403 decision 6,
    /// ADR-0410 Amendment 6 decision 3 step 5).
    fn checked_manifest(
        &self,
        bytes: &[u8],
    ) -> Result<ReplicationBootstrapManifestV1, ReplicationFailure> {
        let manifest = self.bounded_manifest(bytes)?;
        let lineage = manifest.fence().history().lineage();
        if lineage.history_incarnation() < self.history_incarnation
            || (lineage.history_incarnation() == self.history_incarnation
                && lineage.leadership_epoch().get() < self.leadership_epoch)
        {
            return Err(invalid());
        }
        Ok(manifest)
    }

    /// An attachment's manifest. The receiver attaches at its durable tail:
    /// on the manifest's lineage, or on a later epoch whose step it applied
    /// while its vote fenced the manifest's epoch, so the manifest's epoch
    /// may be below the request's, never above (ADR-0403 decision 6).
    fn checked_attachment(
        &self,
        bytes: &[u8],
    ) -> Result<ReplicationBootstrapManifestV1, ReplicationFailure> {
        let manifest = self.decoded_manifest(bytes)?;
        if manifest
            .fence()
            .history()
            .lineage()
            .leadership_epoch()
            .get()
            > self.leadership_epoch
        {
            return Err(invalid());
        }
        Ok(manifest)
    }

    /// A bounded manifest of this request's database, incarnation and
    /// catalog.
    fn decoded_manifest(
        &self,
        bytes: &[u8],
    ) -> Result<ReplicationBootstrapManifestV1, ReplicationFailure> {
        let manifest = self.bounded_manifest(bytes)?;
        if manifest.fence().history().lineage().history_incarnation() != self.history_incarnation {
            return Err(invalid());
        }
        Ok(manifest)
    }

    /// A bounded manifest of this request's database and catalog.
    fn bounded_manifest(
        &self,
        bytes: &[u8],
    ) -> Result<ReplicationBootstrapManifestV1, ReplicationFailure> {
        // Keep the API-neutral bound independent of the lower decoder's ceiling.
        if bytes.is_empty() || bytes.len() > 512 {
            return Err(invalid());
        }
        let manifest = ReplicationBootstrapManifestV1::decode(bytes).map_err(|_| invalid())?;
        let lineage = manifest.fence().history().lineage();
        if lineage.database_id() != self.database_id
            || lineage.catalog_digest() != self.catalog_digest
        {
            return Err(invalid());
        }
        Ok(manifest)
    }
}

#[cfg(test)]
#[path = "replication_request_tests.rs"]
mod tests;
