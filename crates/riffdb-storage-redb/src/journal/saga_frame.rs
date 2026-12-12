//! Closed frame validation for authoritative compiled saga transitions.

use redb::ReadableTable;
use riffdb_types::DatabaseId;

use super::{JournalIoError, JournalMutation, JournalTable, content_digest};
use crate::{layout::APPLICATION_INSTALLATION_CAMPAIGNS, saga::decode_saga_row_if_present};

#[derive(Debug, Default)]
pub(super) struct SagaFrameShape {
    database_id: Option<DatabaseId>,
    saga_puts: usize,
    allocators: usize,
    invalid: bool,
}

impl SagaFrameShape {
    pub(super) fn observe(&mut self, mutation: &JournalMutation) {
        match mutation.table() {
            JournalTable::ApplicationInstallationCampaigns => {
                self.saga_puts += 1;
                let database_id = mutation.value().and_then(|value| {
                    decode_saga_row_if_present(mutation.key(), value)
                        .ok()
                        .flatten()
                        .map(|saga| saga.database_id())
                });
                self.invalid |= database_id.is_none()
                    || self
                        .database_id
                        .is_some_and(|previous| Some(previous) != database_id);
                self.database_id = database_id;
            }
            JournalTable::Meta
                if crate::changelog_v3::journal_allocator_assignment(mutation).is_ok() =>
            {
                self.allocators += 1;
            }
            _ => self.invalid = true,
        }
    }

    pub(super) const fn saga_puts_present(&self) -> bool {
        self.saga_puts != 0
    }

    pub(super) fn valid(&self, database_id: DatabaseId, transition_count: u16) -> bool {
        !self.invalid
            && self.database_id == Some(database_id)
            && self.allocators == 1
            && self.saga_puts == usize::from(transition_count)
    }
}

pub(super) fn apply_saga_put(
    transaction: &redb::WriteTransaction,
    key: &[u8],
    value: Option<&[u8]>,
    expected_hash: Option<[u8; 32]>,
) -> Result<(), JournalIoError> {
    let value = value.ok_or(JournalIoError::Corrupt)?;
    let mut table = transaction
        .open_table(APPLICATION_INSTALLATION_CAMPAIGNS)
        .map_err(|_| JournalIoError::Corrupt)?;
    {
        let previous = table.get(key).map_err(|_| JournalIoError::Corrupt)?;
        if previous.as_ref().map(|row| content_digest(row.value())) != expected_hash {
            return Err(JournalIoError::Corrupt);
        }
        if let Some(previous) = previous {
            let before = decode_saga_row_if_present(key, previous.value())
                .map_err(|_| JournalIoError::Corrupt)?
                .ok_or(JournalIoError::Corrupt)?;
            let after = decode_saga_row_if_present(key, value)
                .map_err(|_| JournalIoError::Corrupt)?
                .ok_or(JournalIoError::Corrupt)?;
            if before.revision() >= after.revision()
                || before.fencing_token() > after.fencing_token()
                || !before.has_same_admission_identity(&after)
                || before.saga_plan_hash() != after.saga_plan_hash()
            {
                return Err(JournalIoError::Corrupt);
            }
        }
    }
    table.insert(key, value).map_err(|_| JournalIoError::Io)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{
        FRAME_FOOTER_BYTES, FRAME_VERSION_V5, JournalCodecError, JournalFrame, JournalFrameKind,
        logical_frame_digest,
    };

    /// ADR-0430 decision 1 and its first review trigger: replaying a saga
    /// transition frame whose successor row names another starter principal
    /// or lineage is refused as corrupt, while the same transition with the
    /// stored starter applies.
    // req: SGC-009, WF-005
    #[test]
    fn a_saga_frame_that_changes_its_starter_is_refused_on_replay() {
        use riffdb_types::{ActorId, CapabilityId, StoredSagaInstanceV2};

        use super::super::{JournalIoError, content_digest};
        use super::apply_saga_put;
        use crate::codec::encode_application_installation_campaign_v1;
        use crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS;
        use crate::saga::encode_saga_envelope;
        use crate::saga::tests::sample_saga;

        let scope = crate::test_path::ScopedDirectory::new("saga-frame-starter");
        let database = redb::Database::create(scope.join("db.redb")).unwrap();
        let encode = |row: &StoredSagaInstanceV2| {
            encode_application_installation_campaign_v1(&encode_saga_envelope(row).unwrap())
                .unwrap()
                .as_bytes()
                .to_vec()
        };
        let stored = sample_saga(2, "order-1", 10, vec![1, 2, 3]);
        let stored_bytes = encode(&stored);
        let key = stored.saga_id().into_bytes();
        let write = database.begin_write().unwrap();
        write
            .open_table(APPLICATION_INSTALLATION_CAMPAIGNS)
            .unwrap()
            .insert(key.as_slice(), stored_bytes.as_slice())
            .unwrap();
        write.commit().unwrap();

        let successor = |principal: bool, lineage: bool| {
            let mut parts = stored.to_parts();
            parts.revision = stored.revision().checked_next().unwrap();
            if principal {
                parts.starter_principal_id = ActorId::new("another-starter").unwrap();
            }
            if lineage {
                let mut other = [0x7a; 16];
                other[6] = 0x7a;
                other[8] = 0xba;
                parts.starter_lineage_id = CapabilityId::from_bytes(other).unwrap();
            }
            encode(&parts.build().unwrap())
        };
        for (label, principal, lineage) in [
            ("another starter principal", true, false),
            ("another starter lineage", false, true),
            ("another starter principal and lineage", true, true),
        ] {
            let replay = database.begin_write().unwrap();
            assert_eq!(
                apply_saga_put(
                    &replay,
                    &key,
                    Some(&successor(principal, lineage)),
                    Some(content_digest(&stored_bytes)),
                ),
                Err(JournalIoError::Corrupt),
                "replaying a frame to {label} must be refused"
            );
            replay.abort().unwrap();
        }
        let replay = database.begin_write().unwrap();
        assert_eq!(
            apply_saga_put(
                &replay,
                &key,
                Some(&successor(false, false)),
                Some(content_digest(&stored_bytes)),
            ),
            Ok(())
        );
    }

    #[test]
    fn saga_journal_v6_fixture_has_a_closed_version_and_kind() {
        let bytes = include_str!("../../../../fixtures/compatibility/journal-frame-v6-saga.hex")
            .trim()
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        let (frame, _) = JournalFrame::decode(&bytes).unwrap();
        assert_eq!(frame.kind(), JournalFrameKind::SagaTransition);
        assert_eq!(frame.encode().unwrap().as_bytes(), bytes);
        assert_eq!(frame.predecessor_sequence(), frame.covered_sequence());
        assert_eq!(
            frame.predecessor_administration_sequence(),
            frame.covered_administration_sequence()
        );

        for (offset, replacement) in [
            (9, u8::try_from(FRAME_VERSION_V5).unwrap()),
            (26, JournalFrameKind::ServiceAudit as u8),
        ] {
            let mut mislabeled = bytes.clone();
            mislabeled[offset] = replacement;
            let footer = mislabeled.len() - FRAME_FOOTER_BYTES;
            let checksum = logical_frame_digest(&mislabeled[..footer]);
            mislabeled[footer + 16..].copy_from_slice(&checksum);
            assert_eq!(
                JournalFrame::decode(&mislabeled).unwrap_err(),
                JournalCodecError::UnknownVersion
            );
        }
    }
}
