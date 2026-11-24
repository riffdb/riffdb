//! Host-only admission of the record registry the v0.2.5 release wrote
//! (`ADR-0384` decisions 7 and 19(b), the epoch-1 reader of the conversion).
//!
//! The v0.2.5 binary completes every store it opens to its final record
//! registry. Storage format V2 keys durable envelopes by compact tag and
//! revision, so that registry's rows decode under this binary unchanged; only
//! the digest differs, through record schemas this binary has since extended.
//! The ordinary open admits no such digest and refuses the store before
//! reading a row.
//!
//! The stopped-node conversion intake, and nothing else, holds a
//! [`ConversionAdmission`] for the one database it has classified as v0.2.5's
//! under the exclusive maintenance owner. Each registry gate admits the
//! v0.2.5 digest only for a transaction whose `META` database identity is a
//! database with a live token, and only while that token lives: dropping it
//! revokes the admission. Any other database opened in the same process,
//! meanwhile or afterwards, is refused as before.

use std::sync::{Mutex, PoisonError};

use redb::ReadableTable;
use riffdb_types::{DatabaseId, SchemaHash};

/// The record-registry digest a v0.2.5 store carries once that binary has
/// opened it (`riffdb.previous-binaries/v1`, v0.2.5 `9aff4ad80`).
pub(crate) const V025_FINAL_REGISTRY: SchemaHash = SchemaHash::from_bytes([
    53, 110, 71, 104, 90, 191, 186, 231, 82, 230, 71, 227, 209, 110, 94, 182, 171, 3, 26, 71, 146,
    149, 76, 232, 98, 151, 81, 0, 131, 61, 109, 122,
]);

/// The databases with a live token, one entry per token. Bounded by the
/// conversion host's single store; a token is the only way in or out.
static ADMITTED: Mutex<Vec<DatabaseId>> = Mutex::new(Vec::new());

/// Admits [`V025_FINAL_REGISTRY`] for exactly one database while it lives.
#[derive(Debug)]
pub(crate) struct ConversionAdmission {
    database: DatabaseId,
}

impl ConversionAdmission {
    /// Admits `database`'s v0.2.5 registry until the token drops.
    /// `custody` can be constructed only inside the conversion intake
    /// (`maintenance::conversion_intake::IntakeCustody`), so no other code
    /// can mint a token.
    pub(crate) fn for_database(
        _custody: &crate::maintenance::IntakeCustody,
        database: DatabaseId,
    ) -> Self {
        ADMITTED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(database);
        Self { database }
    }
}

impl Drop for ConversionAdmission {
    fn drop(&mut self) {
        let mut admitted = ADMITTED.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = admitted.iter().position(|id| *id == self.database) {
            admitted.swap_remove(at);
        }
    }
}

/// Whether `digest` is the v0.2.5 registry and `database` holds a live
/// token. Every gate that admits the current registry admits this digest as
/// it would the current one, and nowhere else.
pub(crate) fn admits(digest: &SchemaHash, database: DatabaseId) -> bool {
    *digest == V025_FINAL_REGISTRY
        && ADMITTED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&database)
}

/// [`admits`] for the database identity recorded in `meta`, the `META` table
/// of the transaction under the gate. A missing or undecodable identity
/// admits nothing.
pub(crate) fn admits_meta<T>(digest: &SchemaHash, meta: &T) -> bool
where
    T: ReadableTable<&'static str, &'static [u8]>,
{
    if *digest != V025_FINAL_REGISTRY {
        return false;
    }
    let Ok(Some(value)) = meta.get(crate::layout::META_DATABASE_ID) else {
        return false;
    };
    riffdb_storage_api::proto_codec::decode_database_identity_v1(value.value())
        .is_ok_and(|identity| admits(digest, *identity.value()))
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CVT-006
    #[test]
    fn the_v025_registry_is_not_the_current_one() {
        assert_ne!(
            V025_FINAL_REGISTRY,
            riffdb_storage_api::proto_codec::current_record_registry_digest()
        );
    }

    // req: CVT-006
    #[test]
    fn a_token_admits_only_its_database_and_only_while_it_lives() {
        let id = |fill: u8| {
            let mut bytes = [fill; 16];
            bytes[6] = 0x70;
            bytes[8] = 0x80;
            DatabaseId::from_bytes(bytes).unwrap()
        };
        let (held, other) = (id(0xa1), id(0xa2));
        assert!(!admits(&V025_FINAL_REGISTRY, held));
        let token =
            ConversionAdmission::for_database(&crate::maintenance::IntakeCustody::for_test(), held);
        assert!(admits(&V025_FINAL_REGISTRY, held));
        assert!(!admits(&V025_FINAL_REGISTRY, other));
        assert!(!admits(
            &riffdb_storage_api::proto_codec::current_record_registry_digest(),
            held
        ));
        drop(token);
        assert!(!admits(&V025_FINAL_REGISTRY, held));
    }

    // req: CVT-006
    /// Two databases opened in one process, each recording the v0.2.5
    /// registry: while the intake's token for the first lives, a gate reading
    /// the second's `META` still refuses it; once the token drops, neither is
    /// admitted.
    #[test]
    fn a_second_database_in_the_process_is_refused_while_a_token_lives() {
        use redb::ReadableDatabase as _;
        let id = |fill: u8| {
            let mut bytes = [fill; 16];
            bytes[6] = 0x70;
            bytes[8] = 0x80;
            DatabaseId::from_bytes(bytes).unwrap()
        };
        let open = |database: DatabaseId| {
            let engine = redb::Database::builder()
                .create_with_backend(redb::backends::InMemoryBackend::new())
                .unwrap();
            let write = engine.begin_write().unwrap();
            {
                let mut meta = write.open_table(crate::layout::META).unwrap();
                let encoded =
                    riffdb_storage_api::proto_codec::encode_database_identity_v1(database).unwrap();
                meta.insert(crate::layout::META_DATABASE_ID, encoded.as_bytes())
                    .unwrap();
            }
            write.commit().unwrap();
            engine
        };
        let (converted, other) = (id(0xb1), id(0xb2));
        let (first, second) = (open(converted), open(other));
        let gate = |engine: &redb::Database| {
            let read = engine.begin_read().unwrap();
            let meta = read.open_table(crate::layout::META).unwrap();
            admits_meta(&V025_FINAL_REGISTRY, &meta)
        };
        let token = ConversionAdmission::for_database(
            &crate::maintenance::IntakeCustody::for_test(),
            converted,
        );
        assert!(gate(&first));
        assert!(!gate(&second));
        drop(token);
        assert!(!gate(&first));
        assert!(!gate(&second));
    }
}
