//! Host-only admission of the record registries of the stores `ADR-0384`
//! decision 7 accepts: the one the v0.2.5 release wrote, for an epoch-1
//! store, and every one a main build wrote at epoch 2, writer 1 or 2
//! (decision 19(b)'s predecessor reader of the conversion).
//!
//! Each of those binaries completes every store it opens to its own record
//! registry. Storage format V2 keys durable envelopes by compact tag and
//! revision, and each listed registry differs from the current one only by
//! added records, enum values or optional fields, so their rows decode under
//! this binary unchanged; only the digest differs. The ordinary open admits
//! none of them except the current one and refuses the store before reading a
//! row.
//!
//! The stopped-node conversion intake, and nothing else, holds a
//! [`ConversionAdmission`] for the one database it has classified under the
//! exclusive maintenance owner, naming that store's predecessor registries.
//! Each registry gate admits a listed digest only for a transaction whose
//! `META` database identity is a database with a live token, and only while
//! that token lives: dropping it revokes the admission. Any other database
//! opened in the same process, meanwhile or afterwards, is refused as before.

use std::sync::{Mutex, PoisonError};

use redb::ReadableTable;
use riffdb_types::{DatabaseId, SchemaHash};

/// The record-registry digest a v0.2.5 store carries once that binary has
/// opened it (`riffdb.previous-binaries/v1`, v0.2.5 `9aff4ad80`).
pub(crate) const V025_FINAL_REGISTRY: SchemaHash = SchemaHash::from_bytes([
    0x35, 0x6e, 0x47, 0x68, 0x5a, 0xbf, 0xba, 0xe7, 0x52, 0xe6, 0x47, 0xe3, 0xd1, 0x6e, 0x5e, 0xb6,
    0xab, 0x03, 0x1a, 0x47, 0x92, 0x95, 0x4c, 0xe8, 0x62, 0x97, 0x51, 0x00, 0x83, 0x3d, 0x6d, 0x7a,
]);

/// Every record-registry digest a main build wrote at epoch 2, writer 1 or
/// 2, exactly `fixtures/compatibility/main-record-registries-v1.txt`, which
/// `scripts/generate-main-record-registries` derives from history and whose
/// `--check` fails when the current one is missing.
pub(crate) const MAIN_EPOCH_TWO_REGISTRIES: [SchemaHash; 7] = [
    SchemaHash::from_bytes([
        0xd2, 0x43, 0x73, 0xd7, 0x00, 0xc2, 0x8b, 0x63, 0x45, 0x78, 0x1e, 0x32, 0x8d, 0x1d, 0xac,
        0x37, 0xb5, 0x99, 0xd1, 0x9d, 0x6c, 0xad, 0x55, 0xd6, 0x20, 0x15, 0x1e, 0xc5, 0x8a, 0x4f,
        0x75, 0xd2,
    ]),
    SchemaHash::from_bytes([
        0x18, 0x8b, 0x2a, 0xeb, 0x06, 0xc7, 0x8f, 0x14, 0xcc, 0x7f, 0xe1, 0x83, 0x22, 0x21, 0x98,
        0xe0, 0x78, 0x48, 0x71, 0x68, 0x5f, 0xfd, 0x73, 0x44, 0x11, 0xed, 0xb3, 0xd0, 0x8c, 0xad,
        0x9d, 0x37,
    ]),
    SchemaHash::from_bytes([
        0x89, 0xff, 0x99, 0x63, 0xfe, 0x8c, 0xbe, 0x6b, 0xaa, 0xc1, 0x0d, 0x1e, 0xc1, 0xf9, 0x51,
        0x5e, 0x89, 0x2c, 0x97, 0xaf, 0x94, 0x1b, 0x68, 0x7e, 0x24, 0x43, 0x87, 0x3f, 0x4c, 0x31,
        0x17, 0x3d,
    ]),
    SchemaHash::from_bytes([
        0x91, 0x8e, 0x3b, 0x05, 0x44, 0xc7, 0xb1, 0x1b, 0x32, 0x65, 0xe1, 0xf5, 0x0f, 0x98, 0x74,
        0x97, 0x60, 0xb8, 0x5a, 0xa4, 0x2e, 0xf7, 0x84, 0x5c, 0xc5, 0xfb, 0xe6, 0xc0, 0xa9, 0x99,
        0x1c, 0xcf,
    ]),
    SchemaHash::from_bytes([
        0xfd, 0xa1, 0x90, 0x27, 0xfb, 0x2f, 0x04, 0x70, 0xa1, 0xef, 0x57, 0xe3, 0x4c, 0xb7, 0x6e,
        0xaa, 0x78, 0xec, 0x5d, 0x4f, 0xed, 0x6d, 0xd9, 0xe4, 0xcd, 0xfe, 0x87, 0x04, 0x7e, 0xe9,
        0x1d, 0xc3,
    ]),
    SchemaHash::from_bytes([
        0xd6, 0xe7, 0x2f, 0xe9, 0x9f, 0x89, 0xa5, 0x66, 0xd8, 0x52, 0x20, 0x56, 0x4b, 0x66, 0x09,
        0x87, 0x5d, 0x03, 0x65, 0xba, 0x7d, 0xf7, 0x8e, 0x45, 0x9d, 0x31, 0xdb, 0xb9, 0x2d, 0x3d,
        0x2b, 0xd2,
    ]),
    SchemaHash::from_bytes([
        0xeb, 0x0a, 0x5c, 0x28, 0x48, 0x9a, 0x76, 0x25, 0x3a, 0x8b, 0xa5, 0x7e, 0x5e, 0xcc, 0x40,
        0xc9, 0xbd, 0x77, 0xd2, 0x10, 0x0d, 0xd6, 0xa5, 0x56, 0x96, 0x63, 0x4d, 0xfd, 0xa9, 0x52,
        0x3d, 0xbd,
    ]),
];

/// The registries a predecessor store may carry, by its markers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PredecessorRegistries {
    /// Epoch 1, writer 5: v0.2.5's registry only.
    V025,
    /// Epoch 2, writer 1 or 2: every main build's registry.
    MainEpochTwo,
}

impl PredecessorRegistries {
    /// Whether a store of this predecessor may carry `digest`.
    pub(crate) fn admits(self, digest: &SchemaHash) -> bool {
        match self {
            Self::V025 => *digest == V025_FINAL_REGISTRY,
            Self::MainEpochTwo => MAIN_EPOCH_TWO_REGISTRIES.contains(digest),
        }
    }
}

/// The databases with a live token, one entry per token. Bounded by the
/// conversion host's single store; a token is the only way in or out.
static ADMITTED: Mutex<Vec<(DatabaseId, PredecessorRegistries)>> = Mutex::new(Vec::new());

/// Admits one database's predecessor registries while it lives.
#[derive(Debug)]
pub(crate) struct ConversionAdmission {
    database: DatabaseId,
    registries: PredecessorRegistries,
}

impl ConversionAdmission {
    /// Admits `database`'s `registries` until the token drops. `custody` can
    /// be constructed only inside the conversion intake
    /// (`maintenance::conversion_intake::IntakeCustody`), so no other code
    /// can mint a token.
    pub(crate) fn for_database(
        _custody: &crate::maintenance::IntakeCustody,
        database: DatabaseId,
        registries: PredecessorRegistries,
    ) -> Self {
        ADMITTED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((database, registries));
        Self {
            database,
            registries,
        }
    }
}

impl Drop for ConversionAdmission {
    fn drop(&mut self) {
        let mut admitted = ADMITTED.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = admitted
            .iter()
            .position(|entry| *entry == (self.database, self.registries))
        {
            admitted.swap_remove(at);
        }
    }
}

/// Whether `database` holds a live token whose predecessor registries
/// include `digest`. Every gate that admits the current registry admits such
/// a digest as it would the current one, and nowhere else.
pub(crate) fn admits(digest: &SchemaHash, database: DatabaseId) -> bool {
    ADMITTED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|(admitted, registries)| *admitted == database && registries.admits(digest))
}

/// [`admits`] for the database identity recorded in `meta`, the `META` table
/// of the transaction under the gate. A missing or undecodable identity
/// admits nothing.
pub(crate) fn admits_meta<T>(digest: &SchemaHash, meta: &T) -> bool
where
    T: ReadableTable<&'static str, &'static [u8]>,
{
    if !PredecessorRegistries::V025.admits(digest)
        && !PredecessorRegistries::MainEpochTwo.admits(digest)
    {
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

    fn digest(hex: &str) -> SchemaHash {
        let mut bytes = [0_u8; 32];
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).unwrap();
        }
        SchemaHash::from_bytes(bytes)
    }

    // req: CVT-006
    #[test]
    fn the_v025_registry_is_not_the_current_one() {
        assert_ne!(
            V025_FINAL_REGISTRY,
            riffdb_storage_api::proto_codec::current_record_registry_digest()
        );
    }

    // req: AFC-013, CVT-006
    /// The admitted main registries are exactly the reviewed fixture, which
    /// `scripts/generate-main-record-registries` derives from history; while
    /// main writes epoch 2, writer 1 or 2, the current registry is among them.
    #[test]
    fn the_main_registries_are_exactly_the_reviewed_fixture() {
        let fixture = include_str!("../../../fixtures/compatibility/main-record-registries-v1.txt");
        assert_eq!(
            fixture.lines().next(),
            Some("# riffdb.main-record-registries/v1")
        );
        let listed = fixture
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| digest(line.split(' ').next().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(listed, MAIN_EPOCH_TWO_REGISTRIES);
        let current = riffdb_storage_api::proto_codec::current_record_registry_digest();
        assert!(PredecessorRegistries::MainEpochTwo.admits(&current));
        assert!(!PredecessorRegistries::V025.admits(&current));
        assert!(!PredecessorRegistries::MainEpochTwo.admits(&V025_FINAL_REGISTRY));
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
        let token = ConversionAdmission::for_database(
            &crate::maintenance::IntakeCustody::for_test(),
            held,
            PredecessorRegistries::V025,
        );
        assert!(admits(&V025_FINAL_REGISTRY, held));
        assert!(!admits(&V025_FINAL_REGISTRY, other));
        assert!(!admits(&MAIN_EPOCH_TWO_REGISTRIES[0], held));
        drop(token);
        assert!(!admits(&V025_FINAL_REGISTRY, held));
        let token = ConversionAdmission::for_database(
            &crate::maintenance::IntakeCustody::for_test(),
            held,
            PredecessorRegistries::MainEpochTwo,
        );
        assert!(admits(&MAIN_EPOCH_TWO_REGISTRIES[0], held));
        assert!(!admits(&MAIN_EPOCH_TWO_REGISTRIES[0], other));
        assert!(!admits(&V025_FINAL_REGISTRY, held));
        drop(token);
        assert!(!admits(&MAIN_EPOCH_TWO_REGISTRIES[0], held));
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
            PredecessorRegistries::V025,
        );
        assert!(gate(&first));
        assert!(!gate(&second));
        drop(token);
        assert!(!gate(&first));
        assert!(!gate(&second));
    }
}
