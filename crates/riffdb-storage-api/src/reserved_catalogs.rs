//! Reserved catalog V1 and V2 identities (ADR-0399, VER-007).
//!
//! No production binary reads, writes or dispatches on catalog V1 or V2: a
//! release opens only Fresh V3 stores. Their declarations, revision-1
//! records and frozen vectors stay registered, and this module, compiled only
//! for tests and the `test-fixtures` feature, keeps them decodable so the
//! frozen vectors still prove their exact bytes. `scripts/check-no-upgrade-path`
//! refuses any catalog V1 or V2 reference in production code outside it.

use crate::{AuthoritativeNamespaceV3, AuthoritativeStateCatalogV1, AuthoritativeStateCatalogV2};

/// Whether `catalog` is one of the reserved catalog V1 or V2 identities.
pub(crate) fn is_reserved(catalog: [u8; 32]) -> bool {
    catalog == AuthoritativeStateCatalogV1.digest()
        || catalog == AuthoritativeStateCatalogV2.digest()
}

/// The frame source count a reserved catalog's frozen header carries.
pub(crate) fn source_count(catalog: [u8; 32], original: usize, fencing: usize) -> Option<usize> {
    if catalog == AuthoritativeStateCatalogV1.digest() {
        Some(original)
    } else if catalog == AuthoritativeStateCatalogV2.digest() {
        Some(fencing)
    } else {
        None
    }
}

/// The namespace a reserved catalog assigns to `tag`, or `None` when the
/// catalog is not reserved or does not hold the tag.
pub(crate) fn namespace(catalog: [u8; 32], tag: u16) -> Option<Option<AuthoritativeNamespaceV3>> {
    if catalog == AuthoritativeStateCatalogV1.digest() {
        Some(AuthoritativeStateCatalogV1.by_tag(tag).map(Into::into))
    } else if catalog == AuthoritativeStateCatalogV2.digest() {
        Some(AuthoritativeStateCatalogV2.by_tag(tag).map(Into::into))
    } else {
        None
    }
}
