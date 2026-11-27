//! The production record writers and readers: catalog V3 revision 2 only.
//! Revision-1 records belong to the reserved catalog V2 (ADR-0399, VER-007);
//! no production path encodes or decodes them, and one met in a store is
//! refused by the revision-2 decoder's exact record identity, never decoded.
use super::{
    Admission, AuthoritativeStateCatalogV3, CanonicalStoredEnvelopeV1, DurableCodecError,
    DurableCodecErrorKind, EncodedPageItem, Fence, Promotion,
    decode_primary_fence_administration_v2, decode_promotion_administration_v2,
    decode_replication_primary_admission_v2, encode_primary_fence_administration_v2,
    encode_promotion_administration_v2, encode_replication_primary_admission_v2,
};

fn require_catalog_v3(digest: [u8; 32]) -> Result<(), DurableCodecError> {
    if digest == AuthoritativeStateCatalogV3.digest() {
        Ok(())
    } else {
        Err(DurableCodecError::new(
            DurableCodecErrorKind::IncompatibleFormat,
        ))
    }
}

/// Writes the catalog V3 fence record, never a caller-supplied version.
pub fn encode_primary_fence_administration(
    value: &Fence,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    require_catalog_v3(value.lineage().catalog_digest())?;
    encode_primary_fence_administration_v2(value)
}
/// Reads only the catalog V3 fence record; any other identity is refused.
pub fn decode_primary_fence_administration(
    encoded: &[u8],
) -> Result<EncodedPageItem<Fence>, DurableCodecError> {
    decode_primary_fence_administration_v2(encoded)
}
/// Writes the catalog V3 admission record.
pub fn encode_replication_primary_admission(
    value: &Admission,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    require_catalog_v3(value.lineage().catalog_digest())?;
    encode_replication_primary_admission_v2(value)
}
/// Reads only the catalog V3 admission record without interpreting absent
/// state as Active.
pub fn decode_replication_primary_admission(
    encoded: &[u8],
) -> Result<EncodedPageItem<Admission>, DurableCodecError> {
    decode_replication_primary_admission_v2(encoded)
}
/// Writes the catalog V3 promotion record from its checked published lineage.
pub fn encode_promotion_administration(
    value: &Promotion,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let selection = value
        .attempt()
        .selection()
        .ok_or_else(DurableCodecError::corrupt)?;
    require_catalog_v3(selection.published_lineage().catalog_digest())?;
    encode_promotion_administration_v2(value)
}
/// Reads only the catalog V3 promotion record; schema, checksum and semantic
/// errors refuse.
pub fn decode_promotion_administration(
    encoded: &[u8],
) -> Result<EncodedPageItem<Promotion>, DurableCodecError> {
    decode_promotion_administration_v2(encoded)
}
