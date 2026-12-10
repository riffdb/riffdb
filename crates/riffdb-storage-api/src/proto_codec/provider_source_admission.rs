//! Admitted entity reconstruction through the ordinary semantic mapper.
// req: OQ-040
use super::{DurableCodecError, application::entity_from_proto};
use crate::StoredEntityRecordV1;
use riffdb_proto::envelope::{
    ProviderDecodeScratchV1, ProviderSourceDecodeErrorV1, inspect_provider_source_decode_v1,
};
use riffdb_proto::storage::v1 as wire;
use riffdb_types::exact_provider_budget_v1::{
    BudgetUnavailable, ProviderAllocationOwner, ProviderBudget,
};
use riffdb_types::inspect_canonical_decode_capacity_v1;

/// Safe separation between retriable admission and ordinary semantic rejection.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProviderRecordDecodeErrorV1 {
    /// Aggregate capacity or allocation is unavailable.
    AdmissionUnavailable,
    /// Ordinary durable semantic validation failed.
    Codec(DurableCodecError),
}
impl From<BudgetUnavailable> for ProviderRecordDecodeErrorV1 {
    fn from(_: BudgetUnavailable) -> Self {
        Self::AdmissionUnavailable
    }
}
impl From<DurableCodecError> for ProviderRecordDecodeErrorV1 {
    fn from(error: DurableCodecError) -> Self {
        Self::Codec(error)
    }
}
impl From<ProviderSourceDecodeErrorV1> for ProviderRecordDecodeErrorV1 {
    fn from(error: ProviderSourceDecodeErrorV1) -> Self {
        match error {
            ProviderSourceDecodeErrorV1::CapacityUnavailable => Self::AdmissionUnavailable,
            ProviderSourceDecodeErrorV1::Envelope(error) => {
                Self::Codec(DurableCodecError::from_decode_envelope(error))
            }
        }
    }
}
impl std::fmt::Display for ProviderRecordDecodeErrorV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AdmissionUnavailable => {
                f.write_str("provider record decode admission unavailable")
            }
            Self::Codec(error) => std::fmt::Display::fmt(error, f),
        }
    }
}
impl std::error::Error for ProviderRecordDecodeErrorV1 {}

/// Immutable first-party read capture with final-reference ownership.
#[doc(hidden)]
pub type AdmittedProviderEntityRecordV1 = ProviderAllocationOwner<StoredEntityRecordV1>;

/// Immutable admitted metadata for the normal entity partition page.
#[doc(hidden)]
pub type AdmittedProviderEntityPartitionPageV1 =
    ProviderAllocationOwner<crate::AuthoritativeEntityPartitionScanPage>;

/// Decode a provider entity on the same captured input. The generated wire
/// message, private encoding scratch, semantic allocations and shared canonical
/// fields are admitted before construction. All ordinary semantic checks remain.
#[doc(hidden)]
pub fn decode_provider_entity_record_admitted_v1(
    encoded: &[u8],
    budget: &ProviderBudget,
) -> Result<AdmittedProviderEntityRecordV1, ProviderRecordDecodeErrorV1> {
    let input = inspect_provider_source_decode_v1::<wire::StoredEntityRecordV1>(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    let decoded = inspect_canonical_decode_capacity_v1(input.canonical_payload())
        .map_err(|_| DurableCodecError::corrupt())?;
    // Semantic reconstruction verifies canonical fields by decoding and
    // re-encoding; the mapper also reconstructs key and binding metadata.
    // Four source copies cover the generated clone, verification buffers and
    // retained encoded fields; canonical heap sizing is structural, not a byte
    // length multiplier. Shared-field and containing-root owners are separate.
    let metadata_bytes = u64::try_from(encoded.len())
        .ok()
        .and_then(|bytes| bytes.checked_mul(8))
        .and_then(|bytes| bytes.checked_add(32 * 1024))
        .ok_or(BudgetUnavailable)?;
    let field_bytes = decoded
        .owned_heap_bytes()
        .checked_add(metadata_bytes)
        .ok_or(BudgetUnavailable)?;
    let maximum = field_bytes
        .checked_add(metadata_bytes)
        .ok_or(BudgetUnavailable)?;
    let mut work = budget.reserve(maximum)?;
    let mut scratch = ProviderDecodeScratchV1::new(encoded.len(), budget)?;
    let message = input.decode_with_scratch(&mut scratch)?;
    let record = entity_from_proto((*message).clone())?;
    // Original fields are held in their charged data owner. A semantic record
    // clone shares that owner, so dropping this read cannot release live fields.
    let original = work.split(field_bytes)?.commit_value(record)?;
    let record = StoredEntityRecordV1::from_admitted_provider_original_v1(original);
    drop(message);
    drop(scratch);
    work.commit_value(record).map_err(Into::into)
}

/// Only the policy's selected fields and their admitted ownership.
#[doc(hidden)]
pub type AdmittedProviderPolicyFieldsV1 = ProviderAllocationOwner<riffdb_types::CanonicalRecord>;

/// Validate a borrowed entity and project only fields needed by the policy.
/// Skipped fields are validated without owning their payloads.
#[doc(hidden)]
pub fn decode_provider_policy_fields_admitted_v1(
    encoded: &[u8],
    expected: &crate::EntityTarget,
    requested: &[riffdb_types::FieldId],
    budget: &ProviderBudget,
) -> Result<AdmittedProviderPolicyFieldsV1, ProviderRecordDecodeErrorV1> {
    // The codec admits a generated header of at most 8 KiB. Its decoded
    // metadata, exact encoding, key reconstruction and envelope scratch all
    // retire here; no reservation depends on the whole encoded row's length.
    let header_work = budget.reserve(128 * 1024)?;
    let (_, fields) = inspect_policy_entity_v1(encoded, expected)?;
    drop(header_work);
    let projected = riffdb_types::inspect_canonical_projection_capacity_v1(fields, requested)
        .map_err(|_| DurableCodecError::corrupt())?;
    let work = budget.reserve(projected.checked_add(4096).ok_or(BudgetUnavailable)?)?;
    let record = riffdb_types::decode_canonical_record_projection_v1(fields, requested)
        .map_err(|_| DurableCodecError::corrupt())?;
    work.commit_value(record).map_err(Into::into)
}

fn inspect_policy_entity_v1<'a>(
    encoded: &'a [u8],
    expected: &crate::EntityTarget,
) -> Result<(crate::DurableKeySchemaBindingV1, &'a [u8]), DurableCodecError> {
    let (mut header, fields) =
        riffdb_proto::envelope::inspect_provider_entity_projection_v1(encoded)
            .map_err(DurableCodecError::from_decode_envelope)?;
    let (target, _, _, binding) = super::application::entity_identity_from_proto(&mut header)?;
    if &target != expected {
        return Err(DurableCodecError::corrupt());
    }
    Ok((binding, fields))
}

/// Validates a borrowed point record and decodes only the selected fields,
/// retaining the writer binding for lineage validation.
#[doc(hidden)]
pub fn decode_entity_policy_fields_v1(
    encoded: &[u8],
    expected: &crate::EntityTarget,
    requested: &[riffdb_types::FieldId],
) -> Result<
    (
        crate::DurableKeySchemaBindingV1,
        riffdb_types::CanonicalRecord,
    ),
    DurableCodecError,
> {
    let (binding, fields) = inspect_policy_entity_v1(encoded, expected)?;
    let record = riffdb_types::decode_canonical_record_projection_v1(fields, requested)
        .map_err(|_| DurableCodecError::corrupt())?;
    Ok((binding, record))
}

/// Immutable metadata and deep covered-value ownership for an ordinary index page.
#[doc(hidden)]
pub type AdmittedProviderIndexPageV1 = ProviderAllocationOwner<crate::AuthoritativeIndexScanPage>;

/// Decode current index source through the ordinary semantic mapper. Generated
/// payloads, semantic covered values and encoded sharing are admitted separately.
#[doc(hidden)]
pub fn decode_provider_index_record_admitted_v1(
    encoded: &[u8],
    budget: &ProviderBudget,
) -> Result<ProviderAllocationOwner<crate::StoredIndexEntryV2>, ProviderRecordDecodeErrorV1> {
    let input = inspect_provider_source_decode_v1::<wire::StoredIndexEntryV2>(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    let decoded = inspect_canonical_decode_capacity_v1(input.canonical_payload())
        .map_err(|_| DurableCodecError::corrupt())?;
    let encoded_len = u64::try_from(encoded.len()).map_err(|_| BudgetUnavailable)?;
    let metadata = encoded_len
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(32 * 1024))
        .ok_or(BudgetUnavailable)?;
    let maximum = decoded
        .owned_heap_bytes()
        .checked_add(metadata)
        .ok_or(BudgetUnavailable)?;
    let mut work = budget.reserve(maximum)?;
    let bytes_work = work.split(
        encoded_len
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(2048))
            .ok_or(BudgetUnavailable)?,
    )?;
    let mut scratch = ProviderDecodeScratchV1::new(encoded.len(), budget)?;
    let message = input.decode_with_scratch(&mut scratch)?;
    let record = super::application::index_entry_from_proto((*message).clone())?;
    let record = crate::StoredIndexEntryV2::from_admitted_provider_encoded_v1(record, bytes_work)?;
    drop(message);
    drop(scratch);
    work.commit_value(record).map_err(Into::into)
}

/// Verify a relationship row in place and retain only its key and partition.
#[doc(hidden)]
pub fn decode_provider_policy_index_entry_admitted_v1(
    encoded: &[u8],
    budget: &ProviderBudget,
) -> Result<ProviderAllocationOwner<crate::ProviderPolicyIndexEntryV1>, ProviderRecordDecodeErrorV1>
{
    // Both framing variants and the generated metadata are checked without
    // reconstructing the potentially large, unrelated canonical cover.
    let work = budget.reserve(160 * 1024)?;
    let (header, cover) =
        riffdb_proto::envelope::inspect_provider_policy_index_metadata_v1(encoded)
            .map_err(DurableCodecError::from_decode_envelope)?;
    let entry = super::application::policy_index_entry_from_proto(header, cover)?;
    let retained = (entry.key().as_bytes().len() + entry.partition_key().as_bytes().len()) as u64;
    work.retain(2 * retained + 2048)?
        .commit_value(entry)
        .map_err(Into::into)
}

/// Decode index-generation source metadata with the ordinary target/binding
/// mapper and caller-admitted canonical scratch on both framing variants.
#[doc(hidden)]
pub fn decode_provider_index_epoch_admitted_v1(
    encoded: &[u8],
    budget: &ProviderBudget,
) -> Result<ProviderAllocationOwner<crate::StoredIndexEpochV1>, ProviderRecordDecodeErrorV1> {
    let input = inspect_provider_source_decode_v1::<wire::StoredIndexGenerationV2>(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    let maximum = u64::try_from(encoded.len())
        .ok()
        .and_then(|bytes| bytes.checked_mul(8))
        .and_then(|bytes| bytes.checked_add(32 * 1024))
        .ok_or(BudgetUnavailable)?;
    let work = budget.reserve(maximum)?;
    let mut scratch = ProviderDecodeScratchV1::new(encoded.len(), budget)?;
    let message = input.decode_with_scratch(&mut scratch)?;
    let epoch = super::application::index_epoch_from_proto((*message).clone())?;
    drop(message);
    drop(scratch);
    work.commit_value(epoch).map_err(Into::into)
}
