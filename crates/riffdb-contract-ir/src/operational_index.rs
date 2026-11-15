//! Compiler-sealed physical values for operational secondary indexes.

use std::num::NonZeroU64;

use riffdb_types::{CanonicalRecord, CanonicalValue, Date, FieldId, Timestamp, hash_schema};

use crate::{
    EntitySchema, ExprId, ExpressionArena, ExpressionKind, IndexFieldEncodingV1, IndexSchema,
    IrValidationError, KeyComponentCodecV1, KeyPurpose, KeySchema, MAX_EXPRESSION_NODES, SchemaIr,
    TextKeyProfileV1, ValueTypeTag, bundle::encode_value_type, codec::Writer,
};

/// Missing-field discriminator in a presence-aware index.
pub const PRESENCE_MISSING_V1: u64 = 0;
/// Explicit-null discriminator in a presence-aware index.
pub const PRESENCE_NULL_V1: u64 = 1;
/// Present non-null discriminator in a presence-aware index.
pub const PRESENCE_VALUE_V1: u64 = 2;

/// Lowers one logical entity record to the exact physical index components.
pub fn encode_operational_index_values_v1(
    index: &IndexSchema,
    record: &CanonicalRecord,
) -> Result<Vec<CanonicalValue>, IrValidationError> {
    let mut values = Vec::with_capacity(index.key_schema().components().len());
    let mut physical_position = 0usize;
    for (field, encoding) in index.fields().iter().zip(index.encodings()) {
        let value = record_value(record, *field);
        match encoding {
            IndexFieldEncodingV1::Canonical => {
                values.push(value.cloned().ok_or(IrValidationError::InvalidKey {
                    reason: "canonical index field is missing",
                })?);
                physical_position += 1;
            }
            IndexFieldEncodingV1::Presence => match value {
                None => {
                    values.push(CanonicalValue::U64(PRESENCE_MISSING_V1));
                    values.push(presence_placeholder_v1(
                        index
                            .key_schema()
                            .components()
                            .get(physical_position + 1)
                            .ok_or(IrValidationError::InvalidKey {
                                reason: "presence payload component is missing",
                            })?,
                    )?);
                    physical_position += 2;
                }
                Some(CanonicalValue::Null) => {
                    values.push(CanonicalValue::U64(PRESENCE_NULL_V1));
                    values.push(presence_placeholder_v1(
                        index
                            .key_schema()
                            .components()
                            .get(physical_position + 1)
                            .ok_or(IrValidationError::InvalidKey {
                                reason: "presence payload component is missing",
                            })?,
                    )?);
                    physical_position += 2;
                }
                Some(value) => {
                    values.push(CanonicalValue::U64(PRESENCE_VALUE_V1));
                    values.push(value.clone());
                    physical_position += 2;
                }
            },
            IndexFieldEncodingV1::TextKey(profile) => {
                let Some(CanonicalValue::String(value)) = value else {
                    return Err(IrValidationError::InvalidKey {
                        reason: "text-key index field is absent or not a string",
                    });
                };
                let transformed = match profile {
                    TextKeyProfileV1::BinaryUtf8 => value.as_str().as_bytes().to_vec(),
                    // ADR-0172. The same transform the exact-text provider
                    // applies to a needle, so a stored value and a submitted
                    // one compare as equal text.
                    TextKeyProfileV1::UnicodeFold => {
                        riffdb_types::unicode_fold_v1(value.as_str()).into_bytes()
                    }
                };
                values.push(CanonicalValue::bytes(transformed).map_err(|_| {
                    IrValidationError::InvalidKey {
                        reason: "text-key output exceeds its bound",
                    }
                })?);
                physical_position += 1;
            }
        }
    }
    if values.len() != index.key_schema().components().len()
        || index
            .key_schema()
            .components()
            .iter()
            .zip(&values)
            .any(|(component, value)| {
                component.value_type().tag() == ValueTypeTag::Bytes
                    && !matches!(value, CanonicalValue::Bytes(_))
            })
    {
        return Err(IrValidationError::InvalidKey {
            reason: "operational index physical arity mismatch",
        });
    }
    Ok(values)
}

/// Lowers one logical entity record to the exact canonical covered record for
/// a covering index.
///
/// The cover is derived from the same post-image the index key is derived
/// from, so a covered read observes one consistent row. A cover field absent
/// from the record is an error rather than an omission: a short cover is
/// indistinguishable from durable corruption at read time and fails the query
/// closed, so it must never be written.
pub fn encode_operational_index_cover_v1(
    index: &IndexSchema,
    record: &CanonicalRecord,
) -> Result<CanonicalRecord, IrValidationError> {
    let mut covered = Vec::with_capacity(index.cover_fields().len());
    for field in index.cover_fields() {
        let value = record_value(record, *field).ok_or(IrValidationError::InvalidKey {
            reason: "covered index field is missing",
        })?;
        covered.push((*field, value.clone()));
    }
    // `CanonicalRecord::new` sorts by stable ID, so the declared cover order
    // does not have to be ascending; the stored record is canonical either way.
    CanonicalRecord::new(covered).map_err(|_| IrValidationError::InvalidKey {
        reason: "covered index fields are not a canonical record",
    })
}

/// Returns the unique ignored payload stored beside a missing/null discriminator.
pub fn presence_placeholder_v1(
    component: &crate::KeyComponentSchema,
) -> Result<CanonicalValue, IrValidationError> {
    Ok(match component.value_type().tag() {
        ValueTypeTag::Bool => CanonicalValue::Bool(false),
        ValueTypeTag::I64 => CanonicalValue::I64(0),
        ValueTypeTag::U64 => CanonicalValue::U64(0),
        ValueTypeTag::String => {
            CanonicalValue::string(String::new()).map_err(|_| IrValidationError::InvalidKey {
                reason: "presence string placeholder is invalid",
            })?
        }
        ValueTypeTag::Bytes => {
            CanonicalValue::bytes(Vec::new()).map_err(|_| IrValidationError::InvalidKey {
                reason: "presence bytes placeholder is invalid",
            })?
        }
        ValueTypeTag::Timestamp => {
            CanonicalValue::Timestamp(Timestamp::new(0, 0).map_err(|_| {
                IrValidationError::InvalidKey {
                    reason: "presence timestamp placeholder is invalid",
                }
            })?)
        }
        ValueTypeTag::Date => CanonicalValue::Date(Date::new(0)),
        ValueTypeTag::Uuid => CanonicalValue::Uuid([0; 16]),
        ValueTypeTag::Enum => CanonicalValue::Enum {
            type_id: component.value_type().enum_type_id().ok_or(
                IrValidationError::InvalidKey {
                    reason: "presence enum placeholder has no type",
                },
            )?,
            variant_id: *component.enum_variants().first().ok_or(
                IrValidationError::InvalidKey {
                    reason: "presence enum placeholder has no variant",
                },
            )?,
        },
        _ => {
            return Err(IrValidationError::InvalidKey {
                reason: "presence payload is not an authoritative key scalar",
            });
        }
    })
}

fn record_value(record: &CanonicalRecord, field: FieldId) -> Option<&CanonicalValue> {
    record
        .fields()
        .binary_search_by_key(&field, |(candidate, _)| *candidate)
        .ok()
        .map(|position| &record.fields()[position].1)
}

const INDEX_LAYOUT_EPOCH_DOMAIN_V1: &[u8] = b"riffdb.index-layout-epoch/v1\0";
const MAX_INDEX_LAYOUT_FINGERPRINT_BYTES: usize = 65_536;

/// Computes the deterministic physical layout epoch (`NonZeroU64`) for one
/// secondary index under `schema`.
///
/// The epoch hashes only physical layout facts (owning aggregate partition
/// derivation, entity primary-key layout, index key fields/encodings/physical
/// component codecs, and sorted covered field IDs + value types). Unrelated
/// entity fields, command/event/projection changes, and symbolic renames
/// preserving numeric stable IDs leave the epoch unchanged.
pub fn compute_index_layout_epoch_v1(
    schema: &SchemaIr,
    entity: &EntitySchema,
    index: &IndexSchema,
) -> Result<NonZeroU64, IrValidationError> {
    if index.key_schema().purpose()
        != (KeyPurpose::Index {
            index_id: index.id(),
            entity_type: entity.id(),
        })
    {
        return Err(IrValidationError::InvalidReference {
            kind: "index owner entity",
        });
    }
    let mut writer = Writer::new(MAX_INDEX_LAYOUT_FINGERPRINT_BYTES);
    writer.raw(INDEX_LAYOUT_EPOCH_DOMAIN_V1)?;

    if let Some(aggregate) = schema.aggregate_for_entity(entity.id()) {
        writer.bool(true)?;
        writer.u32(aggregate.id().get())?;
        writer.u32(aggregate.root().get())?;
        encode_physical_key_schema(&mut writer, aggregate.keys().partition_schema())?;
        encode_expression_subtree(
            &mut writer,
            aggregate.keys().expressions(),
            aggregate.keys().partition_expression(),
            0,
        )?;
        let route = schema.partition_route_fields(entity.id())?;
        writer.u32(route.len() as u32)?;
        for field in route {
            writer.u32(field.get())?;
        }
    } else {
        writer.bool(false)?;
    }

    writer.u32(entity.id().get())?;
    writer.u32(entity.primary_key_fields().len() as u32)?;
    for field in entity.primary_key_fields() {
        writer.u32(field.get())?;
    }
    encode_physical_key_schema(&mut writer, entity.primary_key())?;

    writer.u32(index.id().get())?;
    writer.u32(index.fields().len() as u32)?;
    for field in index.fields() {
        writer.u32(field.get())?;
    }
    writer.u32(index.encodings().len() as u32)?;
    let mut component_cursor = 0usize;
    for encoding in index.encodings() {
        match encoding {
            IndexFieldEncodingV1::Canonical => {
                writer.u8(0)?;
                component_cursor += 1;
            }
            IndexFieldEncodingV1::Presence => {
                writer.u8(1)?;
                let payload_component = index
                    .key_schema()
                    .components()
                    .get(component_cursor + 1)
                    .ok_or(IrValidationError::InvalidKey {
                    reason: "presence payload component is missing",
                })?;
                if payload_component.value_type().tag() == ValueTypeTag::Enum {
                    let placeholder_variant = payload_component.enum_variants().first().ok_or(
                        IrValidationError::InvalidKey {
                            reason: "presence enum placeholder has no variant",
                        },
                    )?;
                    writer.u32(placeholder_variant.get())?;
                }
                component_cursor += 2;
            }
            IndexFieldEncodingV1::TextKey(TextKeyProfileV1::BinaryUtf8) => {
                writer.u8(2)?;
                writer.u8(0)?;
                component_cursor += 1;
            }
            IndexFieldEncodingV1::TextKey(TextKeyProfileV1::UnicodeFold) => {
                writer.u8(2)?;
                writer.u8(1)?;
                component_cursor += 1;
            }
        }
    }
    encode_physical_key_schema(&mut writer, index.key_schema())?;

    let mut sorted_cover = index.cover_fields().to_vec();
    sorted_cover.sort_unstable();
    writer.u32(sorted_cover.len() as u32)?;
    for field_id in sorted_cover {
        writer.u32(field_id.get())?;
        let field = entity
            .record()
            .field(field_id)
            .ok_or(IrValidationError::InvalidReference {
                kind: "covered index field",
            })?;
        encode_value_type(&mut writer, field.value_type())?;
    }

    let digest = hash_schema(&writer.finish());
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&digest.as_bytes()[..8]);
    let raw = u64::from_be_bytes(prefix);
    Ok(NonZeroU64::new(if raw == 0 { 1 } else { raw }).expect("mapped non-zero epoch"))
}

fn encode_physical_key_schema(
    writer: &mut Writer,
    schema: &KeySchema,
) -> Result<(), IrValidationError> {
    let codec_version = schema.codec_version();
    writer.u32(codec_version)?;
    writer.u8(schema.purpose().tag())?;
    match schema.purpose() {
        KeyPurpose::Entity(id) => writer.u32(id.get())?,
        KeyPurpose::Partition(id) | KeyPurpose::Conflict(id) => writer.u32(id.get())?,
        KeyPurpose::Index {
            index_id,
            entity_type,
        } => {
            writer.u32(index_id.get())?;
            writer.u32(entity_type.get())?;
        }
    }
    writer.u32(schema.components().len() as u32)?;
    for component in schema.components() {
        encode_value_type(writer, component.value_type())?;
        writer.u8(match component.codec() {
            KeyComponentCodecV1::Canonical => 0,
            KeyComponentCodecV1::OrderedBytes => 1,
        })?;
        writer.u32(component.maximum_payload_bytes() as u32)?;
    }
    writer.u32(schema.maximum_encoded_bytes() as u32)?;
    writer.bool(schema.entity_key_schema().is_some())?;
    if let Some(entity) = schema.entity_key_schema() {
        encode_physical_key_schema(writer, entity)?;
    }
    Ok(())
}

fn encode_expression_subtree(
    writer: &mut Writer,
    arena: &ExpressionArena,
    expr_id: ExprId,
    depth: usize,
) -> Result<(), IrValidationError> {
    if depth >= MAX_EXPRESSION_NODES {
        return Err(IrValidationError::LimitExceeded {
            kind: "index layout expression depth",
            actual: depth + 1,
            maximum: MAX_EXPRESSION_NODES,
        });
    }
    let node = arena
        .get(expr_id)
        .ok_or(IrValidationError::InvalidReference {
            kind: "index layout partition expression",
        })?;
    writer.u8(node.kind().tag())?;
    encode_value_type(writer, node.result_type())?;
    match node.kind() {
        ExpressionKind::Constant(value) => writer.canonical_value(
            value,
            IrValidationError::TypeMismatch {
                context: "index layout constant encoding",
            },
        )?,
        ExpressionKind::InputField(field)
        | ExpressionKind::ServiceValue(field)
        | ExpressionKind::CollectionElementField(field)
        | ExpressionKind::SourceEventField(field) => {
            writer.u32(field.get())?;
        }
        ExpressionKind::CollectionElement
        | ExpressionKind::TransactionTime
        | ExpressionKind::TransactionDate => {}
        ExpressionKind::CompleteBinding(binding) => writer.u32(binding.get())?,
        ExpressionKind::BoundField { binding, field } => {
            writer.u32(binding.get())?;
            writer.u32(field.get())?;
        }
        ExpressionKind::SchemaField { entity_type, field } => {
            writer.u32(entity_type.get())?;
            writer.u32(field.get())?;
        }
        ExpressionKind::RootValidationField { read, field } => {
            writer.u32(read.get())?;
            writer.u32(field.get())?;
        }
        ExpressionKind::Unary { operator, operand } => {
            writer.u8(*operator as u8)?;
            encode_expression_subtree(writer, arena, *operand, depth + 1)?;
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            writer.u8(*operator as u8)?;
            encode_expression_subtree(writer, arena, *left, depth + 1)?;
            encode_expression_subtree(writer, arena, *right, depth + 1)?;
        }
    }
    Ok(())
}
