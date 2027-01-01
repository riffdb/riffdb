//! Schema-directed canonical entity, partition, conflict, and index keys.

use std::fmt;

use riffdb_types::{
    AggregateTypeId, CanonicalBytes, CanonicalString, CanonicalValue, ConflictKey,
    ConflictKeyBuilder, Date, EntityKey, EntityKeyBuilder, EntityTypeId, EnumVariantId,
    IndexEntryKey, IndexEntryKeyBuilder, IndexId, MAX_KEY_BYTES, PartitionKey, PartitionKeyBuilder,
    Timestamp,
};

use crate::{IrValidationError, ValueType, ValueTypeTag, checked_len};

/// Immutable v1 key codec version.
pub const KEY_CODEC_VERSION_V1: u32 = 1;
/// Key codec supporting order-preserving byte components.
pub const KEY_CODEC_VERSION_V2: u32 = 2;

/// Physical codec for one key component.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum KeyComponentCodecV1 {
    /// Existing fixed-width or length-delimited canonical encoding.
    Canonical,
    /// Zero-escaped, zero-terminated bytes preserving lexicographic byte order.
    OrderedBytes,
}

/// A closed authoritative key purpose and stable owner.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum KeyPurpose {
    /// Entity primary key.
    Entity(EntityTypeId),
    /// One aggregate's logical partition.
    Partition(AggregateTypeId),
    /// One aggregate's exclusive conflict domain.
    Conflict(AggregateTypeId),
    /// Local secondary index entry.
    Index {
        /// Stable index ID.
        index_id: IndexId,
        /// Owning entity ID.
        entity_type: EntityTypeId,
    },
}

impl KeyPurpose {
    pub(crate) fn tag(self) -> u8 {
        match self {
            Self::Entity(_) => crate::format_registry::key_purpose::ENTITY,
            Self::Partition(_) => crate::format_registry::key_purpose::PARTITION,
            Self::Conflict(_) => crate::format_registry::key_purpose::CONFLICT,
            Self::Index { .. } => crate::format_registry::key_purpose::INDEX,
        }
    }
}

/// One exact closed-registry key component.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyComponentSchema {
    value_type: ValueType,
    enum_variants: Vec<EnumVariantId>,
    codec: KeyComponentCodecV1,
    maximum_payload_bytes: usize,
}

impl KeyComponentSchema {
    /// Creates a checked component. Enum variants are required only for enum types.
    pub fn new(
        value_type: ValueType,
        mut enum_variants: Vec<EnumVariantId>,
    ) -> Result<Self, IrValidationError> {
        if !value_type.is_authoritative_key_scalar() {
            return Err(IrValidationError::InvalidKey {
                reason: "type is not a v1 authoritative key scalar",
            });
        }
        enum_variants.sort_unstable();
        if enum_variants.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(IrValidationError::NonCanonicalOrder {
                kind: "key enum variants",
            });
        }
        if value_type.tag() == ValueTypeTag::Enum {
            if enum_variants.is_empty() {
                return Err(IrValidationError::Empty {
                    kind: "key enum variants",
                });
            }
        } else if !enum_variants.is_empty() {
            return Err(IrValidationError::InvalidKey {
                reason: "non-enum key component carries enum variants",
            });
        }
        let maximum_payload_bytes =
            authoritative_component_maximum(&value_type, KeyComponentCodecV1::Canonical)?;
        Ok(Self {
            value_type,
            enum_variants,
            codec: KeyComponentCodecV1::Canonical,
            maximum_payload_bytes,
        })
    }

    /// Creates a bounded order-preserving byte component for text prefix indexes.
    pub fn ordered_bytes(maximum_bytes: usize) -> Result<Self, IrValidationError> {
        let value_type = ValueType::bytes(maximum_bytes)?;
        let codec = KeyComponentCodecV1::OrderedBytes;
        let maximum_payload_bytes = authoritative_component_maximum(&value_type, codec)?;
        Ok(Self {
            value_type,
            enum_variants: Vec::new(),
            codec,
            maximum_payload_bytes,
        })
    }

    /// Component type.
    #[must_use]
    pub const fn value_type(&self) -> &ValueType {
        &self.value_type
    }

    /// Canonically ordered allowed variants for an enum component.
    #[must_use]
    pub fn enum_variants(&self) -> &[EnumVariantId] {
        &self.enum_variants
    }

    /// Exact physical component codec.
    #[must_use]
    pub const fn codec(&self) -> KeyComponentCodecV1 {
        self.codec
    }

    /// Maximum encoded component payload length, excluding the six-byte envelope.
    #[must_use]
    pub const fn maximum_payload_bytes(&self) -> usize {
        self.maximum_payload_bytes
    }
}

/// A fully checked schema-directed authoritative key codec.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeySchema {
    purpose: KeyPurpose,
    components: Vec<KeyComponentSchema>,
    entity_key_schema: Option<Box<KeySchema>>,
    maximum_encoded_bytes: usize,
}

impl KeySchema {
    /// Lowest codec version capable of reproducing this schema.
    #[must_use]
    pub fn codec_version(&self) -> u32 {
        if self
            .components
            .iter()
            .any(|component| component.codec == KeyComponentCodecV1::OrderedBytes)
            || self
                .entity_key_schema
                .as_deref()
                .is_some_and(|schema| schema.codec_version() == KEY_CODEC_VERSION_V2)
        {
            KEY_CODEC_VERSION_V2
        } else {
            KEY_CODEC_VERSION_V1
        }
    }

    /// Creates an entity, partition, or conflict schema.
    pub fn new(
        purpose: KeyPurpose,
        components: Vec<KeyComponentSchema>,
    ) -> Result<Self, IrValidationError> {
        if matches!(purpose, KeyPurpose::Index { .. }) {
            return Err(IrValidationError::InvalidKey {
                reason: "index key schema requires its owning entity key schema",
            });
        }
        if components.is_empty() {
            return Err(IrValidationError::Empty {
                kind: "key components",
            });
        }
        if matches!(purpose, KeyPurpose::Partition(_)) && components.len() != 1 {
            return Err(IrValidationError::InvalidKey {
                reason: "partition key schema must contain exactly one component",
            });
        }
        checked_len("key components", components.len(), 1_024)?;
        let maximum_encoded_bytes = complete_key_maximum(&components, None)?;
        Ok(Self {
            purpose,
            components,
            entity_key_schema: None,
            maximum_encoded_bytes,
        })
    }

    /// Creates a complete local-index entry schema.
    pub fn index(
        index_id: IndexId,
        entity_type: EntityTypeId,
        components: Vec<KeyComponentSchema>,
        entity_key_schema: KeySchema,
    ) -> Result<Self, IrValidationError> {
        if entity_key_schema.purpose != KeyPurpose::Entity(entity_type) {
            return Err(IrValidationError::InvalidKey {
                reason: "index entity key schema has the wrong owner",
            });
        }
        if components.is_empty() {
            return Err(IrValidationError::Empty {
                kind: "index components",
            });
        }
        checked_len("index components", components.len(), 1_024)?;
        let maximum_encoded_bytes =
            complete_key_maximum(&components, Some(entity_key_schema.maximum_encoded_bytes))?;
        Ok(Self {
            purpose: KeyPurpose::Index {
                index_id,
                entity_type,
            },
            components,
            entity_key_schema: Some(Box::new(entity_key_schema)),
            maximum_encoded_bytes,
        })
    }

    /// Purpose and stable owner.
    #[must_use]
    pub const fn purpose(&self) -> KeyPurpose {
        self.purpose
    }

    /// Ordered component schemas.
    #[must_use]
    pub fn components(&self) -> &[KeyComponentSchema] {
        &self.components
    }

    /// Maximum complete encoded key length.
    #[must_use]
    pub const fn maximum_encoded_bytes(&self) -> usize {
        self.maximum_encoded_bytes
    }

    /// Referenced complete entity-key schema for an index entry.
    #[must_use]
    pub fn entity_key_schema(&self) -> Option<&Self> {
        self.entity_key_schema.as_deref()
    }

    /// Encodes a complete entity primary key.
    pub fn encode_entity(&self, values: &[CanonicalValue]) -> Result<EntityKey, IrValidationError> {
        let KeyPurpose::Entity(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an entity key schema",
            });
        };
        let mut builder = EntityKeyBuilder::new(owner);
        append_components(&mut builder, &self.components, values)?;
        builder.finish().map_err(|_| IrValidationError::InvalidKey {
            reason: "entity key exceeds its bound",
        })
    }

    /// Encodes a validated leading-component prefix for a bounded derived-state rebuild scan.
    #[doc(hidden)]
    pub fn encode_entity_prefix(
        &self,
        values: &[CanonicalValue],
    ) -> Result<Vec<u8>, IrValidationError> {
        let KeyPurpose::Entity(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an entity key schema",
            });
        };
        if values.is_empty() || values.len() > self.components.len() {
            return Err(IrValidationError::InvalidKey {
                reason: "entity prefix must contain leading components",
            });
        }
        let mut builder = EntityKeyBuilder::new(owner);
        append_components(&mut builder, &self.components[..values.len()], values)?;
        Ok(builder.as_bytes().to_vec())
    }

    /// Decodes and validates a complete entity primary key.
    pub fn decode_entity(&self, key: &EntityKey) -> Result<Vec<CanonicalValue>, IrValidationError> {
        let KeyPurpose::Entity(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an entity key schema",
            });
        };
        decode_complete_components(key.as_bytes(), &[0x45, 0x01], owner.get(), &self.components)
    }

    /// Validates a complete entity primary key without materializing its values.
    ///
    /// Runs exactly [`Self::decode_entity`]'s checks in the same order over the
    /// same cursor and rejects the same keys; the decoded component values are
    /// dropped rather than collected, so a caller that only needs the key
    /// proved well formed does not pay for a vector it discards.
    pub fn validate_entity(&self, key: &EntityKey) -> Result<(), IrValidationError> {
        self.validate_entity_bytes(key.as_bytes())
    }

    /// Validates raw canonical entity primary key bytes without allocating an
    /// owned [`EntityKey`] or component vector.
    pub fn validate_entity_bytes(&self, bytes: &[u8]) -> Result<(), IrValidationError> {
        if bytes.len() > riffdb_types::MAX_KEY_BYTES {
            return Err(IrValidationError::InvalidKey {
                reason: "invalid nested entity key envelope",
            });
        }
        let KeyPurpose::Entity(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an entity key schema",
            });
        };
        complete_components::<false>(bytes, &[0x45, 0x01], owner.get(), &self.components)
            .map(|_| ())
    }

    /// Encodes a complete logical partition key.
    pub fn encode_partition(
        &self,
        values: &[CanonicalValue],
    ) -> Result<PartitionKey, IrValidationError> {
        let KeyPurpose::Partition(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not a partition key schema",
            });
        };
        let mut builder = PartitionKeyBuilder::new(owner);
        append_components(&mut builder, &self.components, values)?;
        builder.finish().map_err(|_| IrValidationError::InvalidKey {
            reason: "partition key exceeds its bound",
        })
    }

    /// Decodes and validates a complete logical partition key.
    pub fn decode_partition(
        &self,
        key: &PartitionKey,
    ) -> Result<Vec<CanonicalValue>, IrValidationError> {
        let KeyPurpose::Partition(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not a partition key schema",
            });
        };
        decode_complete_components(key.as_bytes(), &[0x50, 0x01], owner.get(), &self.components)
    }

    /// Encodes a complete logical conflict key.
    pub fn encode_conflict(
        &self,
        values: &[CanonicalValue],
    ) -> Result<ConflictKey, IrValidationError> {
        let KeyPurpose::Conflict(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not a conflict key schema",
            });
        };
        let mut builder = ConflictKeyBuilder::new(owner);
        append_components(&mut builder, &self.components, values)?;
        builder.finish().map_err(|_| IrValidationError::InvalidKey {
            reason: "conflict key exceeds its bound",
        })
    }

    /// Decodes and validates a complete logical conflict key.
    pub fn decode_conflict(
        &self,
        key: &ConflictKey,
    ) -> Result<Vec<CanonicalValue>, IrValidationError> {
        let KeyPurpose::Conflict(owner) = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not a conflict key schema",
            });
        };
        decode_complete_components(key.as_bytes(), &[0x43, 0x01], owner.get(), &self.components)
    }

    /// Encodes a complete local-index entry key.
    pub fn encode_index(
        &self,
        values: &[CanonicalValue],
        entity_key: EntityKey,
    ) -> Result<IndexEntryKey, IrValidationError> {
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        self.entity_key_schema
            .as_ref()
            .ok_or(IrValidationError::InvalidKey {
                reason: "missing entity key schema",
            })?
            .decode_entity(&entity_key)?;
        let mut builder = IndexEntryKeyBuilder::new(index_id);
        append_components(&mut builder, &self.components, values)?;
        builder
            .finish(entity_key)
            .map_err(|_| IrValidationError::InvalidKey {
                reason: "index entry key exceeds its bound",
            })
    }

    /// Decodes and validates a complete local-index entry key.
    pub fn decode_index(&self, key: &IndexEntryKey) -> Result<DecodedIndexKey, IrValidationError> {
        let (values, entity_key) = self.walk_index::<true>(key)?;
        Ok(DecodedIndexKey { values, entity_key })
    }

    /// Validates raw canonical index key bytes and nested entity key bytes in
    /// one pass, materializing only the index components where `retain_index[i]`
    /// is `true` and optionally decoding entity key components only when
    /// `decode_entity` is `true`.
    pub fn decode_index_bytes_selective(
        &self,
        raw_key: &[u8],
        retain_index: &[bool],
        decode_entity: bool,
    ) -> Result<(Vec<CanonicalValue>, Vec<CanonicalValue>), IrValidationError> {
        let mut index_values = Vec::new();
        let mut entity_values = Vec::new();
        self.decode_index_bytes_selective_into(
            raw_key,
            retain_index,
            decode_entity,
            &mut index_values,
            &mut entity_values,
        )?;
        Ok((index_values, entity_values))
    }

    /// Reusable-buffer variant of [`Self::decode_index_bytes_selective`].
    pub fn decode_index_bytes_selective_into(
        &self,
        raw_key: &[u8],
        retain_index: &[bool],
        decode_entity: bool,
        index_values: &mut Vec<CanonicalValue>,
        entity_values: &mut Vec<CanonicalValue>,
    ) -> Result<(), IrValidationError> {
        index_values.clear();
        entity_values.clear();
        if raw_key.len() > riffdb_types::MAX_KEY_BYTES {
            return Err(IrValidationError::InvalidKey {
                reason: "index key exceeds bound",
            });
        }
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        let mut cursor = KeyCursor::new(raw_key);
        cursor.expect_prefix(&[0x49, 0x01], index_id.get())?;
        let any_retained = retain_index.iter().any(|&flag| flag);
        if any_retained && index_values.capacity() < self.components.len() {
            index_values.reserve(self.components.len() - index_values.capacity());
        }
        for (idx, component) in self.components.iter().enumerate() {
            if retain_index.get(idx).copied().unwrap_or(false) {
                index_values.push(cursor.read_component::<true>(component)?);
            } else {
                let _ = cursor.read_component::<false>(component)?;
                if any_retained {
                    index_values.push(CanonicalValue::Null);
                }
            }
        }
        let length = cursor.read_u32()? as usize;
        let entity_bytes = cursor.read(length)?;
        if !cursor.is_empty() {
            return Err(IrValidationError::TrailingBytes);
        }
        let entity_schema =
            self.entity_key_schema
                .as_ref()
                .ok_or(IrValidationError::InvalidKey {
                    reason: "missing entity key schema",
                })?;
        if decode_entity {
            if entity_bytes.len() > riffdb_types::MAX_KEY_BYTES {
                return Err(IrValidationError::InvalidKey {
                    reason: "invalid nested entity key envelope",
                });
            }
            let KeyPurpose::Entity(owner) = entity_schema.purpose else {
                return Err(IrValidationError::InvalidKey {
                    reason: "not an entity key schema",
                });
            };
            let mut entity_cursor = KeyCursor::new(entity_bytes);
            entity_cursor.expect_prefix(&[0x45, 0x01], owner.get())?;
            if entity_values.capacity() < entity_schema.components.len() {
                entity_values.reserve(entity_schema.components.len() - entity_values.capacity());
            }
            for schema in &entity_schema.components {
                entity_values.push(entity_cursor.read_component::<true>(schema)?);
            }
            if !entity_cursor.is_empty() {
                return Err(IrValidationError::TrailingBytes);
            }
        } else {
            entity_schema.validate_entity_bytes(entity_bytes)?;
        }
        Ok(())
    }

    /// Returns `true` if any retained index component or (when `visit_entity`
    /// is `true`) any entity key component uses [`KeyComponentCodecV1::OrderedBytes`],
    /// which requires unescaping and therefore cannot be borrowed directly from
    /// raw key bytes.
    #[must_use]
    pub fn has_retained_ordered_bytes(&self, retain_index: &[bool], visit_entity: bool) -> bool {
        if self.components.iter().enumerate().any(|(idx, c)| {
            retain_index.get(idx).copied().unwrap_or(false)
                && c.codec == KeyComponentCodecV1::OrderedBytes
        }) {
            return true;
        }
        if visit_entity
            && let Some(entity_schema) = self.entity_key_schema.as_ref()
            && entity_schema
                .components
                .iter()
                .any(|c| c.codec == KeyComponentCodecV1::OrderedBytes)
        {
            return true;
        }
        false
    }

    /// Zero-allocation single-pass validator and selective borrowed visitor
    /// over raw index entry key bytes and nested entity key bytes.
    ///
    /// Performs every check [`Self::decode_index`] performs, borrowing UTF-8
    /// strings and length-prefixed bytes directly from `raw_key`. `visitor`
    /// receives `(is_entity_component, component_index, borrowed_value)`.
    /// Callers MUST ensure `!self.has_retained_ordered_bytes(retain_index, visit_entity)`.
    pub fn visit_index_bytes_selective<'a, E>(
        &self,
        raw_key: &'a [u8],
        retain_index: &[bool],
        visit_entity: bool,
        mut visitor: impl FnMut(
            bool,
            usize,
            riffdb_types::CanonicalBorrowedValueV1<'a>,
        ) -> Result<(), E>,
    ) -> Result<(), Result<IrValidationError, E>> {
        if raw_key.len() > riffdb_types::MAX_KEY_BYTES {
            return Err(Ok(IrValidationError::InvalidKey {
                reason: "index key exceeds bound",
            }));
        }
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(Ok(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            }));
        };
        let mut cursor = KeyCursor::new(raw_key);
        cursor
            .expect_prefix(&[0x49, 0x01], index_id.get())
            .map_err(Ok)?;
        for (idx, component) in self.components.iter().enumerate() {
            if retain_index.get(idx).copied().unwrap_or(false) {
                let value = cursor.borrow_component(component).map_err(Ok)?;
                visitor(false, idx, value).map_err(Err)?;
            } else {
                let _ = cursor.read_component::<false>(component).map_err(Ok)?;
            }
        }
        let length = cursor.read_u32().map_err(Ok)? as usize;
        let entity_bytes = cursor.read(length).map_err(Ok)?;
        if !cursor.is_empty() {
            return Err(Ok(IrValidationError::TrailingBytes));
        }
        let entity_schema =
            self.entity_key_schema
                .as_ref()
                .ok_or(Ok(IrValidationError::InvalidKey {
                    reason: "missing entity key schema",
                }))?;
        if visit_entity {
            if entity_bytes.len() > riffdb_types::MAX_KEY_BYTES {
                return Err(Ok(IrValidationError::InvalidKey {
                    reason: "invalid nested entity key envelope",
                }));
            }
            let KeyPurpose::Entity(owner) = entity_schema.purpose else {
                return Err(Ok(IrValidationError::InvalidKey {
                    reason: "not an entity key schema",
                }));
            };
            let mut entity_cursor = KeyCursor::new(entity_bytes);
            entity_cursor
                .expect_prefix(&[0x45, 0x01], owner.get())
                .map_err(Ok)?;
            for (idx, component) in entity_schema.components.iter().enumerate() {
                let value = entity_cursor.borrow_component(component).map_err(Ok)?;
                visitor(true, idx, value).map_err(Err)?;
            }
            if !entity_cursor.is_empty() {
                return Err(Ok(IrValidationError::TrailingBytes));
            }
        } else {
            entity_schema
                .validate_entity_bytes(entity_bytes)
                .map_err(Ok)?;
        }
        Ok(())
    }

    /// Validates a complete local-index entry key and returns only the owning
    /// entity key it carries.
    ///
    /// Every check [`Self::decode_index`] performs is performed here, in the
    /// same order, over the same cursor: index envelope, each leading component
    /// against its declared schema, the nested entity-key length, trailing
    /// bytes, the nested entity-key envelope, and that nested key's own
    /// components against the referenced entity schema. The single difference
    /// is that the leading component values are dropped instead of collected,
    /// for the index scan path that reads only the entity key. Callers that
    /// read the component values must use [`Self::decode_index`].
    pub fn decode_index_entity_key(
        &self,
        key: &IndexEntryKey,
    ) -> Result<EntityKey, IrValidationError> {
        self.walk_index::<false>(key)
            .map(|(_, entity_key)| entity_key)
    }

    /// The one index-key walk both public decoders run.
    ///
    /// `RETAIN` selects only what happens to each decoded component value: it
    /// is collected for the caller, or dropped. Every read, bound, and
    /// rejection is identical either way, and because `RETAIN` is a constant
    /// the discarding walk carries no branch for it.
    #[inline]
    fn walk_index<const RETAIN: bool>(
        &self,
        key: &IndexEntryKey,
    ) -> Result<(Vec<CanonicalValue>, EntityKey), IrValidationError> {
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        let mut cursor = KeyCursor::new(key.as_bytes());
        cursor.expect_prefix(&[0x49, 0x01], index_id.get())?;
        let mut values = if RETAIN {
            Vec::with_capacity(self.components.len())
        } else {
            Vec::new()
        };
        for component in &self.components {
            let value = cursor.read_component::<RETAIN>(component)?;
            if RETAIN {
                values.push(value);
            }
        }
        let length = cursor.read_u32()? as usize;
        let bytes = cursor.read(length)?.to_vec();
        if !cursor.is_empty() {
            return Err(IrValidationError::TrailingBytes);
        }
        let entity_key =
            EntityKey::from_bytes(bytes).map_err(|_| IrValidationError::InvalidKey {
                reason: "invalid nested entity key envelope",
            })?;
        let entity_schema =
            self.entity_key_schema
                .as_ref()
                .ok_or(IrValidationError::InvalidKey {
                    reason: "missing entity key schema",
                })?;
        entity_schema.validate_entity(&entity_key)?;
        Ok((values, entity_key))
    }

    /// Encodes a validated component-complete transient index scan prefix.
    pub fn encode_index_prefix(
        &self,
        values: &[CanonicalValue],
    ) -> Result<IndexScanPrefix, IrValidationError> {
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        if values.len() > self.components.len() {
            return Err(IrValidationError::InvalidKey {
                reason: "index prefix has too many components",
            });
        }
        let mut builder = IndexEntryKeyBuilder::new(index_id);
        append_components(&mut builder, &self.components[..values.len()], values)?;
        Ok(IndexScanPrefix {
            index_id,
            component_count: values.len(),
            bytes: builder.as_bytes().to_vec(),
        })
    }

    /// Encodes complete leading components followed by one ordered-byte prefix.
    pub fn encode_index_ordered_prefix(
        &self,
        leading_values: &[CanonicalValue],
        value_prefix: &[u8],
    ) -> Result<IndexScanPrefix, IrValidationError> {
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        let Some(component) = self.components.get(leading_values.len()) else {
            return Err(IrValidationError::InvalidKey {
                reason: "ordered prefix has no target component",
            });
        };
        if component.codec != KeyComponentCodecV1::OrderedBytes
            || value_prefix.len() > component.value_type.byte_bound().unwrap_or(0)
        {
            return Err(IrValidationError::InvalidKey {
                reason: "ordered prefix does not match its component",
            });
        }
        let mut builder = IndexEntryKeyBuilder::new(index_id);
        append_components(
            &mut builder,
            &self.components[..leading_values.len()],
            leading_values,
        )?;
        builder
            .push_ordered_bytes_prefix(value_prefix)
            .map_err(|_| IrValidationError::InvalidKey {
                reason: "ordered prefix exceeds its checked bound",
            })?;
        Ok(IndexScanPrefix {
            index_id,
            component_count: leading_values.len(),
            bytes: builder.as_bytes().to_vec(),
        })
    }

    /// Decodes and validates a component-complete transient index scan prefix.
    ///
    /// The prefix may stop after any complete leading component, including the
    /// six-byte whole-index envelope. Partial variable-width payloads and bytes
    /// following the schema's final component are rejected.
    pub fn decode_index_prefix(&self, bytes: &[u8]) -> Result<IndexScanPrefix, IrValidationError> {
        let KeyPurpose::Index { index_id, .. } = self.purpose else {
            return Err(IrValidationError::InvalidKey {
                reason: "not an index key schema",
            });
        };
        checked_len("index prefix", bytes.len(), MAX_KEY_BYTES)?;
        let mut cursor = KeyCursor::new(bytes);
        cursor.expect_prefix(&[0x49, 0x01], index_id.get())?;

        let mut values = Vec::new();
        while !cursor.is_empty() {
            let schema = self
                .components
                .get(values.len())
                .ok_or(IrValidationError::TrailingBytes)?;
            values.push(cursor.read_component::<true>(schema)?);
        }

        let canonical = self.encode_index_prefix(&values)?;
        if canonical.as_bytes() != bytes {
            return Err(IrValidationError::InvalidKey {
                reason: "index prefix is not canonical",
            });
        }
        Ok(canonical)
    }
}

/// A decoded complete local-index entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedIndexKey {
    values: Vec<CanonicalValue>,
    entity_key: EntityKey,
}

impl DecodedIndexKey {
    /// Ordered index component values.
    #[must_use]
    pub fn values(&self) -> &[CanonicalValue] {
        &self.values
    }

    /// Complete owning entity key.
    #[must_use]
    pub const fn entity_key(&self) -> &EntityKey {
        &self.entity_key
    }
}

/// A checked component-complete transient index scan prefix.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct IndexScanPrefix {
    index_id: IndexId,
    component_count: usize,
    bytes: Vec<u8>,
}

impl IndexScanPrefix {
    /// Stable index ID embedded in the prefix.
    #[must_use]
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Number of complete leading components.
    #[must_use]
    pub const fn component_count(&self) -> usize {
        self.component_count
    }

    /// Canonical transient prefix bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl fmt::Debug for IndexScanPrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IndexScanPrefix")
            .field("index_id", &self.index_id)
            .field("component_count", &self.component_count)
            .field("bytes", &"[REDACTED]")
            .finish()
    }
}

fn complete_key_maximum(
    components: &[KeyComponentSchema],
    nested_entity_maximum: Option<usize>,
) -> Result<usize, IrValidationError> {
    let mut total = 6usize;
    for component in components {
        total = total
            .checked_add(component.maximum_payload_bytes)
            .ok_or(IrValidationError::SizeOverflow { kind: "key schema" })?;
    }
    if let Some(maximum) = nested_entity_maximum {
        total = total
            .checked_add(4)
            .and_then(|value| value.checked_add(maximum))
            .ok_or(IrValidationError::SizeOverflow {
                kind: "index key schema",
            })?;
    }
    checked_len("maximum encoded key", total, MAX_KEY_BYTES)?;
    Ok(total)
}

fn authoritative_component_maximum(
    value_type: &ValueType,
    codec: KeyComponentCodecV1,
) -> Result<usize, IrValidationError> {
    if codec == KeyComponentCodecV1::OrderedBytes {
        let maximum = value_type
            .byte_bound()
            .filter(|_| value_type.tag() == ValueTypeTag::Bytes)
            .ok_or(IrValidationError::InvalidKey {
                reason: "ordered key component must be bounded bytes",
            })?;
        return maximum
            .checked_mul(2)
            .and_then(|value| value.checked_add(2))
            .ok_or(IrValidationError::SizeOverflow {
                kind: "ordered key component",
            });
    }
    let value = match value_type.tag() {
        ValueTypeTag::Bool => 1,
        ValueTypeTag::I64 | ValueTypeTag::U64 => 8,
        ValueTypeTag::Timestamp => 12,
        ValueTypeTag::Date | ValueTypeTag::Enum => 4,
        ValueTypeTag::Uuid => 16,
        ValueTypeTag::String | ValueTypeTag::Bytes => value_type
            .byte_bound()
            .and_then(|bound| bound.checked_add(4))
            .ok_or(IrValidationError::SizeOverflow {
                kind: "key component",
            })?,
        _ => {
            return Err(IrValidationError::InvalidKey {
                reason: "type is not a v1 authoritative key scalar",
            });
        }
    };
    Ok(value)
}

trait ComponentBuilder {
    fn push_value(
        &mut self,
        value: &CanonicalValue,
        codec: KeyComponentCodecV1,
    ) -> Result<(), IrValidationError>;
}

macro_rules! component_builder {
    ($builder:ty) => {
        impl ComponentBuilder for $builder {
            fn push_value(
                &mut self,
                value: &CanonicalValue,
                codec: KeyComponentCodecV1,
            ) -> Result<(), IrValidationError> {
                if codec == KeyComponentCodecV1::OrderedBytes {
                    let CanonicalValue::Bytes(value) = value else {
                        return Err(IrValidationError::InvalidKey {
                            reason: "ordered key component requires bytes",
                        });
                    };
                    return self
                        .push_ordered_bytes(value.as_bytes())
                        .map(|_| ())
                        .map_err(|_| IrValidationError::InvalidKey {
                            reason: "ordered key exceeds its checked bound",
                        });
                }
                let result = match value {
                    CanonicalValue::Bool(value) => self.push_bool(*value).map(|_| ()),
                    CanonicalValue::I64(value) => self.push_i64(*value).map(|_| ()),
                    CanonicalValue::U64(value) => self.push_u64(*value).map(|_| ()),
                    CanonicalValue::String(value) => self.push_str(value.as_str()).map(|_| ()),
                    CanonicalValue::Bytes(value) => self.push_bytes(value.as_bytes()).map(|_| ()),
                    CanonicalValue::Timestamp(value) => self.push_timestamp(*value).map(|_| ()),
                    CanonicalValue::Date(value) => self.push_date(*value).map(|_| ()),
                    CanonicalValue::Uuid(value) => self.push_uuid(value).map(|_| ()),
                    CanonicalValue::Enum { variant_id, .. } => {
                        self.push_enum_variant(*variant_id).map(|_| ())
                    }
                    _ => {
                        return Err(IrValidationError::InvalidKey {
                            reason: "value is not a v1 authoritative key scalar",
                        });
                    }
                };
                result.map_err(|_| IrValidationError::InvalidKey {
                    reason: "key exceeds its checked bound",
                })
            }
        }
    };
}

component_builder!(EntityKeyBuilder);
component_builder!(PartitionKeyBuilder);
component_builder!(ConflictKeyBuilder);
component_builder!(IndexEntryKeyBuilder);

fn append_components<B: ComponentBuilder>(
    builder: &mut B,
    schemas: &[KeyComponentSchema],
    values: &[CanonicalValue],
) -> Result<(), IrValidationError> {
    if values.len() != schemas.len() {
        return Err(IrValidationError::InvalidKey {
            reason: "wrong key component count",
        });
    }
    for (schema, value) in schemas.iter().zip(values) {
        validate_key_value(schema, value)?;
        builder.push_value(value, schema.codec)?;
    }
    Ok(())
}

fn validate_key_value(
    schema: &KeyComponentSchema,
    value: &CanonicalValue,
) -> Result<(), IrValidationError> {
    schema.value_type.validate_value(value)?;
    if let CanonicalValue::Enum { variant_id, .. } = value
        && schema.enum_variants.binary_search(variant_id).is_err()
    {
        return Err(IrValidationError::InvalidKey {
            reason: "enum key component has an undeclared variant",
        });
    }
    Ok(())
}

fn decode_complete_components(
    bytes: &[u8],
    prefix: &[u8; 2],
    owner: u32,
    schemas: &[KeyComponentSchema],
) -> Result<Vec<CanonicalValue>, IrValidationError> {
    complete_components::<true>(bytes, prefix, owner, schemas)
}

/// The one complete-key walk, over which `RETAIN` selects only whether each
/// decoded component value is collected or dropped. Reads, bounds, and
/// rejections are identical either way.
#[inline]
fn complete_components<const RETAIN: bool>(
    bytes: &[u8],
    prefix: &[u8; 2],
    owner: u32,
    schemas: &[KeyComponentSchema],
) -> Result<Vec<CanonicalValue>, IrValidationError> {
    let mut cursor = KeyCursor::new(bytes);
    cursor.expect_prefix(prefix, owner)?;
    let mut result = if RETAIN {
        Vec::with_capacity(schemas.len())
    } else {
        Vec::new()
    };
    for schema in schemas {
        let value = cursor.read_component::<RETAIN>(schema)?;
        if RETAIN {
            result.push(value);
        }
    }
    if !cursor.is_empty() {
        return Err(IrValidationError::TrailingBytes);
    }
    Ok(result)
}

struct KeyCursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> KeyCursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn expect_prefix(&mut self, prefix: &[u8; 2], owner: u32) -> Result<(), IrValidationError> {
        if self.read(2)? != prefix || self.read_u32()? != owner {
            return Err(IrValidationError::InvalidKey {
                reason: "key envelope mismatch",
            });
        }
        Ok(())
    }

    fn read_component<const RETAIN: bool>(
        &mut self,
        schema: &KeyComponentSchema,
    ) -> Result<CanonicalValue, IrValidationError> {
        if schema.codec == KeyComponentCodecV1::OrderedBytes {
            if !RETAIN {
                let len = self.validate_ordered_bytes()?;
                if len > riffdb_types::MAX_BYTES_VALUE_BYTES {
                    return Err(IrValidationError::InvalidKey {
                        reason: "oversized ordered bytes key",
                    });
                }
                if schema.value_type.tag() != ValueTypeTag::Bytes
                    || schema.value_type.byte_bound().is_none_or(|max| len > max)
                {
                    return Err(IrValidationError::TypeMismatch {
                        context: "canonical value",
                    });
                }
                return Ok(CanonicalValue::Null);
            }
            let value =
                CanonicalValue::Bytes(CanonicalBytes::new(self.read_ordered_bytes()?).map_err(
                    |_| IrValidationError::InvalidKey {
                        reason: "oversized ordered bytes key",
                    },
                )?);
            validate_key_value(schema, &value)?;
            return Ok(value);
        }
        let value = match schema.value_type.tag() {
            ValueTypeTag::Bool => match self.read(1)?[0] {
                0 => CanonicalValue::Bool(false),
                1 => CanonicalValue::Bool(true),
                _ => {
                    return Err(IrValidationError::InvalidKey {
                        reason: "invalid Boolean key",
                    });
                }
            },
            ValueTypeTag::I64 => {
                let mut bytes: [u8; 8] = self.read_array()?;
                bytes[0] ^= 0x80;
                CanonicalValue::I64(i64::from_be_bytes(bytes))
            }
            ValueTypeTag::U64 => CanonicalValue::U64(u64::from_be_bytes(self.read_array()?)),
            ValueTypeTag::Timestamp => {
                let mut seconds: [u8; 8] = self.read_array()?;
                seconds[0] ^= 0x80;
                let nanos = u32::from_be_bytes(self.read_array()?);
                CanonicalValue::Timestamp(
                    Timestamp::new(i64::from_be_bytes(seconds), nanos).map_err(|_| {
                        IrValidationError::InvalidKey {
                            reason: "invalid timestamp key",
                        }
                    })?,
                )
            }
            ValueTypeTag::Date => {
                let mut bytes: [u8; 4] = self.read_array()?;
                bytes[0] ^= 0x80;
                CanonicalValue::Date(Date::new(i32::from_be_bytes(bytes)))
            }
            ValueTypeTag::Uuid => CanonicalValue::Uuid(self.read_array()?),
            ValueTypeTag::Enum => CanonicalValue::Enum {
                type_id: schema
                    .value_type
                    .enum_type_id()
                    .ok_or(IrValidationError::InvalidKey {
                        reason: "missing enum type",
                    })?,
                variant_id: EnumVariantId::new(u32::from_be_bytes(self.read_array()?)).ok_or(
                    IrValidationError::InvalidKey {
                        reason: "zero enum variant",
                    },
                )?,
            },
            ValueTypeTag::String => {
                let length = self.read_u32()? as usize;
                let bytes = self.read(length)?;
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| IrValidationError::InvalidText { kind: "key" })?;
                if !RETAIN {
                    if length > riffdb_types::MAX_STRING_BYTES {
                        return Err(IrValidationError::InvalidKey {
                            reason: "oversized string key",
                        });
                    }
                    if schema
                        .value_type
                        .byte_bound()
                        .is_none_or(|max| length > max)
                    {
                        return Err(IrValidationError::TypeMismatch {
                            context: "canonical value",
                        });
                    }
                    return Ok(CanonicalValue::Null);
                }
                CanonicalValue::String(CanonicalString::new(text.to_owned()).map_err(|_| {
                    IrValidationError::InvalidKey {
                        reason: "oversized string key",
                    }
                })?)
            }
            ValueTypeTag::Bytes => {
                let length = self.read_u32()? as usize;
                let bytes = self.read(length)?;
                if !RETAIN {
                    if length > riffdb_types::MAX_BYTES_VALUE_BYTES {
                        return Err(IrValidationError::InvalidKey {
                            reason: "oversized bytes key",
                        });
                    }
                    if schema
                        .value_type
                        .byte_bound()
                        .is_none_or(|max| length > max)
                    {
                        return Err(IrValidationError::TypeMismatch {
                            context: "canonical value",
                        });
                    }
                    return Ok(CanonicalValue::Null);
                }
                CanonicalValue::Bytes(CanonicalBytes::new(bytes.to_vec()).map_err(|_| {
                    IrValidationError::InvalidKey {
                        reason: "oversized bytes key",
                    }
                })?)
            }
            _ => {
                return Err(IrValidationError::InvalidKey {
                    reason: "invalid authoritative key component type",
                });
            }
        };
        validate_key_value(schema, &value)?;
        Ok(value)
    }

    fn borrow_component(
        &mut self,
        schema: &KeyComponentSchema,
    ) -> Result<riffdb_types::CanonicalBorrowedValueV1<'a>, IrValidationError> {
        use riffdb_types::CanonicalBorrowedValueV1 as Borrowed;
        if schema.codec == KeyComponentCodecV1::OrderedBytes {
            return Err(IrValidationError::InvalidKey {
                reason: "ordered-bytes component cannot be borrowed directly",
            });
        }
        match schema.value_type.tag() {
            ValueTypeTag::Bool => match self.read(1)?[0] {
                0 => Ok(Borrowed::Bool(false)),
                1 => Ok(Borrowed::Bool(true)),
                _ => Err(IrValidationError::InvalidKey {
                    reason: "invalid Boolean key",
                }),
            },
            ValueTypeTag::I64 => {
                let mut bytes: [u8; 8] = self.read_array()?;
                bytes[0] ^= 0x80;
                Ok(Borrowed::I64(i64::from_be_bytes(bytes)))
            }
            ValueTypeTag::U64 => Ok(Borrowed::U64(u64::from_be_bytes(self.read_array()?))),
            ValueTypeTag::Timestamp => {
                let mut seconds: [u8; 8] = self.read_array()?;
                seconds[0] ^= 0x80;
                let nanos = u32::from_be_bytes(self.read_array()?);
                let ts = Timestamp::new(i64::from_be_bytes(seconds), nanos).map_err(|_| {
                    IrValidationError::InvalidKey {
                        reason: "invalid timestamp key",
                    }
                })?;
                Ok(Borrowed::Timestamp(ts))
            }
            ValueTypeTag::Date => {
                let mut bytes: [u8; 4] = self.read_array()?;
                bytes[0] ^= 0x80;
                Ok(Borrowed::Date(Date::new(i32::from_be_bytes(bytes))))
            }
            ValueTypeTag::Uuid => Ok(Borrowed::Uuid(self.read_array()?)),
            ValueTypeTag::Enum => {
                let type_id =
                    schema
                        .value_type
                        .enum_type_id()
                        .ok_or(IrValidationError::InvalidKey {
                            reason: "missing enum type",
                        })?;
                let variant_id = EnumVariantId::new(u32::from_be_bytes(self.read_array()?)).ok_or(
                    IrValidationError::InvalidKey {
                        reason: "zero enum variant",
                    },
                )?;
                if schema.enum_variants.binary_search(&variant_id).is_err() {
                    return Err(IrValidationError::InvalidKey {
                        reason: "enum key component has an undeclared variant",
                    });
                }
                Ok(Borrowed::Enum(type_id, variant_id))
            }
            ValueTypeTag::String => {
                let length = self.read_u32()? as usize;
                let bytes = self.read(length)?;
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| IrValidationError::InvalidText { kind: "key" })?;
                if length > riffdb_types::MAX_STRING_BYTES {
                    return Err(IrValidationError::InvalidKey {
                        reason: "oversized string key",
                    });
                }
                if schema
                    .value_type
                    .byte_bound()
                    .is_none_or(|max| length > max)
                {
                    return Err(IrValidationError::TypeMismatch {
                        context: "canonical value",
                    });
                }
                Ok(Borrowed::String(text))
            }
            ValueTypeTag::Bytes => {
                let length = self.read_u32()? as usize;
                let bytes = self.read(length)?;
                if length > riffdb_types::MAX_BYTES_VALUE_BYTES {
                    return Err(IrValidationError::InvalidKey {
                        reason: "oversized bytes key",
                    });
                }
                if schema
                    .value_type
                    .byte_bound()
                    .is_none_or(|max| length > max)
                {
                    return Err(IrValidationError::TypeMismatch {
                        context: "canonical value",
                    });
                }
                Ok(Borrowed::Bytes(bytes))
            }
            _ => Err(IrValidationError::InvalidKey {
                reason: "invalid authoritative key component type",
            }),
        }
    }

    fn read_u32(&mut self) -> Result<u32, IrValidationError> {
        Ok(u32::from_be_bytes(self.read_array()?))
    }

    fn validate_ordered_bytes(&mut self) -> Result<usize, IrValidationError> {
        let mut count = 0usize;
        loop {
            let byte = self.read(1)?[0];
            if byte != 0 {
                count += 1;
                continue;
            }
            match self.read(1)?[0] {
                0 => return Ok(count),
                0xff => count += 1,
                _ => {
                    return Err(IrValidationError::InvalidKey {
                        reason: "invalid ordered-byte escape",
                    });
                }
            }
        }
    }

    fn read_ordered_bytes(&mut self) -> Result<Vec<u8>, IrValidationError> {
        let mut output = Vec::new();
        loop {
            let byte = self.read(1)?[0];
            if byte != 0 {
                output.push(byte);
                continue;
            }
            match self.read(1)?[0] {
                0 => return Ok(output),
                0xff => output.push(0),
                _ => {
                    return Err(IrValidationError::InvalidKey {
                        reason: "invalid ordered-byte escape",
                    });
                }
            }
        }
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], IrValidationError> {
        self.read(N)?
            .try_into()
            .map_err(|_| IrValidationError::UnexpectedEnd)
    }

    fn read(&mut self, length: usize) -> Result<&'a [u8], IrValidationError> {
        let end = self
            .position
            .checked_add(length)
            .ok_or(IrValidationError::UnexpectedEnd)?;
        let result = self
            .bytes
            .get(self.position..end)
            .ok_or(IrValidationError::UnexpectedEnd)?;
        self.position = end;
        Ok(result)
    }

    fn is_empty(&self) -> bool {
        self.position == self.bytes.len()
    }
}

// Exhaustive non-durable ownership inventories for exact-provider admission.
riffdb_types::inspect_owned_capacity_struct_v1!(KeySchema {
    owned: [components, entity_key_schema],
    inline: [purpose, maximum_encoded_bytes]
});

riffdb_types::inspect_owned_capacity_copy_v1!(KeyPurpose);

riffdb_types::inspect_owned_capacity_struct_v1!(KeyComponentSchema {
    owned: [value_type, enum_variants],
    inline: [codec, maximum_payload_bytes]
});

riffdb_types::inspect_owned_capacity_copy_v1!(KeyComponentCodecV1);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_keys_round_trip_and_preserve_signed_order() {
        let schema = KeySchema::new(
            KeyPurpose::Entity(EntityTypeId::first()),
            vec![KeyComponentSchema::new(ValueType::i64(), vec![]).expect("component")],
        )
        .expect("schema");
        let negative = schema
            .encode_entity(&[CanonicalValue::I64(-1)])
            .expect("key");
        let positive = schema
            .encode_entity(&[CanonicalValue::I64(1)])
            .expect("key");
        assert!(negative.as_bytes() < positive.as_bytes());
        assert_eq!(
            schema.decode_entity(&negative).expect("decode"),
            vec![CanonicalValue::I64(-1)]
        );
    }

    #[test]
    fn rejects_schema_whose_declared_maximum_is_too_large() {
        let component = KeyComponentSchema::new(ValueType::string(4_091).expect("type"), vec![])
            .expect("component");
        assert!(
            KeySchema::new(KeyPurpose::Entity(EntityTypeId::first()), vec![component]).is_err()
        );
    }

    #[test]
    fn index_prefix_ends_only_after_complete_components() {
        let entity = KeySchema::new(
            KeyPurpose::Entity(EntityTypeId::first()),
            vec![KeyComponentSchema::new(ValueType::u64(), vec![]).expect("component")],
        )
        .expect("entity");
        let index = KeySchema::index(
            IndexId::first(),
            EntityTypeId::first(),
            vec![
                KeyComponentSchema::new(ValueType::string(8).expect("type"), vec![])
                    .expect("component"),
            ],
            entity,
        )
        .expect("index");
        let prefix = index
            .encode_index_prefix(&[CanonicalValue::string("abc").expect("value")])
            .expect("prefix");
        assert_eq!(prefix.component_count(), 1);
        assert_eq!(&prefix.as_bytes()[..6], &[0x49, 0x01, 0, 0, 0, 1]);
        assert_eq!(
            index
                .decode_index_prefix(prefix.as_bytes())
                .expect("decode complete prefix"),
            prefix
        );
        assert_eq!(
            index
                .decode_index_prefix(&prefix.as_bytes()[..6])
                .expect("decode whole-index prefix")
                .component_count(),
            0
        );
        assert!(
            index
                .decode_index_prefix(&prefix.as_bytes()[..prefix.as_bytes().len() - 1])
                .is_err()
        );

        let mut trailing = prefix.as_bytes().to_vec();
        trailing.push(0);
        assert!(index.decode_index_prefix(&trailing).is_err());

        let mut wrong_owner = prefix.as_bytes().to_vec();
        wrong_owner[5] = 2;
        assert!(index.decode_index_prefix(&wrong_owner).is_err());
    }

    #[test]
    fn ordered_byte_components_preserve_prefix_ranges_and_round_trip_zeroes() {
        let entity = KeySchema::new(
            KeyPurpose::Entity(EntityTypeId::first()),
            vec![KeyComponentSchema::new(ValueType::u64(), vec![]).expect("component")],
        )
        .expect("entity");
        let index = KeySchema::index(
            IndexId::first(),
            EntityTypeId::first(),
            vec![
                KeyComponentSchema::new(ValueType::uuid(), vec![]).expect("partition"),
                KeyComponentSchema::ordered_bytes(32).expect("ordered text"),
            ],
            entity.clone(),
        )
        .expect("index");
        let organization = CanonicalValue::Uuid([7; 16]);
        let text = CanonicalValue::bytes(b"a\0bc".to_vec()).expect("text bytes");
        let entity_key = entity
            .encode_entity(&[CanonicalValue::U64(9)])
            .expect("entity key");
        let key = index
            .encode_index(&[organization.clone(), text.clone()], entity_key)
            .expect("index key");
        assert_eq!(
            index.decode_index(&key).expect("decode").values(),
            &[organization.clone(), text]
        );
        let prefix = index
            .encode_index_ordered_prefix(&[organization], b"a\0")
            .expect("ordered prefix");
        assert!(key.as_bytes().starts_with(prefix.as_bytes()));
        assert_eq!(index.codec_version(), KEY_CODEC_VERSION_V2);
    }

    /// The value-free index walk accepts and rejects exactly what the
    /// value-collecting one does, byte string for byte string.
    #[test]
    fn index_entity_key_walk_matches_full_decode_on_every_mutation() {
        let entity = KeySchema::new(
            KeyPurpose::Entity(EntityTypeId::first()),
            vec![
                KeyComponentSchema::new(ValueType::uuid(), vec![]).expect("component"),
                KeyComponentSchema::new(ValueType::u64(), vec![]).expect("component"),
            ],
        )
        .expect("entity");
        let index = KeySchema::index(
            IndexId::first(),
            EntityTypeId::first(),
            vec![
                KeyComponentSchema::new(ValueType::uuid(), vec![]).expect("partition"),
                KeyComponentSchema::new(ValueType::string(16).expect("type"), vec![])
                    .expect("text"),
            ],
            entity.clone(),
        )
        .expect("index");
        let entity_key = entity
            .encode_entity(&[CanonicalValue::Uuid([3; 16]), CanonicalValue::U64(11)])
            .expect("entity key");
        let key = index
            .encode_index(
                &[
                    CanonicalValue::Uuid([7; 16]),
                    CanonicalValue::string("abc").expect("value"),
                ],
                entity_key.clone(),
            )
            .expect("index key");

        assert_eq!(
            index
                .decode_index_entity_key(&key)
                .expect("value-free walk"),
            entity_key,
            "value-free walk must return the same entity key"
        );
        assert_eq!(
            index.decode_index(&key).expect("full decode").entity_key(),
            &entity_key
        );

        // Every single-byte mutation, plus truncation and extension, must be
        // classified identically by both walks. A weakened walk shows up as an
        // accept where the full decode rejects.
        let mut cases: Vec<Vec<u8>> = Vec::new();
        for position in 0..key.as_bytes().len() {
            let mut mutated = key.as_bytes().to_vec();
            mutated[position] = mutated[position].wrapping_add(1);
            cases.push(mutated);
            let mut truncated = key.as_bytes().to_vec();
            truncated.truncate(position);
            cases.push(truncated);
        }
        let mut extended = key.as_bytes().to_vec();
        extended.push(0);
        cases.push(extended);
        let mut disagreements = 0usize;
        let mut rejections = 0usize;
        for case in cases {
            let Ok(candidate) = IndexEntryKey::from_bytes(case.clone()) else {
                continue;
            };
            let full = index.decode_index(&candidate);
            let walk = index.decode_index_entity_key(&candidate);
            if full.is_err() {
                rejections += 1;
            }
            if full.is_ok() != walk.is_ok() {
                disagreements += 1;
            }
            if let (Ok(full), Ok(walk)) = (full, walk) {
                assert_eq!(
                    full.entity_key(),
                    &walk,
                    "entity keys diverged for {case:?}"
                );
            }
        }
        assert_eq!(
            disagreements, 0,
            "value-free walk classified a key differently"
        );
        assert!(
            rejections > 0,
            "mutation matrix produced no rejections; the comparison proves nothing"
        );
    }
}
