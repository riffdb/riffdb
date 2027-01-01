//! Borrowed canonical decode sizing; no decoded collection is constructed.
// req: OQ-040

use super::*;
use crate::OwnedCapacityInspectionErrorV1;
use crate::owned_capacity::allocation_upper_bound;
use std::mem::{align_of, size_of};

/// Complete borrowed sizing result; not a decoded or authenticated value.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalDecodeCapacityBoundV1 {
    heap_bytes: u64,
}
impl CanonicalDecodeCapacityBoundV1 {
    /// Conservative decoded heap capacity. The containing root, transport
    /// buffers, verification copies, and derived indexes require separate admission.
    pub const fn owned_heap_bytes(&self) -> u64 {
        self.heap_bytes
    }
}

/// Compute decoded heap admission without allocating decoded data or a census.
/// The normal semantic decoder remains required before using the value.
#[doc(hidden)]
pub fn inspect_canonical_decode_capacity_v1(
    input: &[u8],
) -> Result<CanonicalDecodeCapacityBoundV1, OwnedCapacityInspectionErrorV1> {
    if input.len() > MAX_CANONICAL_DOCUMENT_BYTES {
        return Err(OwnedCapacityInspectionErrorV1);
    }
    let mut decoder = Decoder { input, position: 0 };
    let mut heap_bytes = 0;
    inspect_value(&mut decoder, 0, &mut heap_bytes).map_err(|_| OwnedCapacityInspectionErrorV1)?;
    if decoder.position != input.len() {
        return Err(OwnedCapacityInspectionErrorV1);
    }
    Ok(CanonicalDecodeCapacityBoundV1 { heap_bytes })
}

/// Verifies an exact canonical record without constructing any field values.
#[doc(hidden)]
pub fn validate_canonical_record_encoding_v1(input: &[u8]) -> Result<(), CanonicalCodecError> {
    if input.get(1) != Some(&TAG_RECORD) {
        return Err(CanonicalCodecError::UnknownTag {
            tag: input.get(1).copied().unwrap_or(TAG_NULL),
        });
    }
    let mut decoder = bounded_decoder(input)?;
    inspect_value(&mut decoder, 0, &mut 0)?;
    finish_record_decode(&decoder)
}

/// Verifies the complete encoding and materializes only the requested fields.
/// Field IDs must be sorted. Absent fields remain absent.
#[doc(hidden)]
pub fn decode_canonical_record_projection_v1(
    input: &[u8],
    requested: &[FieldId],
) -> Result<CanonicalRecord, CanonicalCodecError> {
    let mut decoder = bounded_decoder(input)?;
    let count = read_record_header(&mut decoder)?;
    let mut fields = Vec::with_capacity(count.min(requested.len()));
    let mut previous = None;
    let mut ignored_heap = 0;
    for _ in 0..count {
        let id = read_record_field_id(&mut decoder, &mut previous)?;
        if requested.binary_search(&id).is_ok() {
            fields.push((id, decoder.decode_value(1)?));
        } else {
            inspect_value(&mut decoder, 1, &mut ignored_heap)?;
        }
    }
    finish_record_decode(&decoder)?;
    Ok(CanonicalRecord::from_canonical_fields(fields))
}

/// Bounds the owned allocation of a sorted field projection before decoding it.
#[doc(hidden)]
pub fn inspect_canonical_projection_capacity_v1(
    input: &[u8],
    requested: &[FieldId],
) -> Result<u64, CanonicalCodecError> {
    let mut decoder = bounded_decoder(input)?;
    let count = read_record_header(&mut decoder)?;
    let mut heap_bytes = 0;
    let mut ignored_heap = 0;
    let mut previous = None;
    charge::<(FieldId, CanonicalValue)>(count.min(requested.len()), &mut heap_bytes)?;
    for _ in 0..count {
        let id = read_record_field_id(&mut decoder, &mut previous)?;
        let bytes = if requested.binary_search(&id).is_ok() {
            &mut heap_bytes
        } else {
            &mut ignored_heap
        };
        inspect_value(&mut decoder, 1, bytes)?;
    }
    finish_record_decode(&decoder)?;
    Ok(heap_bytes)
}

fn bounded_decoder(input: &[u8]) -> Result<Decoder<'_>, CanonicalCodecError> {
    if input.len() > MAX_CANONICAL_DOCUMENT_BYTES {
        return Err(CanonicalCodecError::DocumentTooLarge {
            actual: input.len(),
            maximum: MAX_CANONICAL_DOCUMENT_BYTES,
        });
    }
    Ok(Decoder { input, position: 0 })
}

fn finish_record_decode(decoder: &Decoder<'_>) -> Result<(), CanonicalCodecError> {
    let count = decoder.input.len() - decoder.position;
    if count != 0 {
        return Err(CanonicalCodecError::TrailingBytes { count });
    }
    Ok(())
}

/// A borrowed canonical value whose complete encoding has been checked.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct CanonicalEncodedValueV1<'a>(&'a [u8]);

/// The parts of a canonical value needed for static schema validation.
#[doc(hidden)]
pub enum CanonicalValueShapeV1<'a> {
    /// Canonical null.
    Null,
    /// Boolean.
    Bool,
    /// Signed integer.
    I64,
    /// Unsigned integer.
    U64,
    /// Decimal with its exact specification.
    Decimal(DecimalSpec),
    /// Money with currency and amount specification.
    Money(CurrencyCode, DecimalSpec),
    /// UTF-8 byte length.
    String(usize),
    /// Opaque byte length.
    Bytes(usize),
    /// Timestamp.
    Timestamp,
    /// Calendar date.
    Date,
    /// UUID.
    Uuid,
    /// Enum type and variant.
    Enum(EnumTypeId, EnumVariantId),
    /// Borrowed list elements.
    List(CanonicalEncodedListV1<'a>),
    /// Record.
    Record,
    /// Vector dimension.
    Vector(u32),
}

/// The checked, borrowed elements of one canonical list.
#[doc(hidden)]
pub struct CanonicalEncodedListV1<'a> {
    decoder: Decoder<'a>,
    remaining: usize,
}

impl<'a> Iterator for CanonicalEncodedListV1<'a> {
    type Item = Result<CanonicalEncodedValueV1<'a>, CanonicalCodecError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.remaining = self.remaining.checked_sub(1)?;
        Some(borrow_value(&mut self.decoder, 0))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for CanonicalEncodedListV1<'_> {}

impl<'a> CanonicalEncodedValueV1<'a> {
    /// Checks whether a decoded value has these exact canonical bytes.
    pub fn matches_value(self, value: &CanonicalValue) -> Result<bool, CanonicalCodecError> {
        Ok(crate::encode_canonical_value(value)? == self.0)
    }

    /// Returns only the metadata needed to check this value against its schema.
    pub fn shape(self) -> Result<CanonicalValueShapeV1<'a>, CanonicalCodecError> {
        use CanonicalValueShapeV1 as Shape;
        let mut decoder = Decoder {
            input: self.0,
            position: 1,
        };
        Ok(match decoder.read_u8()? {
            TAG_NULL => Shape::Null,
            TAG_BOOL => Shape::Bool,
            TAG_I64 => Shape::I64,
            TAG_U64 => Shape::U64,
            TAG_DECIMAL => Shape::Decimal(decoder.decode_decimal()?.spec()),
            TAG_MONEY => {
                let bytes = decoder.read_array::<3>()?;
                let text = std::str::from_utf8(&bytes)
                    .map_err(|_| CanonicalCodecError::InvalidCurrency)?;
                let currency =
                    CurrencyCode::new(text).map_err(|_| CanonicalCodecError::InvalidCurrency)?;
                Shape::Money(currency, decoder.decode_decimal()?.spec())
            }
            TAG_STRING => Shape::String(decoder.decode_bounded_bytes(BoundedKind::String)?.len()),
            TAG_BYTES => Shape::Bytes(decoder.decode_bounded_bytes(BoundedKind::Bytes)?.len()),
            TAG_TIMESTAMP => Shape::Timestamp,
            TAG_DATE => Shape::Date,
            TAG_UUID => Shape::Uuid,
            TAG_ENUM => {
                let id = EnumTypeId::new(u32::from_be_bytes(decoder.read_array()?))
                    .ok_or(CanonicalCodecError::ZeroEnumTypeId)?;
                let variant = EnumVariantId::new(u32::from_be_bytes(decoder.read_array()?))
                    .ok_or(CanonicalCodecError::ZeroEnumVariantId)?;
                Shape::Enum(id, variant)
            }
            TAG_LIST => Shape::List(CanonicalEncodedListV1 {
                remaining: decoder.read_collection_count(CollectionKind::List)?,
                decoder,
            }),
            TAG_RECORD => Shape::Record,
            TAG_VECTOR => Shape::Vector(u32::from_be_bytes(decoder.read_array()?)),
            tag => return Err(CanonicalCodecError::UnknownTag { tag }),
        })
    }
}

/// Borrows each field's checked framing without materializing any field values.
#[doc(hidden)]
pub fn borrow_canonical_record_fields_v1(
    input: &[u8],
) -> Result<Vec<(FieldId, CanonicalEncodedValueV1<'_>)>, CanonicalCodecError> {
    let mut decoder = bounded_decoder(input)?;
    let count = read_record_header(&mut decoder)?;
    let mut fields = Vec::with_capacity(count);
    let mut previous = None;
    for _ in 0..count {
        let id = read_record_field_id(&mut decoder, &mut previous)?;
        fields.push((id, borrow_value(&mut decoder, 1)?));
    }
    finish_record_decode(&decoder)?;
    Ok(fields)
}

/// Zero-allocation borrowed canonical value produced during a single-pass
/// validated record walk.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum CanonicalBorrowedValueV1<'a> {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    Decimal(Decimal),
    Money(Money),
    String(&'a str),
    Bytes(&'a [u8]),
    Timestamp(Timestamp),
    Date(Date),
    Uuid([u8; 16]),
    Enum(EnumTypeId, EnumVariantId),
    Complex(CanonicalEncodedValueV1<'a>),
}

impl<'a> CanonicalBorrowedValueV1<'a> {
    /// Materializes an owned [`CanonicalValue`] only when needed by the caller.
    pub fn into_owned(self) -> Result<CanonicalValue, CanonicalCodecError> {
        Ok(match self {
            Self::Null => CanonicalValue::Null,
            Self::Bool(v) => CanonicalValue::Bool(v),
            Self::I64(v) => CanonicalValue::I64(v),
            Self::U64(v) => CanonicalValue::U64(v),
            Self::Decimal(v) => CanonicalValue::Decimal(v),
            Self::Money(v) => CanonicalValue::Money(v),
            Self::String(s) => CanonicalValue::String(CanonicalString::new(s).map_err(|_| {
                CanonicalCodecError::StringTooLarge {
                    actual: s.len(),
                    maximum: MAX_STRING_BYTES,
                }
            })?),
            Self::Bytes(b) => {
                CanonicalValue::Bytes(CanonicalBytes::new(b.to_vec()).map_err(|_| {
                    CanonicalCodecError::BytesTooLarge {
                        actual: b.len(),
                        maximum: MAX_BYTES_VALUE_BYTES,
                    }
                })?)
            }
            Self::Timestamp(v) => CanonicalValue::Timestamp(v),
            Self::Date(v) => CanonicalValue::Date(v),
            Self::Uuid(v) => CanonicalValue::Uuid(v),
            Self::Enum(type_id, variant_id) => CanonicalValue::Enum {
                type_id,
                variant_id,
            },
            Self::Complex(encoded) => decode_canonical_value(encoded.0)?,
        })
    }

    /// Exact canonical encoded byte length of this borrowed value without
    /// allocating an owned [`CanonicalValue`].
    pub fn encoded_len(&self) -> Result<usize, CanonicalCodecError> {
        let len = match self {
            Self::Null => 2,
            Self::Bool(_) => 3,
            Self::I64(_) | Self::U64(_) => 10,
            Self::Decimal(_) => 20,
            Self::Money(_) => 23,
            Self::String(s) => {
                if s.len() > MAX_STRING_BYTES {
                    return Err(CanonicalCodecError::StringTooLarge {
                        actual: s.len(),
                        maximum: MAX_STRING_BYTES,
                    });
                }
                6 + s.len()
            }
            Self::Bytes(b) => {
                if b.len() > MAX_BYTES_VALUE_BYTES {
                    return Err(CanonicalCodecError::BytesTooLarge {
                        actual: b.len(),
                        maximum: MAX_BYTES_VALUE_BYTES,
                    });
                }
                6 + b.len()
            }
            Self::Timestamp(_) => 14,
            Self::Date(_) => 6,
            Self::Uuid(_) => 18,
            Self::Enum(_, _) => 10,
            Self::Complex(encoded) => encoded.0.len(),
        };
        if len > MAX_CANONICAL_DOCUMENT_BYTES {
            return Err(CanonicalCodecError::DocumentTooLarge {
                actual: len,
                maximum: MAX_CANONICAL_DOCUMENT_BYTES,
            });
        }
        Ok(len)
    }

    /// Appends the exact canonical v1 encoding of this borrowed value into
    /// `output` without allocating a [`CanonicalValue`].
    pub fn encode_into(&self, output: &mut Vec<u8>) -> Result<(), CanonicalCodecError> {
        let len = self.encoded_len()?;
        output.reserve(len);
        match *self {
            Self::Null => output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_NULL]),
            Self::Bool(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_BOOL, u8::from(v)])
            }
            Self::I64(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_I64]);
                output.extend_from_slice(&v.to_be_bytes());
            }
            Self::U64(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_U64]);
                output.extend_from_slice(&v.to_be_bytes());
            }
            Self::Decimal(v) => {
                output.extend_from_slice(&[
                    CANONICAL_VALUE_VERSION,
                    TAG_DECIMAL,
                    v.spec().precision(),
                    v.spec().scale(),
                ]);
                output.extend_from_slice(&v.coefficient().to_be_bytes());
            }
            Self::Money(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_MONEY]);
                output.extend_from_slice(v.currency().as_bytes());
                output
                    .extend_from_slice(&[v.amount().spec().precision(), v.amount().spec().scale()]);
                output.extend_from_slice(&v.amount().coefficient().to_be_bytes());
            }
            Self::String(s) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_STRING]);
                output.extend_from_slice(&(s.len() as u32).to_be_bytes());
                output.extend_from_slice(s.as_bytes());
            }
            Self::Bytes(b) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_BYTES]);
                output.extend_from_slice(&(b.len() as u32).to_be_bytes());
                output.extend_from_slice(b);
            }
            Self::Timestamp(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_TIMESTAMP]);
                output.extend_from_slice(&v.seconds().to_be_bytes());
                output.extend_from_slice(&v.nanoseconds().to_be_bytes());
            }
            Self::Date(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_DATE]);
                output.extend_from_slice(&v.days_since_unix_epoch().to_be_bytes());
            }
            Self::Uuid(v) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_UUID]);
                output.extend_from_slice(&v);
            }
            Self::Enum(type_id, variant_id) => {
                output.extend_from_slice(&[CANONICAL_VALUE_VERSION, TAG_ENUM]);
                output.extend_from_slice(&type_id.get().to_be_bytes());
                output.extend_from_slice(&variant_id.get().to_be_bytes());
            }
            Self::Complex(encoded) => output.extend_from_slice(encoded.0),
        }
        Ok(())
    }
}

/// Validates a complete canonical record in one zero-allocation pass, invoking
/// `visitor` with each checked `(FieldId, CanonicalBorrowedValueV1)` in strict
/// ascending field-ID order.
#[doc(hidden)]
pub fn visit_canonical_record_fields_v1<'a, E>(
    input: &'a [u8],
    mut visitor: impl FnMut(FieldId, CanonicalBorrowedValueV1<'a>) -> Result<(), E>,
) -> Result<(), Result<CanonicalCodecError, E>> {
    let mut decoder = bounded_decoder(input).map_err(Ok)?;
    let count = read_record_header(&mut decoder).map_err(Ok)?;
    let mut previous = None;
    for _ in 0..count {
        let id = read_record_field_id(&mut decoder, &mut previous).map_err(Ok)?;
        let value = borrow_typed_value(&mut decoder, 1).map_err(Ok)?;
        visitor(id, value).map_err(Err)?;
    }
    finish_record_decode(&decoder).map_err(Ok)?;
    Ok(())
}

fn borrow_typed_value<'a>(
    decoder: &mut Decoder<'a>,
    depth: usize,
) -> Result<CanonicalBorrowedValueV1<'a>, CanonicalCodecError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(CanonicalCodecError::NestingTooDeep {
            depth,
            maximum: MAX_NESTING_DEPTH,
        });
    }
    let start = decoder.position;
    let version = decoder.read_u8()?;
    if version != CANONICAL_VALUE_VERSION {
        return Err(CanonicalCodecError::UnsupportedVersion { version });
    }
    Ok(match decoder.read_u8()? {
        TAG_NULL => CanonicalBorrowedValueV1::Null,
        TAG_BOOL => match decoder.read_u8()? {
            0 => CanonicalBorrowedValueV1::Bool(false),
            1 => CanonicalBorrowedValueV1::Bool(true),
            value => return Err(CanonicalCodecError::InvalidBoolean { value }),
        },
        TAG_I64 => CanonicalBorrowedValueV1::I64(i64::from_be_bytes(decoder.read_array()?)),
        TAG_U64 => CanonicalBorrowedValueV1::U64(u64::from_be_bytes(decoder.read_array()?)),
        TAG_DECIMAL => CanonicalBorrowedValueV1::Decimal(decoder.decode_decimal()?),
        TAG_MONEY => {
            let bytes = decoder.read_array::<3>()?;
            let currency =
                std::str::from_utf8(&bytes).map_err(|_| CanonicalCodecError::InvalidCurrency)?;
            let code =
                CurrencyCode::new(currency).map_err(|_| CanonicalCodecError::InvalidCurrency)?;
            let amount = decoder.decode_decimal()?;
            CanonicalBorrowedValueV1::Money(Money::new(code, amount))
        }
        TAG_STRING => {
            let start_bytes = decoder.position;
            let len = decoder.decode_bounded_bytes(BoundedKind::String)?.len();
            let bytes = &decoder.input[start_bytes + 4..start_bytes + 4 + len];
            let text = std::str::from_utf8(bytes).map_err(|_| CanonicalCodecError::InvalidUtf8)?;
            CanonicalBorrowedValueV1::String(text)
        }
        TAG_BYTES => {
            let start_bytes = decoder.position;
            let len = decoder.decode_bounded_bytes(BoundedKind::Bytes)?.len();
            let bytes = &decoder.input[start_bytes + 4..start_bytes + 4 + len];
            CanonicalBorrowedValueV1::Bytes(bytes)
        }
        TAG_TIMESTAMP => {
            let seconds = i64::from_be_bytes(decoder.read_array()?);
            let nanos = u32::from_be_bytes(decoder.read_array()?);
            let ts = Timestamp::new(seconds, nanos)
                .map_err(|_| CanonicalCodecError::InvalidTimestamp)?;
            CanonicalBorrowedValueV1::Timestamp(ts)
        }
        TAG_DATE => CanonicalBorrowedValueV1::Date(Date::from_days_since_unix_epoch(
            i32::from_be_bytes(decoder.read_array()?),
        )),
        TAG_UUID => CanonicalBorrowedValueV1::Uuid(decoder.read_array()?),
        TAG_ENUM => {
            let type_id = EnumTypeId::new(u32::from_be_bytes(decoder.read_array()?))
                .ok_or(CanonicalCodecError::ZeroEnumTypeId)?;
            let variant_id = EnumVariantId::new(u32::from_be_bytes(decoder.read_array()?))
                .ok_or(CanonicalCodecError::ZeroEnumVariantId)?;
            CanonicalBorrowedValueV1::Enum(type_id, variant_id)
        }
        TAG_LIST | TAG_RECORD | TAG_VECTOR => {
            decoder.position = start;
            let encoded = borrow_value(decoder, depth)?;
            CanonicalBorrowedValueV1::Complex(encoded)
        }
        tag => return Err(CanonicalCodecError::UnknownTag { tag }),
    })
}

fn borrow_value<'a>(
    decoder: &mut Decoder<'a>,
    depth: usize,
) -> Result<CanonicalEncodedValueV1<'a>, CanonicalCodecError> {
    let start = decoder.position;
    inspect_value(decoder, depth, &mut 0)?;
    Ok(CanonicalEncodedValueV1(
        &decoder.input[start..decoder.position],
    ))
}

fn read_record_header(decoder: &mut Decoder<'_>) -> Result<usize, CanonicalCodecError> {
    let version = decoder.read_u8()?;
    if version != CANONICAL_VALUE_VERSION {
        return Err(CanonicalCodecError::UnsupportedVersion { version });
    }
    let tag = decoder.read_u8()?;
    if tag != TAG_RECORD {
        return Err(CanonicalCodecError::UnknownTag { tag });
    }
    decoder.read_collection_count(CollectionKind::Record)
}

fn read_record_field_id(
    decoder: &mut Decoder<'_>,
    previous: &mut Option<u32>,
) -> Result<FieldId, CanonicalCodecError> {
    let raw_id = u32::from_be_bytes(decoder.read_array()?);
    if previous.is_some_and(|prior| prior >= raw_id) {
        return Err(CanonicalCodecError::NonCanonicalRecordOrder);
    }
    *previous = Some(raw_id);
    FieldId::new(raw_id).ok_or(CanonicalCodecError::ZeroFieldId)
}

fn charge<T>(count: usize, heap_bytes: &mut u64) -> Result<(), CanonicalCodecError> {
    let bytes = count
        .checked_mul(size_of::<T>())
        .ok_or(CanonicalCodecError::UnexpectedEnd)?;
    let bound = allocation_upper_bound(bytes, align_of::<T>())
        .map_err(|_| CanonicalCodecError::UnexpectedEnd)?;
    *heap_bytes = heap_bytes
        .checked_add(bound)
        .ok_or(CanonicalCodecError::UnexpectedEnd)?;
    Ok(())
}

fn inspect_value(
    decoder: &mut Decoder<'_>,
    depth: usize,
    heap_bytes: &mut u64,
) -> Result<(), CanonicalCodecError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(CanonicalCodecError::NestingTooDeep {
            depth,
            maximum: MAX_NESTING_DEPTH,
        });
    }
    let version = decoder.read_u8()?;
    if version != CANONICAL_VALUE_VERSION {
        return Err(CanonicalCodecError::UnsupportedVersion { version });
    }
    match decoder.read_u8()? {
        TAG_NULL => {}
        TAG_BOOL => match decoder.read_u8()? {
            0 | 1 => {}
            value => return Err(CanonicalCodecError::InvalidBoolean { value }),
        },
        TAG_I64 | TAG_U64 => {
            decoder.read_array::<8>()?;
        }
        TAG_DECIMAL => {
            decoder.decode_decimal()?;
        }
        TAG_MONEY => {
            let bytes = decoder.read_array::<3>()?;
            let currency =
                std::str::from_utf8(&bytes).map_err(|_| CanonicalCodecError::InvalidCurrency)?;
            CurrencyCode::new(currency).map_err(|_| CanonicalCodecError::InvalidCurrency)?;
            decoder.decode_decimal()?;
        }
        TAG_STRING => {
            let bytes = decoder.decode_bounded_bytes(BoundedKind::String)?;
            std::str::from_utf8(bytes).map_err(|_| CanonicalCodecError::InvalidUtf8)?;
            charge::<u8>(bytes.len(), heap_bytes)?;
        }
        TAG_BYTES => {
            let bytes = decoder.decode_bounded_bytes(BoundedKind::Bytes)?;
            charge::<u8>(bytes.len(), heap_bytes)?;
        }
        TAG_TIMESTAMP => {
            let seconds = i64::from_be_bytes(decoder.read_array()?);
            let nanos = u32::from_be_bytes(decoder.read_array()?);
            Timestamp::new(seconds, nanos).map_err(|_| CanonicalCodecError::InvalidTimestamp)?;
        }
        TAG_DATE => {
            decoder.read_array::<4>()?;
        }
        TAG_UUID => {
            decoder.read_array::<16>()?;
        }
        TAG_ENUM => {
            EnumTypeId::new(u32::from_be_bytes(decoder.read_array()?))
                .ok_or(CanonicalCodecError::ZeroEnumTypeId)?;
            EnumVariantId::new(u32::from_be_bytes(decoder.read_array()?))
                .ok_or(CanonicalCodecError::ZeroEnumVariantId)?;
        }
        TAG_LIST => {
            let count = decoder.read_collection_count(CollectionKind::List)?;
            charge::<CanonicalValue>(count, heap_bytes)?;
            for _ in 0..count {
                inspect_value(decoder, depth + 1, heap_bytes)?;
            }
        }
        TAG_RECORD => {
            let count = decoder.read_collection_count(CollectionKind::Record)?;
            charge::<(FieldId, CanonicalValue)>(count, heap_bytes)?;
            let mut previous = None;
            for _ in 0..count {
                let field = u32::from_be_bytes(decoder.read_array()?);
                if previous.is_some_and(|prior| prior >= field) {
                    return Err(CanonicalCodecError::NonCanonicalRecordOrder);
                }
                FieldId::new(field).ok_or(CanonicalCodecError::ZeroFieldId)?;
                previous = Some(field);
                inspect_value(decoder, depth + 1, heap_bytes)?;
            }
        }
        TAG_VECTOR => {
            let dimension = u32::from_be_bytes(decoder.read_array()?);
            if dimension == 0 || dimension > crate::MAX_VECTOR_DIMENSION {
                return Err(CanonicalCodecError::VectorDimensionOutOfRange {
                    actual: dimension,
                    maximum: crate::MAX_VECTOR_DIMENSION,
                });
            }
            charge::<f32>(dimension as usize, heap_bytes)?;
            for index in 0..dimension as usize {
                let bits = u32::from_be_bytes(decoder.read_array()?);
                if !f32::from_bits(bits).is_finite() || bits == (-0.0_f32).to_bits() {
                    return Err(CanonicalCodecError::NonCanonicalVectorComponent { index });
                }
            }
        }
        tag => return Err(CanonicalCodecError::UnknownTag { tag }),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CanonicalList, CanonicalValue, OwnedCapacityInspectionV1, encode_canonical_value};

    #[test]
    fn every_canonical_tag_bounds_the_real_decoded_capacity() {
        let inspection_budget = crate::exact_provider_budget_v1::ProviderBudget::new();
        let mut inspection_work = inspection_budget
            .reserve(crate::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
            .unwrap();
        let decimal = crate::Decimal::new(crate::DecimalSpec::new(12, 2).unwrap(), 123).unwrap();
        let values = vec![
            CanonicalValue::Null,
            CanonicalValue::Bool(true),
            CanonicalValue::I64(-10),
            CanonicalValue::U64(10),
            CanonicalValue::Decimal(decimal),
            CanonicalValue::Money(crate::Money::new(
                crate::CurrencyCode::new("USD").unwrap(),
                decimal,
            )),
            CanonicalValue::String(crate::CanonicalString::new("ticket").unwrap()),
            CanonicalValue::Bytes(crate::CanonicalBytes::new(vec![1, 2, 3]).unwrap()),
            CanonicalValue::Timestamp(crate::Timestamp::new(-1, 123).unwrap()),
            CanonicalValue::Date(crate::Date::from_days_since_unix_epoch(-10)),
            CanonicalValue::Uuid([7; 16]),
            CanonicalValue::Enum {
                type_id: crate::EnumTypeId::first(),
                variant_id: crate::EnumVariantId::first(),
            },
            CanonicalValue::List(
                CanonicalList::new(vec![CanonicalValue::Null, CanonicalValue::Bool(false)])
                    .unwrap(),
            ),
            CanonicalValue::Record(
                crate::CanonicalRecord::new(vec![(
                    crate::FieldId::first(),
                    CanonicalValue::U64(1),
                )])
                .unwrap(),
            ),
            CanonicalValue::Vector(crate::CanonicalVector::new(vec![0.0, 1.25]).unwrap()),
        ];
        for value in values {
            let bytes = encode_canonical_value(&value).unwrap();
            let bound = inspect_canonical_decode_capacity_v1(&bytes).unwrap();
            let decoded = crate::decode_canonical_value(&bytes).unwrap();
            let observed = OwnedCapacityInspectionV1::preview(
                &decoded,
                inspection_work.inspection_scope().unwrap(),
            )
            .unwrap();
            assert!(observed.shared_allocations().is_empty());
            assert!(bound.owned_heap_bytes() >= observed.unshared_bytes());
            assert_eq!(decoded, value);
            assert_eq!(encode_canonical_value(&decoded).unwrap(), bytes);
        }
    }

    #[test]
    fn truncated_or_noncanonical_documents_cannot_produce_an_admission_bound() {
        let list =
            CanonicalValue::List(CanonicalList::new(vec![CanonicalValue::Null; 32]).unwrap());
        let bytes = encode_canonical_value(&list).unwrap();
        for end in 0..bytes.len() {
            assert!(inspect_canonical_decode_capacity_v1(&bytes[..end]).is_err());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(inspect_canonical_decode_capacity_v1(&trailing).is_err());
        for bytes in [
            vec![1, 255],
            vec![2, 0],
            vec![1, 1, 2],
            vec![1, 6, 0, 0, 0, 1, 255],
            vec![1, 12, 255, 255, 255, 255],
        ] {
            assert!(crate::decode_canonical_value(&bytes).is_err());
            assert!(inspect_canonical_decode_capacity_v1(&bytes).is_err());
        }
        assert!(
            inspect_canonical_decode_capacity_v1(&vec![0; MAX_CANONICAL_DOCUMENT_BYTES + 1])
                .is_err()
        );
    }

    #[test]
    fn duplicate_record_fields_and_invalid_vector_bits_are_refused() {
        let mut record = vec![1, TAG_RECORD];
        record.extend_from_slice(&2_u32.to_be_bytes());
        for _ in 0..2 {
            record.extend_from_slice(&1_u32.to_be_bytes());
            record.extend_from_slice(&[1, TAG_NULL]);
        }
        assert!(inspect_canonical_decode_capacity_v1(&record).is_err());
        for bits in [
            f32::NAN.to_bits(),
            f32::INFINITY.to_bits(),
            (-0.0_f32).to_bits(),
        ] {
            let mut vector = vec![1, TAG_VECTOR];
            vector.extend_from_slice(&1_u32.to_be_bytes());
            vector.extend_from_slice(&bits.to_be_bytes());
            assert!(inspect_canonical_decode_capacity_v1(&vector).is_err());
        }
    }

    #[test]
    fn excessive_depth_is_refused_without_constructing_nested_lists() {
        let mut bytes = Vec::new();
        for _ in 0..=MAX_NESTING_DEPTH {
            bytes.extend_from_slice(&[1, TAG_LIST]);
            bytes.extend_from_slice(&1_u32.to_be_bytes());
        }
        bytes.extend_from_slice(&[1, TAG_NULL]);
        assert!(inspect_canonical_decode_capacity_v1(&bytes).is_err());
        assert!(crate::decode_canonical_value(&bytes).is_err());
    }

    #[test]
    fn compact_null_lists_admit_the_decoded_slots_before_materialization() {
        let inspection_budget = crate::exact_provider_budget_v1::ProviderBudget::new();
        let mut inspection_work = inspection_budget
            .reserve(crate::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
            .unwrap();
        let value =
            CanonicalValue::List(CanonicalList::new(vec![CanonicalValue::Null; 4096]).unwrap());
        let bytes = encode_canonical_value(&value).unwrap();
        let bound = inspect_canonical_decode_capacity_v1(&bytes).unwrap();
        assert!(bound.owned_heap_bytes() > u64::try_from(bytes.len()).unwrap() * 10);
        let decoded = crate::decode_canonical_value(&bytes).unwrap();
        let observed = OwnedCapacityInspectionV1::preview(
            &decoded,
            inspection_work.inspection_scope().unwrap(),
        )
        .unwrap();
        assert!(bound.owned_heap_bytes() >= observed.unshared_bytes());
        assert_eq!(decoded, value);
    }

    #[test]
    fn visit_canonical_record_fields_v1_matches_canonical_decoder_and_borrowed_encoding() {
        let decimal =
            crate::Decimal::new(crate::DecimalSpec::new(12, 2).unwrap(), -98_765).unwrap();
        let nested_record = crate::CanonicalRecord::new(vec![
            (FieldId::new(1).unwrap(), CanonicalValue::Bool(true)),
            (FieldId::new(2).unwrap(), CanonicalValue::I64(42)),
        ])
        .unwrap();
        let record = crate::CanonicalRecord::new(vec![
            (FieldId::new(1).unwrap(), CanonicalValue::Null),
            (FieldId::new(2).unwrap(), CanonicalValue::Bool(false)),
            (FieldId::new(3).unwrap(), CanonicalValue::I64(-123_456)),
            (FieldId::new(4).unwrap(), CanonicalValue::U64(987_654)),
            (FieldId::new(5).unwrap(), CanonicalValue::Decimal(decimal)),
            (
                FieldId::new(6).unwrap(),
                CanonicalValue::Money(crate::Money::new(
                    crate::CurrencyCode::new("USD").unwrap(),
                    decimal,
                )),
            ),
            (
                FieldId::new(7).unwrap(),
                CanonicalValue::String(crate::CanonicalString::new("hello-riffdb").unwrap()),
            ),
            (
                FieldId::new(8).unwrap(),
                CanonicalValue::Bytes(crate::CanonicalBytes::new(vec![1, 2, 3, 255]).unwrap()),
            ),
            (
                FieldId::new(9).unwrap(),
                CanonicalValue::Timestamp(crate::Timestamp::new(1_700_000_000, 123_456).unwrap()),
            ),
            (
                FieldId::new(10).unwrap(),
                CanonicalValue::Date(crate::Date::from_days_since_unix_epoch(19_500)),
            ),
            (FieldId::new(11).unwrap(), CanonicalValue::Uuid([0xab; 16])),
            (
                FieldId::new(12).unwrap(),
                CanonicalValue::Enum {
                    type_id: crate::EnumTypeId::first(),
                    variant_id: crate::EnumVariantId::first(),
                },
            ),
            (
                FieldId::new(13).unwrap(),
                CanonicalValue::List(
                    CanonicalList::new(vec![
                        CanonicalValue::I64(1),
                        CanonicalValue::String(crate::CanonicalString::new("x").unwrap()),
                    ])
                    .unwrap(),
                ),
            ),
            (
                FieldId::new(14).unwrap(),
                CanonicalValue::Record(nested_record),
            ),
            (
                FieldId::new(15).unwrap(),
                CanonicalValue::Vector(crate::CanonicalVector::new(vec![1.0, -2.5, 0.0]).unwrap()),
            ),
        ])
        .unwrap();
        let encoded = crate::encode_canonical_record(&record).unwrap();
        let mut visited = Vec::new();
        visit_canonical_record_fields_v1(&encoded, |field_id, borrowed| -> Result<(), ()> {
            let owned = borrowed.into_owned().unwrap();
            let mut buf = Vec::new();
            borrowed.encode_into(&mut buf).unwrap();
            let expected_bytes = encode_canonical_value(&owned).unwrap();
            assert_eq!(
                buf, expected_bytes,
                "borrowed encode_into mismatch for field {field_id:?}"
            );
            assert_eq!(
                borrowed.encoded_len().unwrap(),
                expected_bytes.len(),
                "borrowed encoded_len mismatch for field {field_id:?}"
            );
            visited.push((field_id, owned));
            Ok(())
        })
        .unwrap();
        let expected: Vec<_> = record
            .fields()
            .iter()
            .map(|(id, v)| (*id, v.clone()))
            .collect();
        assert_eq!(visited, expected);

        // Malformed records (duplicate field ID, truncated, trailing byte, bad bool) must fail closed.
        let mut dup = vec![1, TAG_RECORD];
        dup.extend_from_slice(&2_u32.to_be_bytes());
        dup.extend_from_slice(&1_u32.to_be_bytes());
        dup.extend_from_slice(&[1, TAG_NULL]);
        dup.extend_from_slice(&1_u32.to_be_bytes());
        dup.extend_from_slice(&[1, TAG_NULL]);
        assert!(
            visit_canonical_record_fields_v1(&dup, |_, _| -> Result<(), ()> { Ok(()) }).is_err()
        );

        let mut trailing = encoded.clone();
        trailing.push(0x00);
        assert!(
            visit_canonical_record_fields_v1(&trailing, |_, _| -> Result<(), ()> { Ok(()) })
                .is_err()
        );
        assert!(
            visit_canonical_record_fields_v1(
                &encoded[..encoded.len() - 1],
                |_, _| -> Result<(), ()> { Ok(()) }
            )
            .is_err()
        );
    }
}
