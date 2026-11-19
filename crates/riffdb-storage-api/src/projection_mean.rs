//! Exact fixed-width signed 192-bit mean accumulators for projections (`ADR-0360`).

use riffdb_types::{CanonicalRecord, CanonicalValue, CurrencyCode, Decimal, FieldId, Money};

use crate::StorageValueError;

/// Exact canonical wire byte length for signed 192-bit two's-complement totals.
pub const MEAN_TOTAL_I192_BYTES: usize = 24;

/// Checked 192-bit signed two's-complement integer stored in little-endian limbs
/// `[lo, mid, hi]`.
///
/// Any declared scalar coefficient (`i128`) multiplied by the maximum `u64`
/// count satisfies `|c| * u64::MAX < 2^191`, so checked 192-bit accumulation
/// avoids premature intermediate overflow without external bignum crates.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct MeanTotalI192V1([u64; 3]);

impl MeanTotalI192V1 {
    /// Additive identity (`0`).
    pub const ZERO: Self = Self([0, 0, 0]);

    /// Constructs a signed 192-bit integer from a 128-bit signed integer.
    #[must_use]
    pub const fn from_i128(value: i128) -> Self {
        let raw = value as u128;
        let lo = raw as u64;
        let mid = (raw >> 64) as u64;
        let hi = if value < 0 { u64::MAX } else { 0 };
        Self([lo, mid, hi])
    }

    /// Returns `true` when the value is strictly negative.
    #[must_use]
    pub const fn is_negative(self) -> bool {
        (self.0[2] & (1_u64 << 63)) != 0
    }

    /// Encodes the value as canonical 24-byte big-endian two's complement.
    #[must_use]
    pub fn to_be_signed_bytes(self) -> [u8; MEAN_TOTAL_I192_BYTES] {
        let mut out = [0_u8; MEAN_TOTAL_I192_BYTES];
        out[0..8].copy_from_slice(&self.0[2].to_be_bytes());
        out[8..16].copy_from_slice(&self.0[1].to_be_bytes());
        out[16..24].copy_from_slice(&self.0[0].to_be_bytes());
        out
    }

    /// Decodes a canonical 24-byte big-endian two's-complement integer.
    #[must_use]
    pub fn from_be_signed_bytes(bytes: [u8; MEAN_TOTAL_I192_BYTES]) -> Self {
        let hi = u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let mid = u64::from_be_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let lo = u64::from_be_bytes([
            bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23],
        ]);
        Self([lo, mid, hi])
    }

    /// Checked signed 192-bit addition.
    #[must_use]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        let (lo, c0) = self.0[0].overflowing_add(rhs.0[0]);
        let (mid_a, c1a) = self.0[1].overflowing_add(rhs.0[1]);
        let (mid, c1b) = mid_a.overflowing_add(c0 as u64);
        let c1 = c1a || c1b;
        let (hi_a, _) = self.0[2].overflowing_add(rhs.0[2]);
        let (hi, _) = hi_a.overflowing_add(c1 as u64);
        let sum = Self([lo, mid, hi]);
        let lhs_neg = self.is_negative();
        let rhs_neg = rhs.is_negative();
        let sum_neg = sum.is_negative();
        if lhs_neg == rhs_neg && sum_neg != lhs_neg {
            None
        } else {
            Some(sum)
        }
    }

    /// Exact unsigned magnitude of a signed 192-bit value (handles `-2^191` cleanly).
    const fn unsigned_magnitude(self) -> [u64; 3] {
        if !self.is_negative() {
            return self.0;
        }
        let inv0 = !self.0[0];
        let inv1 = !self.0[1];
        let inv2 = !self.0[2];
        let (lo, c0) = inv0.overflowing_add(1);
        let (mid, c1) = inv1.overflowing_add(c0 as u64);
        let (hi, _) = inv2.overflowing_add(c1 as u64);
        [lo, mid, hi]
    }

    /// Divides by a nonzero unsigned 64-bit count, truncating toward zero, and
    /// returns the exact signed 128-bit quotient when representable.
    #[must_use]
    pub const fn checked_div_u64(self, divisor: u64) -> Option<i128> {
        if divisor == 0 {
            return None;
        }
        let negative = self.is_negative();
        let mag = self.unsigned_magnitude();
        let d = divisor as u128;

        let q2 = (mag[2] as u128) / d;
        let r2 = (mag[2] as u128) % d;

        let cur1 = (r2 << 64) | (mag[1] as u128);
        let q1 = cur1 / d;
        let r1 = cur1 % d;

        let cur0 = (r1 << 64) | (mag[0] as u128);
        let q0 = cur0 / d;

        if q2 != 0 {
            return None;
        }
        let quotient_u128 = (q1 << 64) | q0;
        if negative {
            const ABS_I128_MIN: u128 = 1_u128 << 127;
            if quotient_u128 > ABS_I128_MIN {
                return None;
            }
            if quotient_u128 == ABS_I128_MIN {
                Some(i128::MIN)
            } else {
                Some(-(quotient_u128 as i128))
            }
        } else if quotient_u128 > i128::MAX as u128 {
            None
        } else {
            Some(quotient_u128 as i128)
        }
    }
}

/// Closed resolved scalar domain carried by one persisted projection mean accumulator.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ProjectionMeanDomainV1 {
    /// Signed 64-bit integer mean.
    I64,
    /// Unsigned 64-bit integer mean.
    U64,
    /// Fixed-scale checked decimal mean.
    Decimal {
        /// Declared fixed decimal scale.
        scale: u8,
    },
    /// Currency-qualified fixed-scale decimal mean.
    Money {
        /// Declared currency code.
        currency: CurrencyCode,
        /// Declared fixed decimal scale.
        scale: u8,
    },
}

impl ProjectionMeanDomainV1 {
    /// Returns the stable durable wire tag matching `ProjectionMeanDomainV1` proto enum.
    #[must_use]
    pub const fn wire_tag(self) -> i32 {
        match self {
            Self::I64 => 1,
            Self::U64 => 2,
            Self::Decimal { .. } => 5,
            Self::Money { .. } => 6,
        }
    }

    /// Extracts the scalar domain and exact 192-bit coefficient from one canonical measure value.
    #[must_use]
    pub const fn from_canonical_value(value: &CanonicalValue) -> Option<(Self, MeanTotalI192V1)> {
        match value {
            CanonicalValue::I64(v) => Some((Self::I64, MeanTotalI192V1::from_i128(*v as i128))),
            CanonicalValue::U64(v) => Some((Self::U64, MeanTotalI192V1::from_i128(*v as i128))),
            CanonicalValue::Decimal(d) => Some((
                Self::Decimal {
                    scale: d.spec().scale(),
                },
                MeanTotalI192V1::from_i128(d.coefficient()),
            )),
            CanonicalValue::Money(m) => Some((
                Self::Money {
                    currency: m.currency(),
                    scale: m.amount().spec().scale(),
                },
                MeanTotalI192V1::from_i128(m.amount().coefficient()),
            )),
            _ => None,
        }
    }

    /// Returns whether `value` has the exact same resolved scalar domain (including scale and currency).
    #[must_use]
    pub fn matches_prototype(self, prototype: &CanonicalValue) -> bool {
        matches!(
            (self, prototype),
            (Self::I64, CanonicalValue::I64(_))
                | (Self::U64, CanonicalValue::U64(_))
                | (Self::Decimal { .. }, CanonicalValue::Decimal(_))
                | (Self::Money { .. }, CanonicalValue::Money(_))
        ) && match (self, prototype) {
            (Self::Decimal { scale }, CanonicalValue::Decimal(d)) => d.spec().scale() == scale,
            (Self::Money { currency, scale }, CanonicalValue::Money(m)) => {
                m.currency() == currency && m.amount().spec().scale() == scale
            }
            _ => true,
        }
    }
}

/// Private exact accumulator persisted alongside a projection row's public mean scalar (`ADR-0360`).
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ProjectionMeanAccumulatorV1 {
    measure_field_id: FieldId,
    domain: ProjectionMeanDomainV1,
    total: MeanTotalI192V1,
    count: u64,
}

impl ProjectionMeanAccumulatorV1 {
    /// Fixed semantic byte weight charged per persisted mean accumulator.
    pub const SEMANTIC_BYTES: usize = 4 + 1 + 1 + 3 + MEAN_TOTAL_I192_BYTES + 8;

    /// Constructs an exact accumulator, rejecting a zero count.
    pub fn new(
        measure_field_id: FieldId,
        domain: ProjectionMeanDomainV1,
        total: MeanTotalI192V1,
        count: u64,
    ) -> Result<Self, StorageValueError> {
        if count == 0 {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            measure_field_id,
            domain,
            total,
            count,
        })
    }

    /// Constructs a single-observation exact accumulator from a canonical scalar value.
    pub fn from_single_value(
        measure_field_id: FieldId,
        value: &CanonicalValue,
    ) -> Result<Self, StorageValueError> {
        let (domain, total) = ProjectionMeanDomainV1::from_canonical_value(value)
            .ok_or(StorageValueError::InvalidShape)?;
        Ok(Self {
            measure_field_id,
            domain,
            total,
            count: 1,
        })
    }

    /// Returns the stable measure field ID.
    #[must_use]
    pub const fn measure_field_id(&self) -> FieldId {
        self.measure_field_id
    }

    /// Returns the resolved scalar domain.
    #[must_use]
    pub const fn domain(&self) -> ProjectionMeanDomainV1 {
        self.domain
    }

    /// Returns the exact signed 192-bit coefficient total.
    #[must_use]
    pub const fn total(&self) -> MeanTotalI192V1 {
        self.total
    }

    /// Returns the exact nonzero count of eligible contributing values.
    #[must_use]
    pub const fn count(&self) -> u64 {
        self.count
    }

    /// Adds one canonical observation to this accumulator using checked arithmetic.
    pub fn checked_add_value(&self, value: &CanonicalValue) -> Result<Self, StorageValueError> {
        let (domain, coeff) = ProjectionMeanDomainV1::from_canonical_value(value)
            .ok_or(StorageValueError::InvalidShape)?;
        if domain != self.domain {
            return Err(StorageValueError::InvalidShape);
        }
        let total = self
            .total
            .checked_add(coeff)
            .ok_or(StorageValueError::SizeOverflow)?;
        let count = self
            .count
            .checked_add(1)
            .ok_or(StorageValueError::SizeOverflow)?;
        Ok(Self {
            measure_field_id: self.measure_field_id,
            domain: self.domain,
            total,
            count,
        })
    }

    /// Combines two accumulators for the same measure and domain using checked arithmetic.
    pub fn checked_combine(&self, delta: &Self) -> Result<Self, StorageValueError> {
        if self.measure_field_id != delta.measure_field_id || self.domain != delta.domain {
            return Err(StorageValueError::InvalidShape);
        }
        let total = self
            .total
            .checked_add(delta.total)
            .ok_or(StorageValueError::SizeOverflow)?;
        let count = self
            .count
            .checked_add(delta.count)
            .ok_or(StorageValueError::SizeOverflow)?;
        Ok(Self {
            measure_field_id: self.measure_field_id,
            domain: self.domain,
            total,
            count,
        })
    }

    /// Derives the public rounded scalar using the prototype's exact declared type/spec
    /// and existing truncation-toward-zero semantics.
    pub fn derive_value(
        &self,
        prototype: &CanonicalValue,
    ) -> Result<CanonicalValue, StorageValueError> {
        if !self.domain.matches_prototype(prototype) {
            return Err(StorageValueError::InvalidShape);
        }
        let mean = self
            .total
            .checked_div_u64(self.count)
            .ok_or(StorageValueError::SizeOverflow)?;
        match prototype {
            CanonicalValue::I64(_) => i64::try_from(mean)
                .map(CanonicalValue::I64)
                .map_err(|_| StorageValueError::SizeOverflow),
            CanonicalValue::U64(_) => u64::try_from(mean)
                .map(CanonicalValue::U64)
                .map_err(|_| StorageValueError::SizeOverflow),
            CanonicalValue::Decimal(d) => Decimal::new(d.spec(), mean)
                .map(CanonicalValue::Decimal)
                .map_err(|_| StorageValueError::SizeOverflow),
            CanonicalValue::Money(m) => Decimal::new(m.amount().spec(), mean)
                .map(|amount| CanonicalValue::Money(Money::new(m.currency(), amount)))
                .map_err(|_| StorageValueError::SizeOverflow),
            _ => Err(StorageValueError::InvalidShape),
        }
    }
}

/// Validates canonical ordering, uniqueness, domain parity, and redundant public
/// scalar equality for a row's persisted mean accumulators (`ADR-0360`).
pub fn validate_mean_accumulators(
    measures: &CanonicalRecord,
    accumulators: &[ProjectionMeanAccumulatorV1],
) -> Result<(), StorageValueError> {
    if accumulators.len() > measures.fields().len() {
        return Err(StorageValueError::InvalidShape);
    }
    let mut previous_id: Option<FieldId> = None;
    for acc in accumulators {
        if let Some(prev) = previous_id {
            if acc.measure_field_id() == prev {
                return Err(StorageValueError::Duplicate);
            }
            if acc.measure_field_id() < prev {
                return Err(StorageValueError::NonCanonicalOrder);
            }
        }
        previous_id = Some(acc.measure_field_id());
        let Some((_, measure_val)) = measures
            .fields()
            .iter()
            .find(|(field_id, _)| *field_id == acc.measure_field_id())
        else {
            return Err(StorageValueError::InvalidShape);
        };
        let derived = acc.derive_value(measure_val)?;
        if &derived != measure_val {
            return Err(StorageValueError::InvalidShape);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::DecimalSpec;

    #[test]
    fn i192_roundtrips_be_signed_and_handles_large_signed_means() {
        for sample in [
            0_i128,
            1,
            -1,
            i128::from(i64::MAX),
            i128::from(i64::MIN),
            i128::MAX,
            i128::MIN,
        ] {
            let v = MeanTotalI192V1::from_i128(sample);
            let bytes = v.to_be_signed_bytes();
            assert_eq!(MeanTotalI192V1::from_be_signed_bytes(bytes), v);
            assert_eq!(v.checked_div_u64(1), Some(sample));
        }

        // Exact sum of three i128::MAX values exceeds i128::MAX but divides back cleanly!
        let big = MeanTotalI192V1::from_i128(i128::MAX);
        let sum3 = big.checked_add(big).unwrap().checked_add(big).unwrap();
        assert_eq!(sum3.checked_div_u64(3), Some(i128::MAX));

        // Exact sum of three i128::MIN values exceeds i128::MIN magnitude but divides back cleanly!
        let neg = MeanTotalI192V1::from_i128(i128::MIN);
        let neg3 = neg.checked_add(neg).unwrap().checked_add(neg).unwrap();
        assert_eq!(neg3.checked_div_u64(3), Some(i128::MIN));

        // Negative truncation toward zero: (-1 - 2 - 2) / 3 = -5 / 3 = -1
        let m5 = MeanTotalI192V1::from_i128(-5);
        assert_eq!(m5.checked_div_u64(3), Some(-1));

        // Zero divisor fails closed.
        assert_eq!(MeanTotalI192V1::ZERO.checked_div_u64(0), None);

        // Signed 192-bit overflow fails closed.
        let max192 = MeanTotalI192V1([u64::MAX, u64::MAX, i64::MAX as u64]);
        assert_eq!(max192.checked_add(MeanTotalI192V1::from_i128(1)), None);
        let min192 = MeanTotalI192V1([0, 0, 1_u64 << 63]);
        assert_eq!(min192.checked_add(MeanTotalI192V1::from_i128(-1)), None);
    }

    #[test]
    fn mean_accumulator_preserves_exact_totals_across_incremental_splits() {
        let field = FieldId::new(1).unwrap();
        // 1, 2, 3 split one-by-one: (1 + 2 + 3) / 3 = 2
        let a1 =
            ProjectionMeanAccumulatorV1::from_single_value(field, &CanonicalValue::I64(1)).unwrap();
        let a2 = a1.checked_add_value(&CanonicalValue::I64(2)).unwrap();
        let a3 = a2.checked_add_value(&CanonicalValue::I64(3)).unwrap();
        assert_eq!(
            a3.derive_value(&CanonicalValue::I64(0)).unwrap(),
            CanonicalValue::I64(2)
        );

        // 10, 10, 10, 40 -> 70 / 4 = 17
        let b = ProjectionMeanAccumulatorV1::from_single_value(field, &CanonicalValue::I64(10))
            .unwrap()
            .checked_add_value(&CanonicalValue::I64(10))
            .unwrap()
            .checked_add_value(&CanonicalValue::I64(10))
            .unwrap()
            .checked_add_value(&CanonicalValue::I64(40))
            .unwrap();
        assert_eq!(
            b.derive_value(&CanonicalValue::I64(0)).unwrap(),
            CanonicalValue::I64(17)
        );

        // Fixed-scale Decimal: 0.01, 0.02, 0.03 -> 0.02
        let spec = DecimalSpec::new(10, 2).unwrap();
        let d1 = CanonicalValue::Decimal(Decimal::new(spec, 1).unwrap());
        let d2 = CanonicalValue::Decimal(Decimal::new(spec, 2).unwrap());
        let d3 = CanonicalValue::Decimal(Decimal::new(spec, 3).unwrap());
        let da = ProjectionMeanAccumulatorV1::from_single_value(field, &d1)
            .unwrap()
            .checked_add_value(&d2)
            .unwrap()
            .checked_add_value(&d3)
            .unwrap();
        assert_eq!(da.derive_value(&d1).unwrap(), d2);

        // Money with currency USD: 10.01, 10.02, 10.03 -> 10.02 USD
        let usd = CurrencyCode::new("USD").unwrap();
        let m1 = CanonicalValue::Money(Money::new(usd, Decimal::new(spec, 1001).unwrap()));
        let m2 = CanonicalValue::Money(Money::new(usd, Decimal::new(spec, 1002).unwrap()));
        let m3 = CanonicalValue::Money(Money::new(usd, Decimal::new(spec, 1003).unwrap()));
        let ma = ProjectionMeanAccumulatorV1::from_single_value(field, &m1)
            .unwrap()
            .checked_add_value(&m2)
            .unwrap()
            .checked_add_value(&m3)
            .unwrap();
        assert_eq!(ma.derive_value(&m1).unwrap(), m2);
    }
}
