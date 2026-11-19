#![forbid(unsafe_code)]

//! Exact float-free 256-bit unsigned integer arithmetic for decimal `stddev` (F-99).

/// Exact widening multiplication of two `u128` values into a 256-bit `(hi, lo)` pair.
pub(crate) fn u128_widening_mul(a: u128, b: u128) -> (u128, u128) {
    let a_lo = a & 0xFFFF_FFFF_FFFF_FFFF;
    let a_hi = a >> 64;
    let b_lo = b & 0xFFFF_FFFF_FFFF_FFFF;
    let b_hi = b >> 64;

    let ll = a_lo * b_lo;
    let lh = a_lo * b_hi;
    let hl = a_hi * b_lo;
    let hh = a_hi * b_hi;

    let (mid, carry1) = lh.overflowing_add(hl);
    let (lo, carry2) = ll.overflowing_add(mid << 64);
    let hi = hh
        .wrapping_add(mid >> 64)
        .wrapping_add(u128::from(carry1) << 64)
        .wrapping_add(u128::from(carry2));
    (hi, lo)
}

pub(crate) fn u256_checked_add(a: (u128, u128), b: (u128, u128)) -> Option<(u128, u128)> {
    let (lo, carry) = a.1.overflowing_add(b.1);
    let hi = a.0.checked_add(b.0)?.checked_add(u128::from(carry))?;
    Some((hi, lo))
}

pub(crate) fn u256_checked_mul_u128(a: (u128, u128), b: u128) -> Option<(u128, u128)> {
    let (lo_hi, lo_lo) = u128_widening_mul(a.1, b);
    let (hi_hi, hi_lo) = u128_widening_mul(a.0, b);
    if hi_hi != 0 {
        return None;
    }
    let hi = hi_lo.checked_add(lo_hi)?;
    Some((hi, lo_lo))
}

pub(crate) fn u256_saturating_sub(a: (u128, u128), b: (u128, u128)) -> (u128, u128) {
    if a < b {
        return (0, 0);
    }
    let (lo, borrow) = a.1.overflowing_sub(b.1);
    let hi = a.0.wrapping_sub(b.0).wrapping_sub(u128::from(borrow));
    (hi, lo)
}

/// Exact integer floor square root of a 256-bit unsigned integer `(hi, lo)`,
/// returning the exact `u128` root.
pub(crate) fn u256_isqrt(n: (u128, u128)) -> u128 {
    if n.0 == 0 {
        return n.1.isqrt();
    }
    // Binary search over `0..=u128::MAX` (at most 128 iterations, strictly bounded).
    let mut low: u128 = 1_u128 << 64;
    let mut high: u128 = u128::MAX;
    while low < high {
        let mid = low + ((high - low) >> 1) + 1;
        if u128_widening_mul(mid, mid) <= n {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    low
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use riffdb_query_ir::{OperationalAggregateFunctionV1, OperationalAggregateV1};
    use riffdb_types::{CanonicalValue, Decimal, DecimalSpec};

    use crate::{AggregateExecutionFuel, QueryAggregateCell, QueryRow, evaluate_aggregate_measure};

    // req: OQ-019
    #[test]
    fn review_stddev_high_scale_decimals_do_not_overflow() {
        let spec = DecimalSpec::new(38, 18).unwrap();
        let one = Decimal::new(spec, 1_000_000_000_000_000_000).unwrap();
        let three = Decimal::new(spec, 3_000_000_000_000_000_000).unwrap();
        let measure = riffdb_query_ir::OperationalAggregateMeasureV1::checked(
            "sd".to_owned(),
            OperationalAggregateFunctionV1::Stddev,
            Some("amount".to_owned()),
            riffdb_query_ir::NamedTypeSchema::Scalar("decimal<38,18>".to_owned()),
        )
        .expect("stddev measure");
        let aggregate = OperationalAggregateV1::checked(
            "stats".to_owned(),
            "metrics".to_owned(),
            "Metric".to_owned(),
            Vec::new(),
            vec![measure.clone()],
            riffdb_query_ir::PageBound::Literal(1),
            riffdb_query_ir::AggregateExecutionBudgetV1::checked(16, 4_096, 1_000).expect("budget"),
        )
        .expect("aggregate");
        let constant_rows: Vec<QueryRow> = (0..100)
            .map(|_| {
                QueryRow::checked(
                    "Metric".to_owned(),
                    BTreeMap::from([("amount".to_owned(), CanonicalValue::Decimal(one))]),
                )
                .expect("row")
            })
            .collect();
        let mut filter_cache = Vec::new();
        let mut quantile_cache = Vec::new();
        let mut seen = Vec::new();
        let mut fuel = AggregateExecutionFuel::new(&aggregate);
        let cell = evaluate_aggregate_measure(
            &aggregate,
            &measure,
            Some(18),
            None,
            None,
            None,
            false,
            &constant_rows,
            None,
            None,
            &mut filter_cache,
            &mut quantile_cache,
            &mut seen,
            &mut fuel,
        )
        .expect("100 scale-18 rows of 1.0 must not overflow stddev (F-99)");
        assert_eq!(
            cell,
            Some(QueryAggregateCell::ExactDecimal {
                coefficient: 0,
                scale: 18,
            })
        );

        // Two distinct scale-18 values (1.0 and 3.0) -> exact population stddev = 1.0.
        let spread_rows = vec![
            QueryRow::checked(
                "Metric".to_owned(),
                BTreeMap::from([("amount".to_owned(), CanonicalValue::Decimal(one))]),
            )
            .expect("row"),
            QueryRow::checked(
                "Metric".to_owned(),
                BTreeMap::from([("amount".to_owned(), CanonicalValue::Decimal(three))]),
            )
            .expect("row"),
        ];
        let spread_cell = evaluate_aggregate_measure(
            &aggregate,
            &measure,
            Some(18),
            None,
            None,
            None,
            false,
            &spread_rows,
            None,
            None,
            &mut filter_cache,
            &mut quantile_cache,
            &mut seen,
            &mut fuel,
        )
        .expect("spread stddev must succeed");
        assert_eq!(
            spread_cell,
            Some(QueryAggregateCell::ExactDecimal {
                coefficient: 1_000_000_000_000_000_000,
                scale: 18,
            })
        );
    }
}
