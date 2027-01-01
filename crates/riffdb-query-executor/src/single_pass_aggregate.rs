//! Fused single-pass evaluation for ungrouped streaming operational aggregates.

use super::*;

enum SinglePassMeasureAcc<'a> {
    Count(u64),
    CountPresent(u64),
    Sum {
        scale: u8,
        coefficient: i128,
    },
    Mean {
        scale: u8,
        coefficient: i128,
        count: u64,
    },
    Min(Option<&'a CanonicalValue>),
    Max(Option<&'a CanonicalValue>),
    Any(bool),
    All(bool),
}

pub(crate) fn is_eligible(
    aggregate: &OperationalAggregateV1,
    agg_plan: &PreparedAggregatePlan,
) -> bool {
    agg_plan.num_unique_filters <= 64
        && !agg_plan.active_measures.is_empty()
        && agg_plan.active_measures.iter().all(|prepared_measure| {
            let func = aggregate.measures()[prepared_measure.measure_index].function();
            !matches!(
                func,
                OperationalAggregateFunctionV1::Median
                    | OperationalAggregateFunctionV1::P90
                    | OperationalAggregateFunctionV1::P95
                    | OperationalAggregateFunctionV1::P99
                    | OperationalAggregateFunctionV1::First
                    | OperationalAggregateFunctionV1::Last
                    | OperationalAggregateFunctionV1::Stddev
                    | OperationalAggregateFunctionV1::Collect
                    | OperationalAggregateFunctionV1::CollectDistinct
            ) && matches!(
                func.semantic_identity(),
                AggregateSemanticIdentityV1::Count
                    | AggregateSemanticIdentityV1::CountPresent
                    | AggregateSemanticIdentityV1::Sum
                    | AggregateSemanticIdentityV1::Mean
                    | AggregateSemanticIdentityV1::Min
                    | AggregateSemanticIdentityV1::Max
                    | AggregateSemanticIdentityV1::Any
                    | AggregateSemanticIdentityV1::All
            )
        })
}

pub(crate) fn evaluate<'a>(
    aggregate: &'a OperationalAggregateV1,
    agg_plan: &'a PreparedAggregatePlan,
    rows: &'a [QueryRow],
    dynamic_measure_filters: &'a [Option<Vec<BoundPredicate>>],
    cells_out: &mut Vec<Option<QueryAggregateCell>>,
    fuel: &mut AggregateExecutionFuel,
) -> Result<(), QueryExecutionError> {
    let measure_count = agg_plan.active_measures.len();
    let total_ops = rows
        .len()
        .checked_mul(measure_count)
        .ok_or(QueryExecutionError::BoundExceeded)?;
    fuel.consume_operations(total_ops)?;

    // Resolve each unique filter slot once (at most 64 slots).
    type UniqueFilterSlot<'f> = (&'f [BoundPredicate], Option<&'f [usize]>);
    let mut unique_filters: Vec<Option<UniqueFilterSlot<'_>>> =
        vec![None; agg_plan.num_unique_filters];
    let mut accs: Vec<SinglePassMeasureAcc<'a>> = Vec::with_capacity(measure_count);
    let mut input_specs: Vec<(Option<usize>, Option<&'a str>, Option<usize>)> =
        Vec::with_capacity(measure_count);

    for (idx, prepared_measure) in agg_plan.active_measures.iter().enumerate() {
        let measure = &aggregate.measures()[prepared_measure.measure_index];
        let bound_filter = if let Some(static_filter) = &prepared_measure.static_bound_filter {
            Some(static_filter.as_ref())
        } else {
            dynamic_measure_filters.get(idx).and_then(Option::as_deref)
        };
        let filter_slot = if let Some(filter) = bound_filter {
            let slot = prepared_measure
                .filter_slot
                .expect("non-empty filter has slot");
            if unique_filters[slot].is_none() {
                unique_filters[slot] = Some((filter, prepared_measure.filter_positions.as_deref()));
            }
            Some(slot)
        } else {
            None
        };
        let semantic = measure.function().semantic_identity();
        let acc = match semantic {
            AggregateSemanticIdentityV1::Count => SinglePassMeasureAcc::Count(0),
            AggregateSemanticIdentityV1::CountPresent => SinglePassMeasureAcc::CountPresent(0),
            AggregateSemanticIdentityV1::Sum => {
                let scale = match prepared_measure.scale {
                    Some(scale) => scale,
                    None => aggregate_sum_scale(measure.result_type())?,
                };
                SinglePassMeasureAcc::Sum {
                    scale,
                    coefficient: 0,
                }
            }
            AggregateSemanticIdentityV1::Mean => {
                let scale = match prepared_measure.scale {
                    Some(scale) => scale,
                    None => aggregate_mean_scale(measure.result_type())?,
                };
                SinglePassMeasureAcc::Mean {
                    scale,
                    coefficient: 0,
                    count: 0,
                }
            }
            AggregateSemanticIdentityV1::Min => SinglePassMeasureAcc::Min(None),
            AggregateSemanticIdentityV1::Max => SinglePassMeasureAcc::Max(None),
            AggregateSemanticIdentityV1::Any => SinglePassMeasureAcc::Any(false),
            AggregateSemanticIdentityV1::All => SinglePassMeasureAcc::All(true),
            _ => return Err(QueryExecutionError::InvalidProgram),
        };
        let input_field = if semantic == AggregateSemanticIdentityV1::Count {
            None
        } else {
            Some(
                measure
                    .input_field()
                    .ok_or(QueryExecutionError::InvalidProgram)?,
            )
        };
        accs.push(acc);
        input_specs.push((filter_slot, input_field, prepared_measure.input_field_pos));
    }

    for row in rows {
        let mut filter_mask = 0_u64;
        for (slot, spec) in unique_filters.iter().enumerate() {
            if let Some((predicates, positions)) = spec
                && predicates_match_at_positions(row, predicates, *positions)?
            {
                filter_mask |= 1_u64 << slot;
            }
        }
        for (acc, &(filter_slot, input_field, input_pos)) in accs.iter_mut().zip(&input_specs) {
            if let Some(slot) = filter_slot
                && (filter_mask & (1_u64 << slot)) == 0
            {
                continue;
            }
            match acc {
                SinglePassMeasureAcc::Count(count) => {
                    *count = count
                        .checked_add(1)
                        .ok_or(QueryExecutionError::BoundExceeded)?;
                }
                SinglePassMeasureAcc::CountPresent(count) => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = aggregate_input_value(aggregate, row, input_pos, field)?;
                    if !matches!(value, CanonicalValue::Null) {
                        *count = count
                            .checked_add(1)
                            .ok_or(QueryExecutionError::AggregateOverflow)?;
                    }
                }
                SinglePassMeasureAcc::Sum { scale, coefficient } => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = aggregate_input_value(aggregate, row, input_pos, field)?;
                    let contribution = match value {
                        CanonicalValue::Null => continue,
                        CanonicalValue::I64(v) => i128::from(*v),
                        CanonicalValue::U64(v) => i128::from(*v),
                        CanonicalValue::Decimal(v) if v.spec().scale() == *scale => v.coefficient(),
                        CanonicalValue::Money(v) if v.amount().spec().scale() == *scale => {
                            v.amount().coefficient()
                        }
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    };
                    *coefficient = coefficient
                        .checked_add(contribution)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                }
                SinglePassMeasureAcc::Mean {
                    scale,
                    coefficient,
                    count,
                } => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = aggregate_input_value(aggregate, row, input_pos, field)?;
                    let contribution = match value {
                        CanonicalValue::Null => continue,
                        CanonicalValue::I64(v) => i128::from(*v),
                        CanonicalValue::U64(v) => i128::from(*v),
                        CanonicalValue::Decimal(v) if v.spec().scale() == *scale => v.coefficient(),
                        CanonicalValue::Money(v) if v.amount().spec().scale() == *scale => {
                            v.amount().coefficient()
                        }
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    };
                    *coefficient = coefficient
                        .checked_add(contribution)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                    *count = count
                        .checked_add(1)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                }
                SinglePassMeasureAcc::Min(selected) => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = aggregate_input_value(aggregate, row, input_pos, field)?;
                    *selected = Some(match *selected {
                        None => value,
                        Some(current) => {
                            if aggregate_scalar_order(value, current)? == Ordering::Less {
                                value
                            } else {
                                current
                            }
                        }
                    });
                }
                SinglePassMeasureAcc::Max(selected) => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = aggregate_input_value(aggregate, row, input_pos, field)?;
                    *selected = Some(match *selected {
                        None => value,
                        Some(current) => {
                            if aggregate_scalar_order(value, current)? == Ordering::Greater {
                                value
                            } else {
                                current
                            }
                        }
                    });
                }
                SinglePassMeasureAcc::Any(result) => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    match aggregate_input_value(aggregate, row, input_pos, field)? {
                        CanonicalValue::Null => continue,
                        CanonicalValue::Bool(v) => *result |= *v,
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    }
                }
                SinglePassMeasureAcc::All(result) => {
                    let field = input_field.ok_or(QueryExecutionError::InvalidProgram)?;
                    match aggregate_input_value(aggregate, row, input_pos, field)? {
                        CanonicalValue::Null => continue,
                        CanonicalValue::Bool(v) => *result &= *v,
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    }
                }
            }
        }
    }

    for (acc, prepared_measure) in accs.into_iter().zip(&agg_plan.active_measures) {
        let measure = &aggregate.measures()[prepared_measure.measure_index];
        let cell = match acc {
            SinglePassMeasureAcc::Count(count) | SinglePassMeasureAcc::CountPresent(count) => {
                fuel.consume_state(std::mem::size_of::<u64>())?;
                Some(QueryAggregateCell::Canonical(CanonicalValue::U64(count)))
            }
            SinglePassMeasureAcc::Sum { scale, coefficient } => {
                fuel.consume_state(std::mem::size_of::<i128>() + std::mem::size_of::<u8>())?;
                Some(QueryAggregateCell::ExactDecimal { coefficient, scale })
            }
            SinglePassMeasureAcc::Mean {
                scale,
                coefficient,
                count,
            } => {
                fuel.consume_state(
                    std::mem::size_of::<i128>()
                        + std::mem::size_of::<u8>()
                        + std::mem::size_of::<u64>(),
                )?;
                Some(QueryAggregateCell::ExactMean {
                    coefficient,
                    scale,
                    count,
                })
            }
            SinglePassMeasureAcc::Min(selected) | SinglePassMeasureAcc::Max(selected) => {
                if let Some(value) = selected {
                    fuel.consume_state(
                        canonical_value_encoded_len(value)
                            .map_err(|_| QueryExecutionError::InvalidProgram)?,
                    )?;
                }
                match selected {
                    Some(value) => Some(QueryAggregateCell::Canonical(value.clone())),
                    None if matches!(
                        measure.result_type(),
                        NamedTypeSchema::Optional(inner)
                            if matches!(inner.as_ref(), NamedTypeSchema::Optional(_))
                    ) =>
                    {
                        None
                    }
                    None => Some(QueryAggregateCell::Canonical(CanonicalValue::Null)),
                }
            }
            SinglePassMeasureAcc::Any(result) | SinglePassMeasureAcc::All(result) => {
                fuel.consume_state(std::mem::size_of::<bool>())?;
                Some(QueryAggregateCell::Canonical(CanonicalValue::Bool(result)))
            }
        };
        cells_out.push(cell);
    }
    Ok(())
}
