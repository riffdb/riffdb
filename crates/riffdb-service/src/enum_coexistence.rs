//! Serving-window enum-expansion representability checks (`EVL-003`, `EVL-007`).

use riffdb_catalog::ValidatedContractBundle;
use riffdb_errors::PublicError;
use riffdb_types::CanonicalValue;

use crate::service::RiffDbServiceInner;
use crate::symbolic_query::{
    ExecuteSymbolicQueryResult, SharedEnumVariantNames, SymbolicResultField, SymbolicResultRecord,
};
use crate::{RequestContext, ServiceResult};

impl ExecuteSymbolicQueryResult {
    pub(crate) fn all_enum_variants_present(&self) -> bool {
        let enum_names = self.shared_enum_variant_names_ref();
        if let Some(compact) = self.compact_result() {
            for row in compact.rows() {
                for cell in row {
                    if !canonical_value_enums_representable(cell, enum_names) {
                        return false;
                    }
                }
            }
        }
        for field in self.fields().values() {
            let ok = match field {
                SymbolicResultField::One(record) => {
                    symbolic_record_enums_representable(record, enum_names)
                }
                SymbolicResultField::Maybe(record) => record
                    .as_ref()
                    .is_none_or(|record| symbolic_record_enums_representable(record, enum_names)),
                SymbolicResultField::Many(records) => records
                    .iter()
                    .all(|record| symbolic_record_enums_representable(record, enum_names)),
            };
            if !ok {
                return false;
            }
        }
        true
    }

    pub(crate) fn ensure_enum_variants_representable(
        &self,
        service: &RiffDbServiceInner,
        context: &RequestContext,
        caller_bundle: &ValidatedContractBundle,
    ) -> ServiceResult<()> {
        let enum_names = self.shared_enum_variant_names_ref();
        let cached_active = service
            .providers
            .catalog
            .try_cached_active_catalog(context.control());
        if let Some(active) = cached_active.as_ref()
            && active.pointer().lineage() == caller_bundle.lineage()
            && (std::ptr::eq(&**enum_names, &**active.bundle().enum_variant_names())
                || enum_names.len() >= active.bundle().enum_variant_names().len())
        {
            return Ok(());
        }
        if self.all_enum_variants_present() {
            return Ok(());
        }
        let active_version = cached_active
            .as_ref()
            .filter(|active| active.pointer().lineage() == caller_bundle.lineage())
            .map_or_else(
                || caller_bundle.contract_version(),
                |active| active.pointer().contract_version(),
            );
        Err(PublicError::contract_mismatch(active_version).into())
    }
}

pub(crate) fn canonical_value_enums_representable(
    value: &CanonicalValue,
    enum_variant_names: &SharedEnumVariantNames,
) -> bool {
    match value {
        CanonicalValue::Enum {
            type_id,
            variant_id,
        } => enum_variant_names.contains_key(&(type_id.get(), variant_id.get())),
        CanonicalValue::List(items) => items
            .values()
            .iter()
            .all(|item| canonical_value_enums_representable(item, enum_variant_names)),
        CanonicalValue::Record(record) => record
            .fields()
            .iter()
            .all(|(_, field)| canonical_value_enums_representable(field, enum_variant_names)),
        CanonicalValue::Null
        | CanonicalValue::Bool(_)
        | CanonicalValue::I64(_)
        | CanonicalValue::U64(_)
        | CanonicalValue::Decimal(_)
        | CanonicalValue::Money(_)
        | CanonicalValue::String(_)
        | CanonicalValue::Bytes(_)
        | CanonicalValue::Timestamp(_)
        | CanonicalValue::Date(_)
        | CanonicalValue::Uuid(_)
        | CanonicalValue::Vector(_) => true,
    }
}

fn symbolic_record_enums_representable(
    record: &SymbolicResultRecord,
    enum_variant_names: &SharedEnumVariantNames,
) -> bool {
    record
        .fields()
        .values()
        .all(|value| canonical_value_enums_representable(value, enum_variant_names))
        && record.nested().values().all(|records| {
            records
                .iter()
                .all(|nested| symbolic_record_enums_representable(nested, enum_variant_names))
        })
}
