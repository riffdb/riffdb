//! Shared checked source resolution and follower-only immutable control admission.
use super::*;

pub(super) fn validate_columnar_configuration(
    projections: &[ConfiguredProjection],
) -> Result<(), ColumnarRegistrationError> {
    if projections.len() > 256
        || projections.iter().any(|projection| {
            let name = projection.name();
            name.is_empty()
                || name.len() > 256
                || name == "."
                || name == ".."
                || name.contains('/')
                || name.contains('\\')
        })
    {
        return Err(ColumnarRegistrationError::definition(
            first_projection_name(projections),
        ));
    }
    Ok(())
}

/// Resolves the entire bounded set before any control or artifact I/O.
pub(super) fn resolve_columnar_bindings(
    projections: &[ConfiguredProjection],
    bundle: Option<&ContractBundle>,
) -> Result<Vec<ColumnarControlBinding>, ColumnarRegistrationError> {
    let (bindings, _) = resolve_columnar_bindings_inner(projections, bundle, None)?;
    Ok(bindings)
}

/// Attaches catalog-proved entity lineage null-fill rules onto resolved
/// columnar definitions so unrewritten historical rows read newly added
/// optional fields as null through the shared normaliser (`ADR-0428` decision 6).
pub(crate) fn attach_catalog_lineage_rules(
    bindings: &mut [ColumnarControlBinding],
    active: Option<&ActiveCatalogSnapshot>,
) {
    let Some(active) = active else {
        return;
    };
    for binding in bindings {
        if let Some(rule) = active.active_entity_lineage_rule(binding.definition.entity_type_id()) {
            binding.definition = binding.definition.clone().with_lineage_rule(rule);
        }
    }
}

/// Runtime rebinding helper for attached followers (F-197): keeps all
/// contract-declared columnar/vector specs, configuration bounds, and unknown
/// (typo'd) configured entities/fields strictly fail-closed, while skipping
/// static `[[databases.projections]]` entries whose entity or field existed in
/// an ancestor contract in the replicated lineage and was dropped by a
/// replicated successor migration.
pub(crate) fn resolve_columnar_bindings_for_rebind(
    projections: &[ConfiguredProjection],
    bundle: Option<&ContractBundle>,
    catalog_repo: &dyn riffdb_storage_api::CatalogRepository,
) -> Result<(Vec<ColumnarControlBinding>, Vec<String>), ColumnarRegistrationError> {
    resolve_columnar_bindings_inner(projections, bundle, Some(catalog_repo))
}

fn configured_projection_existed_in_ancestor(
    configured: &ConfiguredProjection,
    active_bundle: &ContractBundle,
    catalog_repo: &dyn riffdb_storage_api::CatalogRepository,
) -> bool {
    const MAX_ANCESTOR_HOPS: usize = 1024;
    let lineage = active_bundle.lineage();
    let mut parent = active_bundle.parent();
    for _ in 0..MAX_ANCESTOR_HOPS {
        let Some(parent_ref) = parent else {
            return false;
        };
        let Ok(Some(stored)) =
            catalog_repo.read_contract_bundle(lineage, parent_ref.contract_version())
        else {
            return false;
        };
        let Ok(ancestor) = ContractBundle::decode(stored.canonical_bytes()) else {
            return false;
        };
        if ancestor.bundle_hash() != parent_ref.bundle_hash() {
            return false;
        }
        if resolve_configured_projection(configured, &ancestor).is_ok() {
            return true;
        }
        parent = ancestor.parent();
    }
    false
}

fn resolve_columnar_bindings_inner(
    projections: &[ConfiguredProjection],
    bundle: Option<&ContractBundle>,
    ancestor_repo: Option<&dyn riffdb_storage_api::CatalogRepository>,
) -> Result<(Vec<ColumnarControlBinding>, Vec<String>), ColumnarRegistrationError> {
    validate_columnar_configuration(projections)?;
    let Some(bundle) = bundle else {
        if projections.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        return Err(ColumnarRegistrationError::no_active_catalog(
            first_projection_name(projections),
        ));
    };
    let count = projections
        .len()
        .checked_add(bundle.schema().columnar_projection_specs().len())
        .and_then(|count| count.checked_add(bundle.schema().vector_production_specs().len()))
        .filter(|count| *count <= 256)
        .ok_or_else(|| ColumnarRegistrationError::definition("columnar-control"))?;
    let mut bindings = Vec::with_capacity(count);
    let mut dropped_configured = Vec::new();
    let mut names = BTreeSet::new();
    let mut sources = BTreeSet::new();
    for configured in projections {
        let name = configured.name().to_owned();
        let definition = match resolve_configured_projection(configured, bundle) {
            Ok(definition) => definition,
            Err(error)
                if matches!(
                    error.kind,
                    ColumnarRegistrationErrorKind::UnknownEntity
                        | ColumnarRegistrationErrorKind::UnknownField { .. }
                ) && ancestor_repo.is_some_and(|repo| {
                    configured_projection_existed_in_ancestor(configured, bundle, repo)
                }) =>
            {
                dropped_configured.push(name);
                continue;
            }
            Err(error) => return Err(error),
        };
        let spec = ColumnarProjectionSpecV1::for_scalar(&definition, bundle)
            .map_err(|_| ColumnarRegistrationError::definition(name.clone()))?;
        insert_control_binding(
            &mut bindings,
            &mut names,
            &mut sources,
            ColumnarControlBinding {
                name,
                definition,
                spec,
                is_vector: false,
            },
        )?;
    }
    for declared in bundle.schema().columnar_projection_specs() {
        let name = declared.name().to_owned();
        let entity = bundle
            .schema()
            .entity(declared.entity())
            .ok_or_else(|| ColumnarRegistrationError::unknown_entity(name.clone()))?;
        let definition = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: name.clone(),
                entity_name: entity.name().to_owned(),
                projected_fields: declared.projected_fields().to_vec(),
                org_scope_field: declared.org_scope_field(),
            },
            bundle,
        )
        .map_err(|_| ColumnarRegistrationError::definition(name.clone()))?;
        let spec = ColumnarProjectionSpecV1::for_scalar(&definition, bundle)
            .map_err(|_| ColumnarRegistrationError::definition(name.clone()))?;
        insert_control_binding(
            &mut bindings,
            &mut names,
            &mut sources,
            ColumnarControlBinding {
                name,
                definition,
                spec,
                is_vector: false,
            },
        )?;
    }
    for production in bundle.schema().vector_production_specs() {
        let entity = bundle
            .schema()
            .entity(production.entity())
            .ok_or_else(|| ColumnarRegistrationError::definition("production-vector"))?;
        let vector_field = entity
            .record()
            .field(production.field())
            .ok_or_else(|| ColumnarRegistrationError::definition("production-vector"))?;
        let name = format!("{}.{}", entity.name(), vector_field.name());
        let definition = resolve_vector_registration(bundle, entity, &name)?;
        let spec = ColumnarProjectionSpecV1::for_vector(&definition, production.field(), bundle)
            .map_err(|_| ColumnarRegistrationError::definition(name.clone()))?;
        insert_control_binding(
            &mut bindings,
            &mut names,
            &mut sources,
            ColumnarControlBinding {
                name,
                definition,
                spec,
                is_vector: true,
            },
        )?;
    }
    Ok((bindings, dropped_configured))
}

fn insert_control_binding(
    bindings: &mut Vec<ColumnarControlBinding>,
    names: &mut BTreeSet<String>,
    sources: &mut BTreeSet<Vec<u8>>,
    binding: ColumnarControlBinding,
) -> Result<(), ColumnarRegistrationError> {
    if !names.insert(binding.name.clone())
        || !sources.insert(binding.spec.source().to_canonical_bytes())
    {
        return Err(ColumnarRegistrationError::duplicate_name(binding.name));
    }
    bindings.push(binding);
    Ok(())
}

/// Startup admission uses one completed follower pin for catalog, controls and
/// history. It grants no artifact selection or durable control capability.
pub(crate) fn validate_follower_columnar_admission(
    view: &crate::replication_bootstrap::FollowerReadView,
    projections: &[ConfiguredProjection],
) -> Result<(), ColumnarRegistrationError> {
    let (bindings, dropped_configured) = resolve_columnar_bindings_for_rebind(
        projections,
        view.catalog().map(|active| active.bundle().bundle()),
        view.snapshot(),
    )?;
    if !dropped_configured.is_empty() {
        tracing::warn!(
            dropped_projections = ?dropped_configured,
            "skipping statically configured follower columnar projections incompatible with the active replicated catalog during startup"
        );
    }
    let controls = view
        .snapshot()
        .read_columnar_projection_controls()
        .map_err(|error| ColumnarRegistrationError::control_storage(error, "columnar-control"))?;
    validate_follower_columnar_controls(
        &bindings,
        &controls,
        view.history().lineage().history_incarnation(),
        view.history().tail().frontier().application().map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        ),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FollowerColumnarControlValidationError {
    /// A replicated catalog/spec change has not yet been followed by its
    /// matching replicated `ColumnarProjectionControl` frame.
    SpecLag,
    /// Permanent structural or lineage corruption in replicated controls.
    Integrity,
}

pub(super) fn validate_follower_columnar_controls_classified(
    bindings: &[ColumnarControlBinding],
    controls: &[StoredColumnarProjectionControlV1],
    history_incarnation: u64,
    applied: FrontierPosition,
) -> Result<(), FollowerColumnarControlValidationError> {
    if history_incarnation == 0 || bindings.len() > 256 || controls.len() > 256 {
        return Err(FollowerColumnarControlValidationError::Integrity);
    }
    #[expect(
        clippy::mutable_key_type,
        reason = "Columnar source identity compares immutable lineage and schema IDs or fingerprint; accounting is nonsemantic."
    )]
    let mut by_source = BTreeMap::new();
    for control in controls {
        if by_source.insert(control.source(), control).is_some() {
            return Err(FollowerColumnarControlValidationError::Integrity);
        }
        if !common_control_history_incarnation_matches(control, history_incarnation)
            || [
                control.published(),
                control.candidate(),
                control.predecessor(),
            ]
            .into_iter()
            .flatten()
            .any(|pointer| {
                pointer.frontier() > applied
                    || pointer
                        .snapshot_frontier()
                        .is_some_and(|frontier| frontier > applied)
                    || (pointer.layout() == ColumnarProjectionLayoutV1::V2
                        && pointer.physical_generation_fingerprint()
                            != Some(
                                *PhysicalGenerationFingerprintV1::compute(
                                    pointer.definition_fingerprint(),
                                )
                                .as_bytes(),
                            ))
            })
        {
            return Err(FollowerColumnarControlValidationError::Integrity);
        }
    }
    for binding in bindings {
        let Some(control) = by_source.get(binding.spec.source()) else {
            return Err(FollowerColumnarControlValidationError::SpecLag);
        };
        if !common_control_matches(control, &binding.spec) {
            return Err(FollowerColumnarControlValidationError::SpecLag);
        }
    }
    // A valid source artifact failure is not a failure of independently built
    // follower material. No source generation, frontier or checksum is selected.
    Ok(())
}

pub(super) fn validate_follower_columnar_controls(
    bindings: &[ColumnarControlBinding],
    controls: &[StoredColumnarProjectionControlV1],
    history_incarnation: u64,
    applied: FrontierPosition,
) -> Result<(), ColumnarRegistrationError> {
    validate_follower_columnar_controls_classified(bindings, controls, history_incarnation, applied)
        .map_err(|_| ColumnarRegistrationError::synchronization())
}
