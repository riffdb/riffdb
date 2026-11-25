//! The catalog conversion's intake, preparation and predecessor validation in
//! the conversion host (`ADR-0384` decisions 7 to 9 and steps (i) to (iii) of
//! decision 10).
//!
//! Under the held owner the host accepts exactly the inventories of decision
//! 7: an epoch-1, writer-5 store (v0.2.5) and an epoch-2, writer-1 or
//! writer-2 store (main builds); every other inventory is refused as foreign
//! with no file touched. It then:
//!
//! 1. decides decision 8's eligibility from read transactions and file reads
//!    of the store, its maintenance store and its configured archives, each
//!    refusal typed with a remedy, before any change to markers or logical
//!    content;
//! 2. prepares the store under its markers as found: host-only recovery to the
//!    tail, stub hydration and verification, journal and locator removal in
//!    fixed order, then a directory fsync, each sub-step durable and openable
//!    by the binary that wrote the store;
//! 3. validates the predecessor completely on that store: the ordinary source
//!    validation, the legacy-controls commitment, the hold observation and the
//!    promotion receipt join.
//!
//! The marker floor and the cut that follow are not registered yet, so the
//! run reports the conversion as `prepared` and changes no marker. A dry run
//! does all of this on a copy in a scratch directory and deletes it.
use super::*;
use riffdb_storage_api::{AlphaFormatEpoch, DurableFormatWriter, StorageError, StorageErrorKind};
use riffdb_storage_redb::{
    ConversionArchiveV1, ConversionCatalogV1, ConversionDryRunRefusalV1, ConversionIntakeRefusalV1,
    ConversionPredecessorV1, ConversionStoreV1,
};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// The name the catalog conversion is reported under.
pub(super) const CATALOG_CONVERSION: &str = "catalog-v3";
const DRY_RUN_REPORT_SCHEMA: &str = "riffdbd-storage-conversion-dry-run/v1";

static SCRATCH_LIMIT: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
/// Set by a fixture binary at a chosen edge: from then on the dry run's
/// scratch filesystem has no space left.
static SCRATCH_EXHAUSTED: AtomicBool = AtomicBool::new(false);

/// The scratch space limit a dry run observes: none in a release binary.
fn scratch_limit() -> Option<u64> {
    if SCRATCH_EXHAUSTED.load(std::sync::atomic::Ordering::SeqCst) {
        Some(0)
    } else {
        SCRATCH_LIMIT.get().copied()
    }
}

/// Exhausts the scratch filesystem a fixture binary's dry run observes.
#[cfg(feature = "test-fixtures")]
pub(crate) fn exhaust_scratch() {
    SCRATCH_EXHAUSTED.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Lowers the scratch space a fixture binary's dry run observes.
#[cfg(feature = "test-fixtures")]
pub(crate) fn install_scratch_available_limit(bytes: u64) -> bool {
    SCRATCH_LIMIT.set(bytes).is_ok()
}

/// Which predecessor the inventory names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Predecessor {
    /// Epoch 1, writer 5: v0.2.5.
    EpochOne,
    /// Epoch 2, writer 1 or 2: a main build.
    EpochTwo,
}

fn predecessor(inventory: FormatInventory) -> Option<Predecessor> {
    let identity = match inventory {
        FormatInventory::Classified(RedbDurableFormatPreflight::OpenCurrent) => {
            current_durable_format_manifest().identity()
        }
        FormatInventory::Classified(RedbDurableFormatPreflight::OnlineCompatibleAdvance {
            current,
            ..
        }) => current.identity(),
        FormatInventory::Classified(RedbDurableFormatPreflight::OfflineUpgradeRequired {
            current,
            ..
        }) => current,
        _ => return None,
    };
    let epoch = identity.epoch();
    let writer = identity.writer();
    if epoch == AlphaFormatEpoch::new(1)? && writer == DurableFormatWriter::new(5) {
        Some(Predecessor::EpochOne)
    } else if epoch == AlphaFormatEpoch::new(2)?
        && (writer == DurableFormatWriter::new(1) || writer == DurableFormatWriter::new(2))
    {
        Some(Predecessor::EpochTwo)
    } else {
        None
    }
}

/// Decision 8's refusal, with its fixed reason, remedy and count.
fn intake_refusal(refusal: ConversionIntakeRefusalV1) -> ConversionRefusal {
    use ConversionIntakeRefusalV1 as R;
    match refusal {
        R::AttachedFollower => ConversionRefusal::new(
            "attached_follower",
            "this store is an attached follower and is not converted; empty its data directory and bootstrap it from the converted primary",
        ),
        R::Fenced => ConversionRefusal::new(
            "fenced_store",
            "this store is a fenced former primary whose writes past the fence were never replicated and are abandoned; it is not converted: empty its data directory and bootstrap it from the converted primary",
        ),
        R::LiveRegistrations { count } => ConversionRefusal::new(
            "live_registrations",
            "follower registrations that are not Retired remain; on the old primary list them with `riffdb follower list`, retire each with `riffdb follower retire`, stop it and run the conversion again",
        )
        .with_detail("registrations", count),
        R::LegacyHolds { count } => ConversionRefusal::new(
            "legacy_holds",
            "legacy source holds remain; on the old primary retire every follower with `riffdb follower retire` and let the bootstrap or archive that holds history finish, stop it and run the conversion again",
        )
        .with_detail("holds", count),
        R::ArchiveBehind { unshipped } => ConversionRefusal::new(
            "archive_behind",
            "a configured archive has not shipped the history tail; start the old binary until the archive drains, stop it and run the conversion again",
        )
        .with_detail("unshipped", unshipped),
        R::ProjectionBehind { count } => ConversionRefusal::new(
            "projection_behind",
            "a projection checkpoint is behind the tail; start the old binary until it catches up, or detach that projection with the old binary's `riffdb retention projection-detach`, which the conversion then skips as retention does; then run the conversion again",
        )
        .with_detail("projections", count),
        R::DerivedProviderBehind { count } => ConversionRefusal::new(
            "derived_provider_behind",
            "a derived-provider checkpoint is behind the tail; start the old binary with that provider configured until it catches up, stop it and run the conversion again; the conversion deletes the history it would catch up from",
        )
        .with_detail("providers", count),
        R::OnlineMigrationInFlight => ConversionRefusal::new(
            "online_migration_in_flight",
            "an online contract migration is in flight; complete or abort it on the old binary, stop it and run the conversion again",
        ),
        R::OpenMaintenanceReceipt => ConversionRefusal::new(
            "open_maintenance_receipt",
            "a bootstrap, backup, archive, restore, scrub or offline migration is unfinished; finish or abandon it with the old binary, then run the conversion again",
        ),
        R::UnresolvedPromotionOrFence => ConversionRefusal::new(
            "unresolved_promotion",
            "a promotion operation has no attempt that succeeded or failed closed; retry that operation with the old binary until it does, stop it and run the conversion again",
        ),
        R::PromotionReceiptContradicts => ConversionRefusal::new(
            "promotion_receipt_contradicts",
            "the promotion receipt in the backup root contradicts the store's promotion record; restore the backup root that belongs to this store",
        ),
        R::PromotionReceiptMissing => ConversionRefusal::new(
            "promotion_receipt_missing",
            "the backup root holds no receipt for the store's promotion; restore it, or run again with --accept-missing-promotion-receipt",
        ),
    }
}

fn dry_run_refusal(refusal: ConversionDryRunRefusalV1) -> ConversionRefusal {
    use ConversionDryRunRefusalV1 as R;
    match refusal {
        R::ScratchUnavailable => ConversionRefusal::new(
            "scratch_unavailable",
            "the dry run's scratch directory must be an existing, readable directory",
        ),
        R::ScratchInsideDataDirectory => ConversionRefusal::new(
            "scratch_inside_data_directory",
            "the dry run's scratch directory must be outside the database's data directory",
        ),
        R::ScratchNotEmpty => ConversionRefusal::new(
            "scratch_not_empty",
            "the dry run's scratch directory must be empty",
        ),
        R::InsufficientSpace { required } => ConversionRefusal::new(
            "insufficient_scratch_space",
            "the scratch filesystem lacks the copied store plus the hydration estimate; free that many bytes or choose another scratch directory",
        )
        .with_detail("required_bytes", required),
    }
}

fn fault(error: &StorageError) -> ConversionFault {
    ConversionFault::new(match error.kind() {
        StorageErrorKind::Unavailable => "unavailable",
        StorageErrorKind::CorruptData => "corrupt_data",
        StorageErrorKind::IncompatibleFormat => "incompatible_format",
        StorageErrorKind::LimitExceeded => "limit_exceeded",
        _ => "storage_failure",
    })
}

fn catalog_token(catalog: ConversionCatalogV1) -> &'static str {
    match catalog {
        ConversionCatalogV1::V2 => "v2",
        ConversionCatalogV1::V3 => "v3",
    }
}

/// What a completed intake, preparation and validation established.
struct Prepared {
    predecessor: Option<ConversionPredecessorV1>,
}

impl Run<'_> {
    /// Decision 7 to 10 (iii) on the held store, or on a dry run's copy.
    pub(super) fn catalog_intake(
        &mut self,
        inventory: FormatInventory,
    ) -> Result<String, ConversionStop> {
        let Some(predecessor) = predecessor(inventory) else {
            return Err(self.refused(
                "format",
                FOREIGN_FORMAT,
                Some(inventory),
                RefusedStore::Unchanged,
            ));
        };
        let owner: &RedbMaintenanceStorage = self.owner;
        let Some(scratch) = self.options.dry_run.as_deref() else {
            let store = owner.conversion_store().map_err(|_| {
                self.refused(
                    "intake",
                    STORE_UNREADABLE,
                    Some(inventory),
                    RefusedStore::Unchanged,
                )
            })?;
            let prepared = self.prepare(&store, predecessor, inventory)?;
            return Ok(match prepared.predecessor {
                None => report(self.alias, "none", &[]),
                Some(_) => report(self.alias, "none", &[(CATALOG_CONVERSION, "prepared")]),
            });
        };
        let copy = match owner.begin_conversion_dry_run(scratch, scratch_limit()) {
            Ok(Ok(copy)) => copy,
            Ok(Err(refusal)) => {
                return Err(self.refused(
                    "dry_run",
                    dry_run_refusal(refusal),
                    None,
                    RefusedStore::Unchanged,
                ));
            }
            Err(_) => {
                return Err(self.refused(
                    "dry_run",
                    ConversionRefusal::new(
                        "copy_failed",
                        "the store could not be copied into the scratch directory; the original was not changed",
                    ),
                    None,
                    RefusedStore::Unchanged,
                ));
            }
        };
        edge("copy-written");
        if copy.seal_dry_run_copy().is_err() {
            return Err(self.refused(
                "dry_run",
                ConversionRefusal::new(
                    "copy_failed",
                    "the store could not be copied into the scratch directory; the original was not changed",
                ),
                None,
                RefusedStore::Unchanged,
            ));
        }
        edge("copied");
        let copied = copy.store_bytes();
        let outcome = self
            .prepare(&copy, predecessor, inventory)
            .map(|prepared| (prepared, copy.store_bytes()));
        // A scratch filesystem that ran short during recovery, hydration or
        // any later step fails the dry run with the refusal its space check
        // gives (`ADR-0384` decision 9), whatever the step reported.
        let short = match &outcome {
            Ok(_) | Err(ConversionStop::Unprepared { .. }) => {
                copy.dry_run_space_short(scratch_limit()).ok().flatten()
            }
            Err(_) => None,
        };
        let discarded = copy.discard_copy();
        if let Some(required) = short {
            if discarded.is_err() {
                return Err(ConversionStop::Unprepared {
                    alias: self.alias.clone(),
                    phase: "dry_run_cleanup",
                    fault: ConversionFault::new("unavailable"),
                });
            }
            return Err(self.refused(
                "dry_run",
                dry_run_refusal(ConversionDryRunRefusalV1::InsufficientSpace { required }),
                None,
                RefusedStore::Unchanged,
            ));
        }
        let (prepared, final_bytes) = outcome?;
        if discarded.is_err() {
            return Err(ConversionStop::Unprepared {
                alias: self.alias.clone(),
                phase: "dry_run_cleanup",
                fault: ConversionFault::new("unavailable"),
            });
        }
        let (Ok(copied), Ok(final_bytes)) = (copied, final_bytes) else {
            return Err(ConversionStop::Unprepared {
                alias: self.alias.clone(),
                phase: "dry_run_report",
                fault: ConversionFault::new("unavailable"),
            });
        };
        Ok(dry_run_report(
            self.alias,
            prepared.predecessor,
            copied,
            final_bytes,
        ))
    }

    fn prepare(
        &self,
        store: &ConversionStoreV1<'_>,
        predecessor: Predecessor,
        inventory: FormatInventory,
    ) -> Result<Prepared, ConversionStop> {
        let archives = self
            .archives
            .iter()
            .map(|(repository, backup)| ConversionArchiveV1 { repository, backup })
            .collect::<Vec<_>>();
        let accept = self.options.accept_missing_promotion_receipt;
        let intake = store
            .assess(predecessor == Predecessor::EpochOne, &archives, accept)
            .map_err(|error| {
                self.refused(
                    "intake",
                    if error.kind() == StorageErrorKind::IncompatibleFormat {
                        FOREIGN_FORMAT
                    } else {
                        STORE_UNREADABLE
                    },
                    Some(inventory),
                    RefusedStore::Unchanged,
                )
            })?;
        if let Some(refusal) = intake.refusal {
            return Err(self.refused(
                "intake",
                intake_refusal(refusal),
                None,
                RefusedStore::Unchanged,
            ));
        }
        if intake.catalog == ConversionCatalogV1::V3 {
            // Created under catalog V3: there is nothing to convert.
            return Ok(Prepared { predecessor: None });
        }
        edge("assessed");
        let unprepared = |phase, error: StorageError| ConversionStop::Unprepared {
            alias: self.alias.clone(),
            phase,
            fault: fault(&error),
        };
        store
            .prepare_journal_free(&edge)
            .map_err(|error| unprepared("prepare", error))?;
        edge("prepared");
        let validated = store
            .validate_predecessor(
                self.inputs.clone(),
                Arc::new(AtomicBool::new(false)),
                &archives,
                accept,
            )
            .map_err(|error| unprepared("validate", error))?
            .map_err(|refusal| {
                self.refused(
                    "validation",
                    intake_refusal(refusal),
                    None,
                    RefusedStore::PreparedOnly,
                )
            })?;
        edge("validated");
        Ok(Prepared {
            predecessor: Some(validated),
        })
    }
}

const STORE_UNREADABLE: ConversionRefusal = ConversionRefusal::new(
    "store_unreadable",
    "the store could not be read under the exclusive owner; start it with the binary that wrote it, stop it and run the conversion again",
);

fn dry_run_report(
    alias: &DatabaseAlias,
    predecessor: Option<ConversionPredecessorV1>,
    copied_bytes: u64,
    final_bytes: u64,
) -> String {
    let Some(predecessor) = predecessor else {
        return format!(
            "{{\"schema\":\"{DRY_RUN_REPORT_SCHEMA}\",\"database_alias\":\"{}\",\"catalog\":\"v3\",\"outcome\":\"nothing_to_convert\",\"copied_bytes\":{copied_bytes},\"final_bytes\":{final_bytes}}}",
            alias.as_str()
        );
    };
    let promotion = match predecessor.promotion_receipt_joined {
        None => "none",
        Some(true) => "joined",
        Some(false) => "accepted_missing",
    };
    format!(
        "{{\"schema\":\"{DRY_RUN_REPORT_SCHEMA}\",\"database_alias\":\"{}\",\"catalog\":\"{}\",\"outcome\":\"prepared\",\"copied_bytes\":{copied_bytes},\"final_bytes\":{final_bytes},\"legacy_control_count\":{},\"retired_registrations\":{},\"promotion_receipt\":\"{promotion}\"}}",
        alias.as_str(),
        catalog_token(predecessor.catalog),
        predecessor.legacy_control_count,
        predecessor.retired_policies,
    )
}
