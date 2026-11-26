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
//! 4. raises the marker floor (decision 10 (iv), decision 13): the original
//!    markers saved atomically, the v1 fence, then the final v2 marker;
//! 5. commits the one cut (decision 11), deletes the saved markers, converts
//!    the saga rows and deletes the `.sagalog` (decision 10 (v));
//! 6. validates everything at and above the cut anchor (decision 10 (vi)).
//!
//! A rerun that finds raised markers on a catalog V2 store restores the
//! saved markers in reverse order and repeats from intake; on a converted
//! store it repeats the post-cut steps, each idempotent. A dry run does all
//! of this on a copy in a scratch directory and deletes it.
use super::*;
use riffdb_storage_api::{AlphaFormatEpoch, DurableFormatWriter, StorageError, StorageErrorKind};
use riffdb_storage_redb::{
    ConversionArchiveV1, ConversionCatalogV1, ConversionDryRunRefusalV1, ConversionIntakeRefusalV1,
    ConversionMarkerInventoryV1, ConversionPredecessorV1, ConversionStoreV1, ConvertedRecordsV1,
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

/// What a completed run established: the predecessor its intake validated,
/// when this run validated one, and whether the store is now converted.
struct Prepared {
    predecessor: Option<ConversionPredecessorV1>,
    converted: bool,
    saga_rows: u64,
    records: Option<ConvertedRecordsV1>,
}

impl Run<'_> {
    /// Decision 7 to 10 (iii) on the held store, or on a dry run's copy.
    pub(super) fn catalog_intake(
        &mut self,
        inventory: FormatInventory,
    ) -> Result<String, ConversionStop> {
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
            let prepared = self.run_on(&store, inventory)?;
            return Ok(match prepared.predecessor {
                None if !prepared.converted => report(self.alias, "none", &[]),
                _ => report(self.alias, "raised", &[(CATALOG_CONVERSION, "converted")]),
            });
        };
        if predecessor(inventory).is_none()
            && !matches!(
                self.owner
                    .conversion_store()
                    .and_then(|store| store.conversion_marker_inventory()),
                Ok(ConversionMarkerInventoryV1::PartlyRaised(_)
                    | ConversionMarkerInventoryV1::Raised(_))
            )
        {
            return Err(self.refused(
                "format",
                FOREIGN_FORMAT,
                Some(inventory),
                RefusedStore::Unchanged,
            ));
        }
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
            .run_on(&copy, inventory)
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
        Ok(dry_run_report(self.alias, &prepared, copied, final_bytes))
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
            return Ok(Prepared {
                predecessor: None,
                converted: false,
                saga_rows: 0,
                records: None,
            });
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
            converted: false,
            saga_rows: 0,
            records: None,
        })
    }

    /// The whole conversion on `store`, the held store or a dry run's copy,
    /// from whichever inventory decision 13 lets a run or rerun find.
    fn run_on(
        &self,
        store: &ConversionStoreV1<'_>,
        inventory: FormatInventory,
    ) -> Result<Prepared, ConversionStop> {
        let unprepared = |phase, error: StorageError| ConversionStop::Unprepared {
            alias: self.alias.clone(),
            phase,
            fault: fault(&error),
        };
        let foreign = || {
            self.refused(
                "format",
                FOREIGN_FORMAT,
                Some(inventory),
                RefusedStore::Unchanged,
            )
        };
        let mut inventory = inventory;
        match store.conversion_marker_inventory() {
            Ok(ConversionMarkerInventoryV1::Original(_)) => {}
            Ok(
                found @ (ConversionMarkerInventoryV1::PartlyRaised(_)
                | ConversionMarkerInventoryV1::Raised(_)),
            ) => {
                // The markers were changed by an earlier run, and its cut may
                // have committed: a failure here leaves the store partly
                // converted, never "no marker was changed".
                let catalog = store.conversion_catalog().map_err(|error| {
                    self.interrupted("marker", CATALOG_CONVERSION, fault(&error), false)
                })?;
                match (catalog, found) {
                    (ConversionCatalogV1::V3, ConversionMarkerInventoryV1::Raised(_)) => {
                        return self.after_cut(store, None);
                    }
                    (ConversionCatalogV1::V2, found)
                        if found != ConversionMarkerInventoryV1::Raised(None) =>
                    {
                        // Decision 10 (iv): a rerun on a catalog V2 store
                        // restores the saved markers and repeats (i) to (iii).
                        // The restore is several file steps, so a failure
                        // part-way leaves the fence or a raised marker: the
                        // store stays partly converted until a rerun.
                        store.restore_conversion_marker(&edge).map_err(|error| {
                            self.interrupted(
                                "marker_restore",
                                CATALOG_CONVERSION,
                                fault(&error),
                                false,
                            )
                        })?;
                        edge("restored");
                        inventory = decide_inventory(store.database_path()).map_err(|refusal| {
                            self.refused("format", refusal, None, RefusedStore::Unchanged)
                        })?;
                    }
                    _ => return Err(foreign()),
                }
            }
            Ok(_) => return Err(foreign()),
            Err(error) => return Err(unprepared("marker", error)),
        }
        let Some(predecessor) = predecessor(inventory) else {
            return Err(foreign());
        };
        let prepared = self.prepare(store, predecessor, inventory)?;
        let Some(validated) = prepared.predecessor else {
            return Ok(prepared);
        };
        // Decision 10 (iv): the marker floor, after every step that may still
        // refuse with the store unchanged.
        if let Err(error) = store.raise_conversion_marker(&edge) {
            let restored = store.restore_conversion_marker(&edge).is_ok();
            return Err(self.interrupted("marker", CATALOG_CONVERSION, fault(&error), restored));
        }
        // Decision 11: the one cut. A failure before it commits restores the
        // markers; no row has changed.
        if let Err(error) = store.commit_conversion_cut(&validated, &edge) {
            let restored = store.conversion_catalog().ok() == Some(ConversionCatalogV1::V2)
                && store.restore_conversion_marker(&edge).is_ok();
            return Err(self.interrupted("cut", CATALOG_CONVERSION, fault(&error), restored));
        }
        self.after_cut(store, Some(validated))
    }

    /// Decision 10 (iv) to (vi) after the cut, each step idempotent: the
    /// saved markers deleted, the saga rows converted and the `.sagalog`
    /// deleted, then the complete validation at and above the anchor.
    fn after_cut(
        &self,
        store: &ConversionStoreV1<'_>,
        predecessor: Option<ConversionPredecessorV1>,
    ) -> Result<Prepared, ConversionStop> {
        // The cut has committed: a failure leaves a partly converted store
        // that only a rerun of this binary completes.
        let unprepared = |phase, error: StorageError| {
            self.interrupted(phase, CATALOG_CONVERSION, fault(&error), false)
        };
        store
            .remove_saved_original_marker()
            .map_err(|error| unprepared("marker", error))?;
        edge("original-removed");
        let saga_rows = store
            .convert_sagas_after_cut(&edge)
            .map_err(|error| unprepared("sagas", error))?;
        store
            .validate_converted(self.inputs.clone(), Arc::new(AtomicBool::new(false)))
            .map_err(|error| unprepared("validate_converted", error))?;
        edge("converted-validated");
        // Decision 12: the retirement, after (vi), with the receipt join
        // repeated against the maintenance store.
        match store
            .retire_converted_promotion(self.options.accept_missing_promotion_receipt, &edge)
            .map_err(|error| unprepared("promotion_retirement", error))?
        {
            Ok(_) => edge("promotion-retired"),
            Err(refusal) => {
                return Err(self.refused(
                    "promotion_retirement",
                    post_cut_refusal(refusal),
                    None,
                    RefusedStore::CutCommitted,
                ));
            }
        }
        let records = store
            .converted_records()
            .map_err(|error| unprepared("records", error))?;
        Ok(Prepared {
            predecessor,
            converted: true,
            saga_rows,
            records: Some(records),
        })
    }
}

/// Decision 10's post-cut receipt refusals: once the cut has committed the
/// old binary no longer opens the store, so its backup is the remedy.
fn post_cut_refusal(refusal: ConversionIntakeRefusalV1) -> ConversionRefusal {
    match refusal {
        ConversionIntakeRefusalV1::PromotionReceiptMissing => ConversionRefusal::new(
            "promotion_receipt_missing",
            "the committed promotion's receipt is gone from the maintenance store; rerun with --accept-missing-promotion-receipt to record its loss, or restore the verified backup taken with the old binary before the conversion",
        ),
        _ => ConversionRefusal::new(
            "promotion_receipt_contradicts",
            "the maintenance store's promotion receipt contradicts the committed promotion; restore the verified backup taken with the old binary before the conversion, with the backup root that belongs to it",
        ),
    }
}

const STORE_UNREADABLE: ConversionRefusal = ConversionRefusal::new(
    "store_unreadable",
    "the store could not be read under the exclusive owner; start it with the binary that wrote it, stop it and run the conversion again",
);

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

/// Decision 9's report: the outcome, the sizes, the counts and the exact
/// records the real run writes, which the copy's run wrote byte for byte.
fn dry_run_report(
    alias: &DatabaseAlias,
    prepared: &Prepared,
    copied_bytes: u64,
    final_bytes: u64,
) -> String {
    let Some(records) = prepared.records.as_ref() else {
        return format!(
            "{{\"schema\":\"{DRY_RUN_REPORT_SCHEMA}\",\"database_alias\":\"{}\",\"catalog\":\"v3\",\"outcome\":\"nothing_to_convert\",\"copied_bytes\":{copied_bytes},\"final_bytes\":{final_bytes}}}",
            alias.as_str()
        );
    };
    let predecessor = match &prepared.predecessor {
        None => String::from("\"catalog\":\"v3\""),
        Some(predecessor) => format!(
            "\"catalog\":\"{}\",\"legacy_control_count\":{},\"retired_registrations\":{},\"promotion_receipt\":\"{}\"",
            catalog_token(predecessor.catalog),
            predecessor.legacy_control_count,
            predecessor.retired_policies,
            match predecessor.promotion_receipt_joined {
                None => "none",
                Some(true) => "joined",
                Some(false) => "accepted_missing",
            },
        ),
    };
    let retirement = records
        .retirement
        .as_deref()
        .map_or_else(|| String::from("null"), |row| format!("\"{}\"", hex(row)));
    format!(
        "{{\"schema\":\"{DRY_RUN_REPORT_SCHEMA}\",\"database_alias\":\"{}\",\"outcome\":\"converted\",\"copied_bytes\":{copied_bytes},\"final_bytes\":{final_bytes},{predecessor},\"saga_rows\":{},\"cut_receipt\":\"{}\",\"retirement\":{retirement}}}",
        alias.as_str(),
        prepared.saga_rows,
        hex(&records.cut_receipt),
    )
}
