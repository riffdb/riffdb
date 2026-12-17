//! One attempt's bookkeeping: registration before any machine, machine
//! lifetimes, phases and their deadlines, the teardown rule, role changes,
//! host validity, and the sealed receipt (ADR-0386 decisions 2 to 4,
//! ADR-0385 decision 18).
//!
//! An attempt directory holds the frozen `manifest.json`, `catalog.json`,
//! `schedule.json`, and `topology-shape.json`, the `provider.json` summary,
//! `actions.jsonl`, `observations.jsonl`, the `history/` files, and finally
//! `receipt.json` and `verdict.json`; a campaign's directory also holds its
//! shake-down attempt under `shake-down/`. [`validate_directory`] re-derives
//! a receipt's classification from exactly those files, the ledger, and the
//! repository's `work_packages.yaml` at the receipt's source revision.

use super::action::{ActionLog, ActionResult};
use super::budget::{Lifetime, Phase, deadline_ms, teardown_due};
use super::catalog::Catalog;
use super::evidence::HistoryFacts;
use super::host::{CpuCounters, HostValidity};
use super::ledger::{Frozen, Ledger, LedgerOutcome};
use super::manifest::Manifest;
use super::observation::{Observation, ObservationLog};
use super::provider::{ProviderKind, ProviderMachine, ProviderSummary, Provisioning};
use super::receipt::{
    Bindings, HistorySummary, PhaseRecord, Receipt, Role, RoleChange, Source, Stop, StopReason,
    history_sha256,
};
use super::schedule::Schedule;
use super::topology::Topology;
use super::validate::{HistoryInput, Inputs, ShakeDownEvidence, Verdict, validate};
use super::{
    Loaded, PROVIDER_SCHEMA, RECEIPT_SCHEMA, canonical_bytes, load, sha256_hex, write_durably,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Unix milliseconds now.
#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The attempt directory's fixed file names.
pub mod files {
    /// The frozen manifest.
    pub const MANIFEST: &str = "manifest.json";
    /// The frozen catalog.
    pub const CATALOG: &str = "catalog.json";
    /// The frozen schedule.
    pub const SCHEDULE: &str = "schedule.json";
    /// The topology's shape.
    pub const TOPOLOGY_SHAPE: &str = "topology-shape.json";
    /// The provider summary.
    pub const PROVIDER: &str = "provider.json";
    /// The action results.
    pub const ACTIONS: &str = "actions.jsonl";
    /// The node observations.
    pub const OBSERVATIONS: &str = "observations.jsonl";
    /// The history files' directory.
    pub const HISTORY: &str = "history";
    /// The receipt.
    pub const RECEIPT: &str = "receipt.json";
    /// The validator's verdict at publication.
    pub const VERDICT: &str = "verdict.json";
    /// A campaign's shake-down attempt directory.
    pub const SHAKE_DOWN: &str = "shake-down";
}

/// The largest `work_packages.yaml` read from the repository.
pub const MAX_WORK_PACKAGES_BYTES: u64 = 16 << 20;

/// Whether `revision` is a full 40-digit lowercase hex commit name.
#[must_use]
pub fn is_revision(revision: &str) -> bool {
    revision.len() == 40
        && revision
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Runs `git -C repository args`, reading at most `max` bytes of output.
///
/// The repository is read as its objects are: replace refs are ignored
/// (`--no-replace-objects`), grafts are disabled, and every inherited `GIT_*`
/// variable (`GIT_DIR`, `GIT_OBJECT_DIRECTORY`,
/// `GIT_ALTERNATE_OBJECT_DIRECTORIES`, `GIT_REPLACE_REF_BASE`, ...) is
/// cleared, so the caller's environment cannot redirect what is read.
pub(crate) fn git(repository: &Path, args: &[&str], max: u64) -> io::Result<Vec<u8>> {
    use std::io::Read as _;
    use std::process::{Command, Stdio};
    let mut command = Command::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(&name);
        }
    }
    let mut child = command
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_GRAFT_FILE", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .arg("--no-replace-objects")
        .arg("-C")
        .arg(repository)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut bytes = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        stdout.take(max + 1).read_to_end(&mut bytes)?;
    }
    if bytes.len() as u64 > max {
        let _ = child.kill();
        let _ = child.wait();
        return Err(super::invalid("git output exceeds its bound"));
    }
    if !child.wait()?.success() {
        return Err(super::invalid("git refused the request"));
    }
    Ok(bytes)
}

/// The packages closed in the repository's `work_packages.yaml` at
/// `revision` (ADR-0385 decision 9): read from git, never from a file the
/// caller names, and only for a revision that is an ancestor of the
/// repository's `HEAD`.
///
/// # Errors
///
/// Fails if the revision is malformed or not an ancestor of `HEAD`, git
/// cannot show the file, or it exceeds its bound.
pub fn closed_packages_at(repository: &Path, revision: &str) -> io::Result<BTreeSet<String>> {
    if !is_revision(revision) {
        return Err(super::invalid(
            "the source revision is not a full commit name",
        ));
    }
    // The revision is reachable from the repository's history: an
    // unreachable or dangling commit could carry any package table.
    git(
        repository,
        &["merge-base", "--is-ancestor", revision, "HEAD"],
        1 << 10,
    )
    .map_err(|_| {
        super::invalid("the receipt's source revision is not an ancestor of the repository's HEAD")
    })?;
    let spec = format!("{revision}:work_packages.yaml");
    let bytes = git(repository, &["show", &spec], MAX_WORK_PACKAGES_BYTES)?;
    let text =
        String::from_utf8(bytes).map_err(|_| super::invalid("work_packages.yaml is not UTF-8"))?;
    Ok(super::catalog::closed_packages(&text))
}

/// The largest tracked-file listing read from the repository.
pub const MAX_LISTING_BYTES: u64 = 16 << 20;

/// Every file the repository tracks, under `repository`.
///
/// # Errors
///
/// Fails if git cannot list them, or the listing exceeds its bound.
pub fn tracked_files(repository: &Path) -> io::Result<Vec<PathBuf>> {
    let listing = git(repository, &["ls-files", "-z"], MAX_LISTING_BYTES)?;
    listing
        .split(|b| *b == 0)
        .filter(|name| !name.is_empty())
        .map(|name| {
            std::str::from_utf8(name)
                .map(|name| repository.join(name))
                .map_err(|_| super::invalid("a tracked file name is not UTF-8"))
        })
        .collect()
}

/// The repository's checked-out revision, refusing a tree with any change
/// or untracked file.
///
/// # Errors
///
/// Fails if git cannot answer, or the tree is not clean.
pub fn clean_revision(repository: &Path) -> io::Result<String> {
    let status = git(repository, &["status", "--porcelain"], 1 << 20)?;
    if !status.is_empty() {
        return Err(super::invalid("the source tree is not clean"));
    }
    let head = git(repository, &["rev-parse", "HEAD"], 128)?;
    let revision = String::from_utf8_lossy(&head).trim().to_owned();
    if !is_revision(&revision) {
        return Err(super::invalid("git named no full commit"));
    }
    Ok(revision)
}

/// A running attempt.
pub struct Attempt {
    dir: PathBuf,
    ledger: PathBuf,
    attempt: u32,
    manifest: Loaded<Manifest>,
    topology: Topology,
    machines: BTreeMap<String, Lifetime>,
    phases: Vec<PhaseRecord>,
    roles: Vec<RoleChange>,
    stop: Option<Stop>,
    preflight: Option<CpuCounters>,
    actions: ActionLog,
    observations: ObservationLog,
}

impl Attempt {
    /// Freezes the documents into `dir`, registers the attempt in the
    /// ledger, and opens its logs. No machine may exist before this
    /// returns.
    ///
    /// # Errors
    ///
    /// Fails if `dir` is not empty, a document is inconsistent, or the
    /// ledger cannot be written.
    pub fn begin(
        dir: &Path,
        ledger: &Path,
        manifest: &Manifest,
        catalog: &Catalog,
        schedule: &Schedule,
        topology: &Topology,
        maintainer_approval: Option<String>,
    ) -> io::Result<Self> {
        Self::begin_inner(
            dir,
            ledger,
            manifest,
            catalog,
            schedule,
            topology,
            maintainer_approval,
            None,
        )
    }

    /// Freezes the documents into `dir` against an attempt already registered
    /// in `ledger` before cloud machines were provisioned (`END-025`).
    ///
    /// # Errors
    ///
    /// Fails if `dir` is not empty, a document is inconsistent, or the
    /// pre-registered ledger entry does not match these exact frozen documents.
    pub fn begin_pre_registered(
        dir: &Path,
        ledger: &Path,
        attempt: u32,
        manifest: &Manifest,
        catalog: &Catalog,
        schedule: &Schedule,
        topology: &Topology,
    ) -> io::Result<Self> {
        Self::begin_inner(
            dir,
            ledger,
            manifest,
            catalog,
            schedule,
            topology,
            None,
            Some(attempt),
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "shared Attempt::begin initializer"
    )]
    fn begin_inner(
        dir: &Path,
        ledger: &Path,
        manifest: &Manifest,
        catalog: &Catalog,
        schedule: &Schedule,
        topology: &Topology,
        maintainer_approval: Option<String>,
        pre_registered_attempt: Option<u32>,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        if fs::read_dir(dir)?.next().is_some() {
            return Err(super::invalid("the attempt directory is not empty"));
        }
        let catalog_bytes = canonical_bytes(catalog)?;
        let manifest_bytes = canonical_bytes(manifest)?;
        let schedule_bytes = canonical_bytes(schedule)?;
        let loaded_manifest = super::parse::<Manifest>(&manifest_bytes)?;
        let loaded_catalog = super::parse::<Catalog>(&catalog_bytes)?;
        let shape = topology.shape();
        let mut findings = loaded_manifest.document.findings(&shape);
        findings.extend(loaded_catalog.document.findings());
        findings.extend(schedule.findings(
            &loaded_manifest.document,
            &loaded_manifest.sha256,
            &loaded_catalog.document,
            &loaded_catalog.sha256,
            &shape,
        ));
        if manifest.catalog_sha256 != loaded_catalog.sha256 {
            findings.push(super::Finding::new(
                super::FindingCode::DigestMismatch,
                "the manifest binds another catalog",
            ));
        }
        if !findings.is_empty() {
            return Err(io::Error::other(format!(
                "the frozen documents are inconsistent: {:?}",
                findings.iter().map(|f| f.code).collect::<Vec<_>>()
            )));
        }
        write_durably(&dir.join(files::CATALOG), &catalog_bytes)?;
        write_durably(&dir.join(files::MANIFEST), &manifest_bytes)?;
        write_durably(&dir.join(files::SCHEDULE), &schedule_bytes)?;
        write_durably(&dir.join(files::TOPOLOGY_SHAPE), &canonical_bytes(&shape)?)?;
        fs::create_dir_all(dir.join(files::HISTORY))?;
        let frozen = Frozen {
            manifest_sha256: loaded_manifest.sha256.clone(),
            catalog_sha256: loaded_catalog.sha256.clone(),
            schedule_sha256: sha256_hex(&schedule_bytes),
        };
        let attempt_number = if let Some(expected) = pre_registered_attempt {
            let loaded = Ledger::load_or_empty(ledger)?;
            let entry = loaded
                .entries
                .iter()
                .find(|e| e.attempt == expected)
                .ok_or_else(|| super::invalid("the pre-registered attempt is missing"))?;
            if entry.kind != manifest.kind
                || entry.candidate_sha256 != manifest.release_candidate.artifact_sha256
                || entry.frozen != frozen
                || entry.outcome.is_some()
            {
                return Err(super::invalid(
                    "the pre-registered ledger entry does not match the frozen documents",
                ));
            }
            expected
        } else {
            let entry = Ledger::register(
                ledger,
                manifest.kind,
                &manifest.release_candidate.artifact_sha256,
                frozen,
                now_ms(),
                maintainer_approval,
            )?;
            entry.attempt
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            ledger: ledger.to_path_buf(),
            attempt: attempt_number,
            manifest: loaded_manifest,
            topology: topology.clone(),
            machines: BTreeMap::new(),
            phases: Vec::new(),
            roles: Vec::new(),
            stop: None,
            preflight: None,
            actions: ActionLog::create(&dir.join(files::ACTIONS))?,
            observations: ObservationLog::create(&dir.join(files::OBSERVATIONS))?,
        })
    }

    /// The ledger's attempt number.
    #[must_use]
    pub const fn number(&self) -> u32 {
        self.attempt
    }

    /// The attempt directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The history directory.
    #[must_use]
    pub fn history_dir(&self) -> PathBuf {
        self.dir.join(files::HISTORY)
    }

    /// The frozen manifest.
    #[must_use]
    pub const fn manifest(&self) -> &Manifest {
        &self.manifest.document
    }

    /// Records the host preflight, before the first machine.
    pub fn preflight(&mut self, counters: CpuCounters) {
        self.preflight = Some(counters);
    }

    /// Records that `machine` was created now.
    ///
    /// # Errors
    ///
    /// Fails if the topology does not name the machine.
    pub fn machine_created(&mut self, machine: &str) -> io::Result<()> {
        if self.topology.machine(machine).is_none() {
            return Err(super::invalid("an undeclared machine"));
        }
        self.machines.entry(machine.to_owned()).or_insert(Lifetime {
            created_ms: now_ms(),
            deleted_ms: None,
        });
        Ok(())
    }

    /// Records that `machine` was deleted now.
    pub fn machine_deleted(&mut self, machine: &str) {
        if let Some(lifetime) = self.machines.get_mut(machine)
            && lifetime.deleted_ms.is_none()
        {
            lifetime.deleted_ms = Some(now_ms());
        }
    }

    /// Machines created and not yet deleted.
    #[must_use]
    pub fn live_machines(&self) -> Vec<String> {
        self.machines
            .iter()
            .filter(|(_, l)| l.deleted_ms.is_none())
            .map(|(m, _)| m.clone())
            .collect()
    }

    fn attempt_start(&self) -> u64 {
        self.machines
            .values()
            .map(|l| l.created_ms)
            .min()
            .unwrap_or_else(now_ms)
    }

    /// Starts `phase` now.
    pub fn phase_started(&mut self, phase: Phase) {
        self.phases.push(PhaseRecord {
            phase,
            started_ms: now_ms(),
            ended_ms: None,
        });
    }

    /// Ends `phase` now.
    pub fn phase_ended(&mut self, phase: Phase) {
        if let Some(record) = self
            .phases
            .iter_mut()
            .rev()
            .find(|p| p.phase == phase && p.ended_ms.is_none())
        {
            record.ended_ms = Some(now_ms());
        }
    }

    /// The deadline of the running `phase`, Unix milliseconds.
    #[must_use]
    pub fn deadline(&self, phase: Phase) -> Option<u64> {
        let budget = self.manifest.document.phase(phase)?;
        let record = self.phases.iter().rev().find(|p| p.phase == phase)?;
        Some(deadline_ms(budget, self.attempt_start(), record.started_ms))
    }

    /// Whether the attempt must stop and tear down now: a running phase is
    /// past its deadline, or used machine time plus the deletion time of
    /// every live machine reaches the ceiling.
    #[must_use]
    pub fn must_tear_down(&self, deletion_ms_per_machine: u64) -> bool {
        let now = now_ms();
        let lifetimes = self.machines.values().copied().collect::<Vec<_>>();
        let over_ceiling = teardown_due(
            &lifetimes,
            now,
            deletion_ms_per_machine,
            self.manifest.document.ceiling_machine_minutes,
        );
        let late = self
            .phases
            .iter()
            .filter(|p| p.ended_ms.is_none())
            .any(|p| self.deadline(p.phase).is_some_and(|d| now >= d));
        over_ceiling || late
    }

    /// Records a role change now.
    pub fn role(&mut self, slot: &str, role: Role) {
        if self.roles.len() < super::receipt::MAX_ROLE_CHANGES {
            self.roles.push(RoleChange {
                slot: slot.into(),
                role,
                at_ms: now_ms(),
            });
        }
    }

    /// Records an early stop now, once.
    pub fn stop(&mut self, reason: StopReason, phase: Phase) {
        if self.stop.is_none() {
            self.stop = Some(Stop {
                reason,
                phase,
                at_ms: now_ms(),
            });
        }
    }

    /// Whether the attempt has stopped early.
    #[must_use]
    pub const fn stopped(&self) -> Option<Stop> {
        self.stop
    }

    /// The attempt's registered number in its ledger.
    #[must_use]
    pub const fn attempt_number(&self) -> u32 {
        self.attempt
    }

    /// Recorded phases so far.
    #[must_use]
    pub fn recorded_phases(&self) -> &[PhaseRecord] {
        &self.phases
    }

    /// Recorded role transitions so far.
    #[must_use]
    pub fn recorded_roles(&self) -> &[RoleChange] {
        &self.roles
    }

    /// Appends one action result.
    ///
    /// # Errors
    ///
    /// Fails if the result is malformed or cannot be written.
    pub fn action(&mut self, result: &ActionResult) -> io::Result<()> {
        self.actions.append(result)
    }

    /// Appends one observation.
    ///
    /// # Errors
    ///
    /// Fails if the observation is unsafe or cannot be written.
    pub fn observe(&mut self, observation: &Observation) -> io::Result<()> {
        self.observations.append(observation)
    }

    /// Seals the attempt: writes the provider summary of a local attempt,
    /// derives the history summary and coverage, publishes the receipt with
    /// the validator's derived class, records the outcome in the ledger, and
    /// returns the verdict. A receipt the validator rejects is still written
    /// (claiming `interrupted`) with its findings, and the error names them.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be written or read, or the validator rejects
    /// the receipt.
    pub fn seal(
        self,
        source: Source,
        postflight: Option<CpuCounters>,
        repository: &Path,
    ) -> io::Result<Verdict> {
        // A campaign binds the shake-down receipt it carries; the validator
        // resolves and validates it.
        let shake_down = self.dir.join(files::SHAKE_DOWN).join(files::RECEIPT);
        let shake_down_receipt_sha256 = if fs::symlink_metadata(&shake_down).is_ok() {
            Some(sha256_hex(&super::read_bounded(&shake_down)?))
        } else {
            None
        };
        let provider = ProviderSummary {
            schema: PROVIDER_SCHEMA.into(),
            provider: ProviderKind::Local,
            export_sha256: sha256_hex(&canonical_bytes(&self.machines_export())?),
            machines: self
                .topology
                .machines
                .iter()
                .filter_map(|m| {
                    self.machines.get(&m.machine).map(|l| ProviderMachine {
                        machine: m.machine.clone(),
                        role: m.role,
                        shape: m.shape.clone(),
                        provisioning: Provisioning::Local,
                        created_ms: l.created_ms,
                        deleted_ms: l.deleted_ms,
                    })
                })
                .collect(),
        };
        write_durably(
            &self.dir.join(files::PROVIDER),
            &canonical_bytes(&provider)?,
        )?;
        let host_validity = self
            .topology
            .machines
            .iter()
            .filter_map(|m| {
                self.preflight.clone().map(|preflight| HostValidity {
                    machine: m.machine.clone(),
                    preflight,
                    postflight: postflight.clone(),
                    interfering_processes: 0,
                })
            })
            .collect::<Vec<_>>();
        let receipt = Receipt {
            schema: RECEIPT_SCHEMA.into(),
            kind: self.manifest.document.kind,
            attempt: self.attempt,
            source,
            candidate: self.manifest.document.release_candidate.clone(),
            bindings: Bindings {
                manifest_sha256: String::new(),
                catalog_sha256: String::new(),
                schedule_sha256: String::new(),
                topology_shape_sha256: String::new(),
                provider_summary_sha256: String::new(),
                action_results_sha256: String::new(),
                observations_sha256: String::new(),
                history_sha256: String::new(),
            },
            checker: crate::history::CHECKER.into(),
            shake_down_receipt_sha256,
            host_validity,
            // No independent host record exists yet (WP-975).
            host_record: None,
            phases: self.phases.clone(),
            roles: self.roles.clone(),
            // Derived from the history in `publish`, never recorded here.
            history_phase: None,
            measured: Vec::new(),
            history: HistorySummary {
                checker: crate::history::CHECKER.into(),
                operations: 0,
                passed: false,
                counts: BTreeMap::new(),
                first_violation: None,
                excerpt: Vec::new(),
            },
            scenarios: Vec::new(),
            stop: self.stop,
            classification: super::validate::Classification::Interrupted,
            partial_cause: None,
            findings: Vec::new(),
        };
        publish(&self.dir, &self.ledger, receipt, repository, self.attempt)
    }

    /// Seals a cloud calibration or campaign attempt using provider-exported
    /// machine records (`ProviderKind::Gce`), per-machine host validity, and
    /// an independent host record binding (ADR-0386 d4, ADR-0385 d18).
    ///
    /// # Errors
    ///
    /// Fails if writing the provider summary or receipt fails, or the
    /// validator rejects the receipt.
    pub fn seal_cloud(
        self,
        source: Source,
        provider: ProviderSummary,
        host_validity: Vec<HostValidity>,
        host_record: Option<super::receipt::HostRecordBinding>,
        repository: &Path,
    ) -> io::Result<Verdict> {
        let shake_down = self.dir.join(files::SHAKE_DOWN).join(files::RECEIPT);
        let shake_down_receipt_sha256 = if fs::symlink_metadata(&shake_down).is_ok() {
            Some(sha256_hex(&super::read_bounded(&shake_down)?))
        } else {
            None
        };
        write_durably(
            &self.dir.join(files::PROVIDER),
            &canonical_bytes(&provider)?,
        )?;
        let receipt = Receipt {
            schema: RECEIPT_SCHEMA.into(),
            kind: self.manifest.document.kind,
            attempt: self.attempt,
            source,
            candidate: self.manifest.document.release_candidate.clone(),
            bindings: Bindings {
                manifest_sha256: String::new(),
                catalog_sha256: String::new(),
                schedule_sha256: String::new(),
                topology_shape_sha256: String::new(),
                provider_summary_sha256: String::new(),
                action_results_sha256: String::new(),
                observations_sha256: String::new(),
                history_sha256: String::new(),
            },
            checker: crate::history::CHECKER.into(),
            shake_down_receipt_sha256,
            host_validity,
            host_record,
            phases: self.phases.clone(),
            roles: self.roles.clone(),
            history_phase: None,
            measured: Vec::new(),
            history: HistorySummary {
                checker: crate::history::CHECKER.into(),
                operations: 0,
                passed: false,
                counts: BTreeMap::new(),
                first_violation: None,
                excerpt: Vec::new(),
            },
            scenarios: Vec::new(),
            stop: self.stop,
            classification: super::validate::Classification::Interrupted,
            partial_cause: None,
            findings: Vec::new(),
        };
        publish(&self.dir, &self.ledger, receipt, repository, self.attempt)
    }

    fn machines_export(&self) -> BTreeMap<String, (u64, Option<u64>)> {
        self.machines
            .iter()
            .map(|(m, l)| (m.clone(), (l.created_ms, l.deleted_ms)))
            .collect()
    }
}

/// Seals a cloud attempt directory produced by a remote `cloud-worker` on `m5`
/// after the outer orchestrator deletes the cloud VMs and exports the provider
/// operation records and independent host record (ADR-0386 d4, ADR-0385 d18).
///
/// # Errors
///
/// Fails if writing the provider summary or receipt fails, or the validator
/// rejects the receipt.
#[allow(clippy::too_many_arguments, reason = "one cloud seal boundary")]
pub fn seal_cloud_directory(
    dir: &Path,
    ledger: &Path,
    attempt: u32,
    phases: Vec<PhaseRecord>,
    roles: Vec<RoleChange>,
    stop: Option<Stop>,
    source: Source,
    provider: ProviderSummary,
    host_validity: Vec<HostValidity>,
    host_record: Option<super::receipt::HostRecordBinding>,
    repository: &Path,
) -> io::Result<Verdict> {
    let manifest: Loaded<Manifest> = load(&dir.join(files::MANIFEST))?;
    let shake_down = dir.join(files::SHAKE_DOWN).join(files::RECEIPT);
    let shake_down_receipt_sha256 = if fs::symlink_metadata(&shake_down).is_ok() {
        Some(sha256_hex(&super::read_bounded(&shake_down)?))
    } else {
        None
    };
    write_durably(&dir.join(files::PROVIDER), &canonical_bytes(&provider)?)?;
    let receipt = Receipt {
        schema: RECEIPT_SCHEMA.into(),
        kind: manifest.document.kind,
        attempt,
        source,
        candidate: manifest.document.release_candidate,
        bindings: Bindings {
            manifest_sha256: String::new(),
            catalog_sha256: String::new(),
            schedule_sha256: String::new(),
            topology_shape_sha256: String::new(),
            provider_summary_sha256: String::new(),
            action_results_sha256: String::new(),
            observations_sha256: String::new(),
            history_sha256: String::new(),
        },
        checker: crate::history::CHECKER.into(),
        shake_down_receipt_sha256,
        host_validity,
        host_record,
        phases,
        roles,
        history_phase: None,
        measured: Vec::new(),
        history: HistorySummary {
            checker: crate::history::CHECKER.into(),
            operations: 0,
            passed: false,
            counts: BTreeMap::new(),
            first_violation: None,
            excerpt: Vec::new(),
        },
        scenarios: Vec::new(),
        stop,
        classification: super::validate::Classification::Interrupted,
        partial_cause: None,
        findings: Vec::new(),
    };
    publish(dir, ledger, receipt, repository, attempt)
}

/// Binds every file of `dir` into `receipt`, derives its history summary,
/// coverage, and class, writes the receipt and verdict, and records the
/// outcome in the ledger.
fn publish(
    dir: &Path,
    ledger: &Path,
    mut receipt: Receipt,
    repository: &Path,
    attempt: u32,
) -> io::Result<Verdict> {
    let manifest: Loaded<Manifest> = load(&dir.join(files::MANIFEST))?;
    let catalog: Loaded<Catalog> = load(&dir.join(files::CATALOG))?;
    let schedule: Loaded<Schedule> = load(&dir.join(files::SCHEDULE))?;
    // The documents are the ones frozen at registration, or nothing is
    // published.
    let frozen = Ledger::load_or_empty(ledger)?
        .entry(attempt)
        .map(|e| e.frozen.clone())
        .ok_or_else(|| super::invalid("the attempt is not in the ledger"))?;
    if frozen.manifest_sha256 != manifest.sha256
        || frozen.catalog_sha256 != catalog.sha256
        || frozen.schedule_sha256 != schedule.sha256
    {
        return Err(super::invalid(
            "a document differs from the one the attempt froze at registration",
        ));
    }
    let topology: Loaded<Topology> = load(&dir.join(files::TOPOLOGY_SHAPE))?;
    let provider: Loaded<ProviderSummary> = load(&dir.join(files::PROVIDER))?;
    let (actions, actions_sha) = super::action::read(&dir.join(files::ACTIONS))?;
    let (_, observations_sha) = super::observation::read(&dir.join(files::OBSERVATIONS))?;
    let history = history_files(dir)?;
    let scratch = dir.join("scratch");
    fs::create_dir_all(&scratch)?;
    receipt.bindings = Bindings {
        manifest_sha256: manifest.sha256.clone(),
        catalog_sha256: catalog.sha256.clone(),
        schedule_sha256: schedule.sha256.clone(),
        topology_shape_sha256: topology.document.shape_sha256(),
        provider_summary_sha256: provider.sha256.clone(),
        action_results_sha256: actions_sha,
        observations_sha256: observations_sha,
        history_sha256: history_sha256(&history)?,
    };
    receipt.history = HistorySummary::of(&crate::history::check_complete(
        &history,
        &scratch,
        &manifest.document.checker_config(),
    )?);
    receipt.scenarios = super::action::coverage(&catalog.document, &schedule.document, &actions);
    let facts = HistoryFacts::scan(&history, &manifest.document)?;
    receipt.measured = facts.measured(&manifest.document);
    receipt.history_phase = facts
        .history_phase(&manifest.document)
        .map_err(|_| super::invalid("the history records a step the manifest cannot name"))?;
    // The receipt claims what the validator derives; a rejected receipt
    // keeps its findings and is never classified.
    let first = validate_with(dir, ledger, &receipt, repository, 0)?;
    if let Some((class, cause)) = first.derived {
        receipt.classification = class;
        receipt.partial_cause = cause;
        receipt.findings = first
            .findings
            .iter()
            .filter(|f| f.code != super::FindingCode::ClaimDisagrees)
            .cloned()
            .collect();
    } else {
        receipt.findings = first.findings.clone();
    }
    let receipt_bytes = canonical_bytes(&receipt)?;
    write_durably(&dir.join(files::RECEIPT), &receipt_bytes)?;
    let verdict = validate_directory(dir, ledger, repository)?;
    write_durably(&dir.join(files::VERDICT), &canonical_bytes(&verdict)?)?;
    let _ = fs::remove_dir_all(&scratch);
    match verdict.class {
        Some(class) => {
            Ledger::record_outcome(
                ledger,
                attempt,
                LedgerOutcome {
                    class,
                    partial_cause: verdict.partial_cause,
                },
            )?;
            Ok(verdict)
        }
        None => Err(io::Error::other(format!(
            "the validator rejects the receipt: {:?}",
            verdict
                .findings
                .iter()
                .map(|f| (f.code, f.detail.as_str()))
                .collect::<Vec<_>>()
        ))),
    }
}

/// The history files of an attempt directory, in name order.
///
/// # Errors
///
/// Fails if the directory cannot be read or holds too many files.
pub fn history_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = fs::read_dir(dir.join(files::HISTORY))?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()?;
    if files.len() > super::receipt::MAX_HISTORY_FILES {
        return Err(super::invalid("too many history files"));
    }
    files.sort();
    Ok(files)
}

fn validate_with(
    dir: &Path,
    ledger: &Path,
    receipt: &Receipt,
    repository: &Path,
    depth: u32,
) -> io::Result<Verdict> {
    let closed_packages = &closed_packages_at(repository, &receipt.source.revision)?;
    // A shake-down directory is resolved one level deep only: a campaign's
    // shake-down carries none of its own.
    let shake_down_dir = dir.join(files::SHAKE_DOWN);
    let shake_down = if depth == 0 && fs::symlink_metadata(&shake_down_dir).is_ok() {
        let bytes = super::read_bounded(&shake_down_dir.join(files::RECEIPT))?;
        let inner: Receipt = serde_json::from_slice(&bytes)
            .map_err(|_| super::invalid("the shake-down receipt does not parse"))?;
        let verdict = validate_parsed(&shake_down_dir, ledger, &bytes, repository, depth + 1)?;
        Some(ShakeDownEvidence {
            receipt_sha256: sha256_hex(&bytes),
            class: verdict.class,
            artifact_sha256: inner.candidate.artifact_sha256,
        })
    } else {
        None
    };
    let manifest: Loaded<Manifest> = load(&dir.join(files::MANIFEST))?;
    let catalog: Loaded<Catalog> = load(&dir.join(files::CATALOG))?;
    let schedule: Loaded<Schedule> = load(&dir.join(files::SCHEDULE))?;
    let topology: Loaded<Topology> = load(&dir.join(files::TOPOLOGY_SHAPE))?;
    let provider: Loaded<ProviderSummary> = load(&dir.join(files::PROVIDER))?;
    let (actions, actions_sha) = super::action::read(&dir.join(files::ACTIONS))?;
    let (observations, observations_sha) =
        super::observation::read(&dir.join(files::OBSERVATIONS))?;
    let ledger = Ledger::load_or_empty(ledger)?;
    let receipt_value = serde_json::to_value(receipt).map_err(io::Error::other)?;
    // The complete check spills outside the attempt directory, which may be
    // committed evidence.
    let scratch = std::env::temp_dir().join(format!(
        "riffdb-endurance-validate-{}-{}-{depth}",
        std::process::id(),
        now_ms()
    ));
    fs::create_dir_all(&scratch)?;
    let verdict = validate(&Inputs {
        receipt,
        receipt_value: &receipt_value,
        manifest: &manifest,
        catalog: &catalog,
        schedule: &schedule,
        topology: &topology.document,
        ledger: &ledger,
        provider: &provider,
        action_results: &actions,
        action_results_sha256: &actions_sha,
        observations: &observations,
        observations_sha256: &observations_sha,
        closed_packages,
        history: HistoryInput {
            files: history_files(dir)?,
            scratch: scratch.clone(),
        },
        shake_down,
    });
    let _ = fs::remove_dir_all(&scratch);
    verdict
}

/// Re-derives the classification of the receipt in `dir` from the files
/// it binds and the ledger.
///
/// # Errors
///
/// Fails if a file cannot be read or parsed.
pub fn validate_directory(dir: &Path, ledger: &Path, repository: &Path) -> io::Result<Verdict> {
    let bytes = super::read_bounded(&dir.join(files::RECEIPT))?;
    validate_parsed(dir, ledger, &bytes, repository, 0)
}

fn validate_parsed(
    dir: &Path,
    ledger: &Path,
    bytes: &[u8],
    repository: &Path,
    depth: u32,
) -> io::Result<Verdict> {
    let receipt_value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| super::invalid("the receipt does not parse"))?;
    let receipt: Receipt = serde_json::from_value(receipt_value.clone())
        .map_err(|_| super::invalid("the receipt is not a v1 receipt"))?;
    // Scan the receipt exactly as published, unknown members included.
    let mut verdict = validate_with(dir, ledger, &receipt, repository, depth)?;
    let disclosed = super::disclosure::scan(&receipt_value);
    if !disclosed.is_empty() {
        verdict.class = None;
        verdict.partial_cause = None;
        verdict.findings.extend(disclosed);
    }
    Ok(verdict)
}
