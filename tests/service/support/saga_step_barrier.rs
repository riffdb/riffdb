//! Marker-file barrier over the fixture-only saga step probe
//! (`riffdb_service::saga_test_probe`), shared by process-level saga proofs.
//!
//! The daemon child installs the probe before `riffdbd_main`; the test process
//! arms holds and faults by publishing marker files and observes reached points
//! the same way. Nothing here sleeps: both sides spin on marker existence under
//! a bounded deadline.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use riffdb_service::saga_test_probe::{
    SagaStepCommandOutcome, SagaStepProbeAction, SagaStepProbeEvent, SagaStepTestPoint,
    install_saga_step_probe,
};
use riffdb_types::SagaStepDirectionV1;

/// Environment variable naming the barrier directory for the daemon child.
pub(crate) const SAGA_STEP_BARRIER_DIR_ENV: &str = "RIFFDB_TEST_SAGA_STEP_BARRIER_DIR";

const HOLD_LIMIT: Duration = Duration::from_secs(60);

/// Exit status of a daemon the barrier ended at an armed process cut.
pub(crate) const CRASH_EXIT_CODE: i32 = 86;

fn publish_marker(dir: &Path, name: &str) {
    let pending = dir.join(format!("{name}.pending"));
    fs::write(&pending, b"1").expect("write pending barrier marker");
    fs::rename(pending, dir.join(name)).expect("publish barrier marker");
}

fn step_key(saga_hex: &str, direction: SagaStepDirectionV1, step_index: u16) -> String {
    let direction = match direction {
        SagaStepDirectionV1::Forward => "forward",
        SagaStepDirectionV1::Compensate => "compensate",
    };
    format!("{saga_hex}.{direction}.{step_index}")
}

fn saga_hex_from_bytes(bytes: [u8; 16]) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(32);
    for byte in bytes {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn saga_hex_from_uuid(saga_id: &str) -> String {
    saga_id
        .chars()
        .filter(|character| *character != '-')
        .map(|character| character.to_ascii_lowercase())
        .collect()
}

/// Claims a one-shot marker: exactly one arrival wins the rename.
fn claim_marker(dir: &Path, armed: &str, claimed: &str) -> bool {
    fs::rename(dir.join(armed), dir.join(claimed)).is_ok()
}

fn wait_for_release(dir: &Path, name: &str) {
    let release = dir.join(name);
    let deadline = Instant::now() + HOLD_LIMIT;
    while !release.exists() && Instant::now() < deadline {
        std::thread::yield_now();
    }
}

fn observe(dir: &Path, event: &SagaStepProbeEvent) -> SagaStepProbeAction {
    let saga_hex = saga_hex_from_bytes(event.saga_id.into_bytes());
    let step = step_key(&saga_hex, event.direction, event.step_index);
    match event.point {
        SagaStepTestPoint::BeforeStepExecution => {
            // A deferred step ends each executor's pass before it executes,
            // outside any writer turn, until the deferral is released.
            if dir.join(format!("defer.{step}")).exists()
                && !dir.join(format!("release-defer.{step}")).exists()
            {
                publish_marker(dir, &format!("deferred.{step}"));
                return SagaStepProbeAction::DeferStep;
            }
            // Every executor that reaches an armed step is held until it is
            // released, including one that claims the saga after a lease
            // expired during the hold.
            if dir.join(format!("hold.{step}")).exists() {
                publish_marker(dir, &format!("reached.{step}"));
                wait_for_release(dir, &format!("release.{step}"));
            }
            SagaStepProbeAction::Continue
        }
        SagaStepTestPoint::ForwardStepCommitted => {
            if dir.join(format!("blocked-after-commit.{step}")).exists() {
                publish_marker(dir, &format!("reached-blocked-after-commit.{step}"));
                SagaStepProbeAction::RecordBlockedAuthority
            } else {
                SagaStepProbeAction::Continue
            }
        }
        SagaStepTestPoint::OutcomeLookup => {
            if dir.join(format!("lookup-unavailable.{saga_hex}")).exists() {
                SagaStepProbeAction::OutcomeLookupUnavailable
            } else {
                SagaStepProbeAction::Continue
            }
        }
        SagaStepTestPoint::StepCommandPrepared => {
            if claim_marker(dir, &format!("detach.{step}"), &format!("detaching.{step}")) {
                publish_marker(dir, &format!("reached-detach.{step}"));
                SagaStepProbeAction::DetachSubmission
            } else {
                SagaStepProbeAction::Continue
            }
        }
        SagaStepTestPoint::DetachedStepCommandRelease => {
            wait_for_release(dir, &format!("release-detached.{step}"));
            SagaStepProbeAction::Continue
        }
        SagaStepTestPoint::StepCommandCompleted => {
            let outcome = match event.command_outcome {
                Some(SagaStepCommandOutcome::Committed) => "committed",
                Some(SagaStepCommandOutcome::Superseded) => "superseded",
                Some(SagaStepCommandOutcome::Other) | None => "other",
            };
            publish_marker(dir, &format!("result.{step}.{outcome}"));
            SagaStepProbeAction::Continue
        }
        // A process cut: the daemon ends without any shutdown, as a crash
        // leaves it, once per armed marker.
        SagaStepTestPoint::CompensatingStepCommitted => {
            if claim_marker(
                dir,
                &format!("crash-after-commit.{step}"),
                &format!("crashed-after-commit.{step}"),
            ) {
                std::process::exit(CRASH_EXIT_CODE);
            }
            SagaStepProbeAction::Continue
        }
        SagaStepTestPoint::AbandonApplied => {
            if claim_marker(
                dir,
                &format!("crash-after-abandon.{saga_hex}"),
                &format!("crashed-after-abandon.{saga_hex}"),
            ) {
                std::process::exit(CRASH_EXIT_CODE);
            }
            SagaStepProbeAction::Continue
        }
        SagaStepTestPoint::BlockedStepDrop => {
            if dir.join(format!("drop-unavailable.{saga_hex}")).exists() {
                return SagaStepProbeAction::DropUnavailable;
            }
            if claim_marker(
                dir,
                &format!("hold-drop.{saga_hex}"),
                &format!("holding-drop.{saga_hex}"),
            ) {
                publish_marker(dir, &format!("reached-drop.{saga_hex}"));
                wait_for_release(dir, &format!("release-drop.{saga_hex}"));
            }
            SagaStepProbeAction::Continue
        }
    }
}

/// Installs the probe in the daemon child when the barrier directory is set.
pub(crate) fn install_saga_step_barrier_from_environment() {
    if let Some(dir) = std::env::var_os(SAGA_STEP_BARRIER_DIR_ENV).map(PathBuf::from) {
        assert!(
            install_saga_step_probe(move |event| observe(&dir, event)),
            "saga step probe installs once"
        );
    }
}

/// Test-process handle on one daemon's barrier directory.
pub(crate) struct SagaStepBarrier {
    dir: PathBuf,
}

impl SagaStepBarrier {
    pub(crate) fn create(dir: PathBuf) -> std::io::Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    /// Arms a hold immediately before the forward step executes.
    pub(crate) fn hold_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("hold.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Waits until the executor is parked at the armed hold.
    pub(crate) async fn wait_forward_step_held(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!("reached.{}", Self::forward(saga_id, step_index)))
            .await
    }

    /// Arms a deferral of the forward step: every executor that reaches it
    /// ends its pass before the step executes, leaving the prepared
    /// invocation pending, until [`Self::release_deferred_forward_step`].
    #[allow(
        dead_code,
        reason = "only the multi-version coexistence campaign defers a step"
    )]
    pub(crate) fn defer_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("defer.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Waits until an executor has deferred the armed forward step.
    #[allow(
        dead_code,
        reason = "only the multi-version coexistence campaign defers a step"
    )]
    pub(crate) async fn wait_forward_step_deferred(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!("deferred.{}", Self::forward(saga_id, step_index)))
            .await
    }

    /// Ends the deferral: the next executor to claim the saga drives the step.
    #[allow(
        dead_code,
        reason = "only the multi-version coexistence campaign defers a step"
    )]
    pub(crate) fn release_deferred_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("release-defer.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Lets the held forward step proceed.
    pub(crate) fn release_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("release.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Arms the committed-then-blocked fault for one forward step.
    pub(crate) fn block_forward_step_after_commit(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!(
                "blocked-after-commit.{}",
                Self::forward(saga_id, step_index)
            ),
        );
    }

    /// Waits until the committed-then-blocked fault was applied.
    pub(crate) async fn wait_forward_step_blocked_after_commit(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "reached-blocked-after-commit.{}",
            Self::forward(saga_id, step_index)
        ))
        .await
    }

    /// Makes the forward step's still-armed hold effective again, for the
    /// executor that resubmits the step after the first hold was released.
    pub(crate) fn rearm_forward_step_hold(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> std::io::Result<()> {
        let step = Self::forward(saga_id, step_index);
        for spent in ["release", "reached"] {
            fs::remove_file(self.dir.join(format!("{spent}.{step}")))?;
        }
        Ok(())
    }

    /// Arms a hold immediately before the compensating step executes.
    pub(crate) fn hold_compensating_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("hold.{}", Self::compensating(saga_id, step_index)),
        );
    }

    /// Waits until the executor is parked at the armed compensating hold.
    pub(crate) async fn wait_compensating_step_held(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "reached.{}",
            Self::compensating(saga_id, step_index)
        ))
        .await
    }

    /// Lets the held compensating step proceed.
    pub(crate) fn release_compensating_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("release.{}", Self::compensating(saga_id, step_index)),
        );
    }

    /// Ends the daemon once the compensating step's command has committed
    /// and before `AdvanceSagaStep` records it.
    pub(crate) fn crash_after_compensating_commit(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!(
                "crash-after-commit.{}",
                Self::compensating(saga_id, step_index)
            ),
        );
    }

    /// Ends the daemon once an abandon's transition is durable and before
    /// its terminal audit row is appended.
    pub(crate) fn crash_after_abandon(&self, saga_id: &str) {
        publish_marker(
            &self.dir,
            &format!("crash-after-abandon.{}", saga_hex_from_uuid(saga_id)),
        );
    }

    /// Arms the detached-submission fault for one compensating step: the
    /// prepared command is withheld and the saga parks `CompensationFailed`
    /// with `DeniedUnderPin`, as a denial before commit does.
    pub(crate) fn detach_compensating_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("detach.{}", Self::compensating(saga_id, step_index)),
        );
    }

    /// Waits until the compensating step's command was detached.
    pub(crate) async fn wait_compensating_step_detached(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "reached-detach.{}",
            Self::compensating(saga_id, step_index)
        ))
        .await
    }

    /// Submits the detached compensating step command.
    pub(crate) fn submit_detached_compensating_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!(
                "release-detached.{}",
                Self::compensating(saga_id, step_index)
            ),
        );
    }

    /// Waits until a command of the compensating step reported `outcome`.
    pub(crate) async fn wait_compensating_step_result(
        &self,
        saga_id: &str,
        step_index: u16,
        outcome: &str,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "result.{}.{outcome}",
            Self::compensating(saga_id, step_index)
        ))
        .await
    }

    /// Whether a command of the compensating step has reported `outcome`.
    pub(crate) fn compensating_step_reported(
        &self,
        saga_id: &str,
        step_index: u16,
        outcome: &str,
    ) -> bool {
        self.dir
            .join(format!(
                "result.{}.{outcome}",
                Self::compensating(saga_id, step_index)
            ))
            .exists()
    }

    /// Arms the detached-submission fault for one forward step: the prepared
    /// command is withheld and the saga is recorded `BlockedAuthority`.
    pub(crate) fn detach_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("detach.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Waits until the forward step's command was detached.
    pub(crate) async fn wait_forward_step_detached(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "reached-detach.{}",
            Self::forward(saga_id, step_index)
        ))
        .await
    }

    /// Submits the detached forward step command to the commit coordinator.
    pub(crate) fn submit_detached_forward_step(&self, saga_id: &str, step_index: u16) {
        publish_marker(
            &self.dir,
            &format!("release-detached.{}", Self::forward(saga_id, step_index)),
        );
    }

    /// Waits until a command of the forward step reported `outcome`
    /// (`committed`, `superseded`, or `other`) to its submitter.
    pub(crate) async fn wait_forward_step_result(
        &self,
        saga_id: &str,
        step_index: u16,
        outcome: &str,
    ) -> Result<(), String> {
        self.wait_for(&format!(
            "result.{}.{outcome}",
            Self::forward(saga_id, step_index)
        ))
        .await
    }

    /// Waits until a command of the forward step was refused, by the writer's
    /// fence recheck (`superseded`) or before it (`other`).
    pub(crate) async fn wait_forward_step_refused(
        &self,
        saga_id: &str,
        step_index: u16,
    ) -> Result<(), String> {
        let step = Self::forward(saga_id, step_index);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !["superseded", "other"]
            .iter()
            .any(|outcome| self.dir.join(format!("result.{step}.{outcome}")).exists())
        {
            if Instant::now() >= deadline {
                return Err(format!("timed out waiting for the refusal of {step}"));
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Whether a command of the forward step has reported `outcome`.
    pub(crate) fn forward_step_reported(
        &self,
        saga_id: &str,
        step_index: u16,
        outcome: &str,
    ) -> bool {
        self.dir
            .join(format!(
                "result.{}.{outcome}",
                Self::forward(saga_id, step_index)
            ))
            .exists()
    }

    /// Arms a hold in `cancel_saga` between its read of a blocked saga and
    /// its atomic drop of the pending step.
    pub(crate) fn hold_blocked_step_drop(&self, saga_id: &str) {
        publish_marker(
            &self.dir,
            &format!("hold-drop.{}", saga_hex_from_uuid(saga_id)),
        );
    }

    /// Waits until a cancel is parked immediately before its atomic drop.
    pub(crate) async fn wait_blocked_step_drop_held(&self, saga_id: &str) -> Result<(), String> {
        self.wait_for(&format!("reached-drop.{}", saga_hex_from_uuid(saga_id)))
            .await
    }

    /// Lets the held cancel issue its atomic drop.
    pub(crate) fn release_blocked_step_drop(&self, saga_id: &str) {
        publish_marker(
            &self.dir,
            &format!("release-drop.{}", saga_hex_from_uuid(saga_id)),
        );
    }

    /// Makes every atomic drop of the saga's blocked step unavailable.
    pub(crate) fn fail_blocked_step_drops(&self, saga_id: &str) {
        publish_marker(
            &self.dir,
            &format!("drop-unavailable.{}", saga_hex_from_uuid(saga_id)),
        );
    }

    /// Restores atomic drops for the saga.
    pub(crate) fn restore_blocked_step_drops(&self, saga_id: &str) -> std::io::Result<()> {
        fs::remove_file(
            self.dir
                .join(format!("drop-unavailable.{}", saga_hex_from_uuid(saga_id))),
        )
    }

    fn forward(saga_id: &str, step_index: u16) -> String {
        step_key(
            &saga_hex_from_uuid(saga_id),
            SagaStepDirectionV1::Forward,
            step_index,
        )
    }

    fn compensating(saga_id: &str, step_index: u16) -> String {
        step_key(
            &saga_hex_from_uuid(saga_id),
            SagaStepDirectionV1::Compensate,
            step_index,
        )
    }

    async fn wait_for(&self, name: &str) -> Result<(), String> {
        let target = self.dir.join(name);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !target.exists() {
            if Instant::now() >= deadline {
                return Err(format!("timed out waiting for saga barrier marker {name}"));
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }
}
