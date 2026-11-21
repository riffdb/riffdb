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
    SagaStepProbeAction, SagaStepProbeEvent, SagaStepTestPoint, install_saga_step_probe,
};
use riffdb_types::SagaStepDirectionV1;

/// Environment variable naming the barrier directory for the daemon child.
pub(crate) const SAGA_STEP_BARRIER_DIR_ENV: &str = "RIFFDB_TEST_SAGA_STEP_BARRIER_DIR";

const HOLD_LIMIT: Duration = Duration::from_secs(60);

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

fn observe(dir: &Path, event: &SagaStepProbeEvent) -> SagaStepProbeAction {
    let saga_hex = saga_hex_from_bytes(event.saga_id.into_bytes());
    let step = step_key(&saga_hex, event.direction, event.step_index);
    match event.point {
        SagaStepTestPoint::BeforeStepExecution => {
            if dir.join(format!("hold.{step}")).exists() {
                publish_marker(dir, &format!("reached.{step}"));
                let release = dir.join(format!("release.{step}"));
                let deadline = Instant::now() + HOLD_LIMIT;
                while !release.exists() && Instant::now() < deadline {
                    std::thread::yield_now();
                }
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

    /// Makes every outcome lookup of the saga's pending invocation unavailable.
    pub(crate) fn fail_outcome_lookups(&self, saga_id: &str) {
        publish_marker(
            &self.dir,
            &format!("lookup-unavailable.{}", saga_hex_from_uuid(saga_id)),
        );
    }

    /// Restores outcome lookups for the saga.
    pub(crate) fn restore_outcome_lookups(&self, saga_id: &str) -> std::io::Result<()> {
        fs::remove_file(self.dir.join(format!(
            "lookup-unavailable.{}",
            saga_hex_from_uuid(saga_id)
        )))
    }

    fn forward(saga_id: &str, step_index: u16) -> String {
        step_key(
            &saga_hex_from_uuid(saga_id),
            SagaStepDirectionV1::Forward,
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
