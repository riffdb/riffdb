//! Production OS entropy and worker-thread port implementations for
//! `riffdb-server` (ADR-0423 decision 3).
//!
//! Seam modules in `riffdb-server` reach OS entropy and dedicated worker
//! threads only through this module (and `riffdb_commit::seam_ports`).

use std::io;

use riffdb_commit::seam_ports::SeamEntropyError;

/// Fills `dest` from OS entropy in production, or from the active simulated
/// [`riffdb_commit::seam_ports::SeamEntropy`] port when running inside the
/// deterministic seam simulator (`feature = "test-fixtures"`).
pub(crate) fn fill_entropy(dest: &mut [u8]) -> Result<(), SeamEntropyError> {
    #[cfg(feature = "test-fixtures")]
    if let Some(result) = riffdb_commit::seam_ports::try_fill_sim_entropy(dest) {
        return result;
    }
    getrandom::fill(dest).map_err(|_| SeamEntropyError)
}

/// Spawns a dedicated OS worker thread with `stack_size` in production.
pub(crate) fn spawn_worker_thread(
    name: &'static str,
    stack_size: usize,
    job: Box<dyn FnOnce() + Send + 'static>,
) -> io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name(name.to_owned())
        .stack_size(stack_size)
        .spawn(job)
}
