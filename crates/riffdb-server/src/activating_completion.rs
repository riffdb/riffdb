//! Start-up completion of an `Activating` contract cutover, and start-up
//! withdrawal of a `Proposed` one (`ADR-0380` decisions 10, 12 and 16).
//!
//! A `Proposed` receipt is withdrawn the same way: a restored-source open
//! refuses the withdrawal until its locator index is built, so the reconcile
//! is retried until the receipt leaves `Proposed`.
//!
//! Start-up has already renamed the stage over the predecessor and opened the
//! successor, but the successor could not complete the receipt yet: its
//! restored-source locator index is still being built in the background, or
//! it refused the audit intents' write. Completion is idempotent, so it is
//! retried until it settles, off the start-up path, with a capped backoff. A
//! shutdown cancels it at once: the backoff wait is interrupted and no
//! further attempt starts, so it never holds the store open past the
//! graph's close.

use std::future::Future;
use std::time::Duration;

/// The first backoff wait before a completion attempt.
pub(crate) const ACTIVATING_COMPLETION_INITIAL_BACKOFF: Duration = Duration::from_millis(10);
/// The cap on the doubling backoff between completion attempts.
pub(crate) const ACTIVATING_COMPLETION_MAX_BACKOFF: Duration = Duration::from_secs(1);

/// What one completion attempt found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ActivatingCompletionAttempt {
    /// The receipt is still `Activating` after a retryable refusal; try again.
    Pending,
    /// The receipt left `Activating`, or a non-retryable error left it for
    /// the next start (fail closed).
    Settled,
}

/// A running completion task, cancelled and joined at shutdown.
pub(crate) struct ActivatingCompletionTask {
    cancel: tokio::sync::watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl ActivatingCompletionTask {
    /// Spawns `attempt` under the capped backoff.
    pub(crate) fn spawn<F, Fut>(attempt: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ActivatingCompletionAttempt> + Send + 'static,
    {
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let join = tokio::spawn(retry_activating_completion(attempt, cancelled));
        Self { cancel, join }
    }

    /// Cancels the task and waits for it to end. A wait in progress ends at
    /// once; an attempt in progress is one bounded reconcile.
    pub(crate) async fn cancel_and_join(self) {
        let _ = self.cancel.send(true);
        let _ = self.join.await;
    }
}

/// Retries `attempt` until it settles or `cancelled` is set or dropped. Each
/// wait doubles from [`ACTIVATING_COMPLETION_INITIAL_BACKOFF`] to at most
/// [`ACTIVATING_COMPLETION_MAX_BACKOFF`]; there is no attempt limit, so a
/// successor whose locator build takes long still completes in this run.
pub(crate) async fn retry_activating_completion<F, Fut>(
    mut attempt: F,
    mut cancelled: tokio::sync::watch::Receiver<bool>,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = ActivatingCompletionAttempt>,
{
    let mut wait = ACTIVATING_COMPLETION_INITIAL_BACKOFF;
    loop {
        if *cancelled.borrow_and_update() {
            return;
        }
        tokio::select! {
            biased;
            changed = cancelled.changed() => {
                // A dropped sender is a cancellation too.
                if changed.is_err() || *cancelled.borrow() {
                    return;
                }
                continue;
            }
            () = tokio::time::sleep(wait) => {}
        }
        wait = wait
            .saturating_mul(2)
            .min(ACTIVATING_COMPLETION_MAX_BACKOFF);
        if attempt().await == ActivatingCompletionAttempt::Settled {
            return;
        }
    }
}

/// Classifies one start-up reconcile of an `Activating` receipt.
pub(crate) fn classify_reconcile(
    reconciled: Result<
        Result<
            Option<riffdb_storage_api::OnlineContractMigrationReceiptV1>,
            riffdb_storage_api::StorageError,
        >,
        tokio::task::JoinError,
    >,
) -> ActivatingCompletionAttempt {
    match reconciled {
        Ok(Ok(Some(receipt)))
            if matches!(
                receipt.current_phase(),
                riffdb_storage_api::OnlineMigrationPhaseV1::Activating
                    | riffdb_storage_api::OnlineMigrationPhaseV1::Proposed
            ) =>
        {
            ActivatingCompletionAttempt::Pending
        }
        Ok(Err(error))
            if matches!(
                error.kind(),
                riffdb_storage_api::StorageErrorKind::Unavailable
                    | riffdb_storage_api::StorageErrorKind::CommitStatusUnknown
            ) =>
        {
            ActivatingCompletionAttempt::Pending
        }
        _ => ActivatingCompletionAttempt::Settled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test(start_paused = true)]
    async fn completion_retries_past_any_attempt_count_until_it_settles() {
        // The previous pass capped at 64 attempts and left the receipt
        // Activating until the next start.
        const PENDING_ATTEMPTS: u32 = 200;
        let calls = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&calls);
        let started = tokio::time::Instant::now();
        let task = ActivatingCompletionTask::spawn(move || {
            let counted = Arc::clone(&counted);
            async move {
                if counted.fetch_add(1, Ordering::SeqCst) < PENDING_ATTEMPTS {
                    ActivatingCompletionAttempt::Pending
                } else {
                    ActivatingCompletionAttempt::Settled
                }
            }
        });
        task.join.await.expect("completion task");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            PENDING_ATTEMPTS + 1,
            "the completion retries until the receipt settles"
        );
        // The waits are capped at one second each: 10+20+..+640 ms, then 1 s.
        let elapsed = started.elapsed();
        assert!(
            elapsed <= Duration::from_secs(u64::from(PENDING_ATTEMPTS) + 2),
            "each wait is capped at one second, got {elapsed:?}"
        );
        assert!(
            elapsed >= Duration::from_secs(u64::from(PENDING_ATTEMPTS) - 8),
            "the backoff reaches its cap, got {elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn completion_cancels_inside_its_backoff_without_another_attempt() {
        let calls = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&calls);
        let (attempted, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let task = ActivatingCompletionTask::spawn(move || {
            let counted = Arc::clone(&counted);
            let attempted = attempted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                let _ = attempted.send(());
                ActivatingCompletionAttempt::Pending
            }
        });
        // Let it reach the capped backoff: 8 attempts take 2.55 s of waits.
        for _ in 0..8 {
            attempts.recv().await.expect("an attempt");
        }
        let cancelled_at = tokio::time::Instant::now();
        task.cancel_and_join().await;
        assert_eq!(
            cancelled_at.elapsed(),
            Duration::ZERO,
            "a shutdown ends the backoff wait at once, not after it"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            8,
            "no attempt starts after the cancellation"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_handle_cancels_the_completion() {
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let calls = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&calls);
        let join = tokio::spawn(retry_activating_completion(
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                std::future::ready(ActivatingCompletionAttempt::Pending)
            },
            cancelled,
        ));
        drop(cancel);
        join.await.expect("completion task");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
